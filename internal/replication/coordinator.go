// Package replication implements a quorum coordinator that writes versioned
// entries to N replicas, succeeds after W acknowledgements, and reads from R
// replicas returning the newest entry by last-write-wins version. It supports
// failure-detector integration, hinted handoff for unavailable replicas, and
// read repair for stale replicas.
package replication

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"distkv/internal/failure"
	"distkv/internal/ring"
	"distkv/internal/store"
)

const (
	// DefaultN is the default replication factor.
	DefaultN = 3
	// DefaultW is the default number of write acknowledgements required.
	DefaultW = 2
	// DefaultR is the default number of read responses required.
	DefaultR = 2
	// DefaultTimeout bounds one coordinator operation when Config.Timeout is
	// zero.
	DefaultTimeout = 2 * time.Second
)

var (
	// ErrInvalidConfig is returned by New for an invalid configuration.
	ErrInvalidConfig = errors.New("replication: invalid config")
	// ErrUnavailable is returned when a write cannot collect W successful
	// acknowledgements or a read cannot collect R successful responses.
	ErrUnavailable = errors.New("replication: quorum not reached")
	// ErrNodeDown indicates a replica was skipped because the failure detector
	// marked it Down.
	ErrNodeDown = errors.New("replication: replica marked down")
)

// Config configures a Coordinator. N is the replication factor, W the number
// of write acknowledgements required for success, and R the number of read
// responses required. With W + R > N, every read set intersects every write
// acknowledgement set, which gives read-your-writes when there are no
// partitions. A zero Timeout uses DefaultTimeout.
type Config struct {
	N       int
	W       int
	R       int
	Timeout time.Duration
}

// DefaultConfig returns the default quorum configuration: N=3, W=2, R=2.
func DefaultConfig() Config {
	return Config{N: DefaultN, W: DefaultW, R: DefaultR}
}

// QuorumIntersects reports whether W + R > N, the condition that makes every
// read quorum intersect every write quorum. New does not reject configurations
// that fail this condition because lower quorums can be useful for tests or
// explicitly weaker consistency; callers that need read-your-writes should
// check this method.
func (cfg Config) QuorumIntersects() bool {
	return cfg.W+cfg.R > cfg.N
}

// Options configures optional M6 failure-detection and repair behaviour on a
// Coordinator. Zero values enable read repair and hinted handoff with default
// bounds.
type Options struct {
	// Detector is an optional heartbeat failure detector. When set, Down
	// replicas are skipped without sending RPCs, and nodes transitioning back
	// to Alive trigger hinted handoff replay.
	Detector *failure.Detector
	// DisableReadRepair disables background read repair on Get.
	DisableReadRepair bool
	// DisableHintedHandoff disables queuing and replaying hints for failed or
	// Down replicas on Put/Delete.
	DisableHintedHandoff bool
	// MaxHintsPerNode bounds queued hints per target node. Zero selects
	// DefaultMaxHintsPerNode.
	MaxHintsPerNode int
	// HintReplayInterval periodically flushes queued hints to Alive nodes when
	// positive. Zero disables background polling (recovery events and
	// FlushHints still replay hints).
	HintReplayInterval time.Duration
}

// Replica is one storage node used by the coordinator. Implementations must be
// safe for concurrent use and must honour ctx cancellation. PutVersioned
// reports whether the replica now holds the entry (applied, or an identical
// entry was already present); a stale or conflicting equal version must return
// false without an error. GetVersioned returns tombstone entries as present so
// the coordinator can resolve them by version.
type Replica interface {
	PutVersioned(ctx context.Context, key string, entry store.Entry) (applied bool, err error)
	GetVersioned(ctx context.Context, key string) (store.Entry, bool, error)
}

// Coordinator routes key operations to replicas chosen by a consistent hash
// ring. It is safe for concurrent use by multiple goroutines and must not be
// copied after first use.
type Coordinator struct {
	cfg                  Config
	ring                 *ring.Ring
	localID              string
	replicas             map[string]Replica
	detector             *failure.Detector
	disableReadRepair    bool
	disableHintedHandoff bool
	hints                *hintStore

	clockMu       sync.Mutex
	clock         func() int64
	lastTimestamp int64

	bgMu          sync.Mutex
	closed        bool
	bgActive      int
	bgIdle        chan struct{}
	replayerDone  chan struct{}
	bgCtx         context.Context
	bgCancel      context.CancelFunc
	unsubDetector func()
}

// New validates cfg and returns a Coordinator with default repair options.
func New(cfg Config, r *ring.Ring, localID string, replicas map[string]Replica) (*Coordinator, error) {
	return NewWithOptions(cfg, r, localID, replicas, Options{})
}

// NewWithOptions validates cfg and opts and returns a Coordinator. The ring
// selects replica IDs; replicas maps those IDs to Replica implementations. The
// map is copied so later caller mutations do not affect the coordinator.
// localID is used as the node ID in assigned versions.
func NewWithOptions(cfg Config, r *ring.Ring, localID string, replicas map[string]Replica, opts Options) (*Coordinator, error) {
	if cfg.N < 1 || cfg.W < 1 || cfg.R < 1 {
		return nil, fmt.Errorf("%w: N, W, R must be positive (got N=%d W=%d R=%d)", ErrInvalidConfig, cfg.N, cfg.W, cfg.R)
	}
	if cfg.W > cfg.N {
		return nil, fmt.Errorf("%w: W=%d exceeds N=%d", ErrInvalidConfig, cfg.W, cfg.N)
	}
	if cfg.R > cfg.N {
		return nil, fmt.Errorf("%w: R=%d exceeds N=%d", ErrInvalidConfig, cfg.R, cfg.N)
	}
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("%w: timeout must not be negative", ErrInvalidConfig)
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultTimeout
	}
	if opts.MaxHintsPerNode < 0 {
		return nil, fmt.Errorf("%w: max hints per node must not be negative", ErrInvalidConfig)
	}
	if opts.HintReplayInterval < 0 {
		return nil, fmt.Errorf("%w: hint replay interval must not be negative", ErrInvalidConfig)
	}
	if r == nil {
		return nil, fmt.Errorf("%w: nil ring", ErrInvalidConfig)
	}
	if localID == "" {
		return nil, fmt.Errorf("%w: empty local node ID", ErrInvalidConfig)
	}
	if replicas == nil {
		return nil, fmt.Errorf("%w: nil replicas map", ErrInvalidConfig)
	}

	reps := make(map[string]Replica, len(replicas))
	for id, replica := range replicas {
		if id == "" {
			return nil, fmt.Errorf("%w: empty replica node ID", ErrInvalidConfig)
		}
		if replica == nil {
			return nil, fmt.Errorf("%w: nil replica for node %q", ErrInvalidConfig, id)
		}
		reps[id] = replica
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	c := &Coordinator{
		cfg:                  cfg,
		ring:                 r,
		localID:              localID,
		replicas:             reps,
		detector:             opts.Detector,
		disableReadRepair:    opts.DisableReadRepair,
		disableHintedHandoff: opts.DisableHintedHandoff,
		hints:                newHintStore(opts.MaxHintsPerNode),
		clock:                func() int64 { return time.Now().UnixNano() },
		lastTimestamp:        -1 << 63,
		bgCtx:                bgCtx,
		bgCancel:             bgCancel,
	}

	if c.detector != nil && !c.disableHintedHandoff {
		c.unsubDetector = c.detector.Subscribe(func(nodeID string, _, to failure.State) {
			if to == failure.Alive {
				c.NotifyNodeAlive(nodeID)
			}
		})
	}

	if opts.HintReplayInterval > 0 && !c.disableHintedHandoff {
		done := make(chan struct{})
		c.replayerDone = done
		go func() {
			defer close(done)
			ticker := time.NewTicker(opts.HintReplayInterval)
			defer ticker.Stop()
			for {
				select {
				case <-c.bgCtx.Done():
					return
				case <-ticker.C:
					_ = c.FlushHints(c.bgCtx)
				}
			}
		}()
	}

	return c, nil
}

// Put writes value under key with a new version, fanning out to all N
// preference-list replicas and returning nil once W replicas acknowledge.
// Replicas marked Down or failing an acknowledged write are queued for hinted
// handoff when enabled.
func (c *Coordinator) Put(ctx context.Context, key, value string) error {
	entry := store.Entry{Value: value, Version: c.nextVersion()}
	return c.write(ctx, key, entry)
}

// Delete writes a tombstone for key with a new version, returning nil once W
// replicas acknowledge it. Replicas marked Down or failing an acknowledged
// delete are queued for hinted handoff when enabled.
func (c *Coordinator) Delete(ctx context.Context, key string) error {
	entry := store.Entry{Version: c.nextVersion(), Tombstone: true}
	return c.write(ctx, key, entry)
}

type writeResult struct {
	node    string
	applied bool
	err     error
}

func (c *Coordinator) write(ctx context.Context, key string, entry store.Entry) error {
	nodes, writeCtx, writeCancel, err := c.begin(ctx, key)
	if err != nil {
		return err
	}

	results := make(chan writeResult, len(nodes))
	inFlight := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if c.isNodeDown(node) {
			results <- writeResult{node: node, err: ErrNodeDown}
			continue
		}
		replica, ok := c.replicas[node]
		if !ok {
			results <- writeResult{node: node, err: fmt.Errorf("no replica configured for node %q", node)}
			continue
		}
		inFlight[node] = true
		go func(node string, replica Replica) {
			applied, err := replica.PutVersioned(writeCtx, key, entry)
			results <- writeResult{node: node, applied: applied, err: err}
		}(node, replica)
	}

	acks := 0
	received := 0
	var failures []error
	var failedNodes []string

	handle := func(res writeResult) {
		received++
		delete(inFlight, res.node)
		switch {
		case res.err != nil:
			failedNodes = append(failedNodes, res.node)
			failures = append(failures, fmt.Errorf("replica %s: %w", res.node, res.err))
		case !res.applied:
			failures = append(failures, fmt.Errorf("replica %s: rejected version %d", res.node, entry.Version.Timestamp))
		default:
			acks++
		}
	}

	finishSuccess := func() error {
		// Drain any already-buffered responses so fast completions do not
		// require a background waiter.
		for {
			select {
			case res := <-results:
				handle(res)
			default:
				if c.disableHintedHandoff {
					writeCancel()
					return nil
				}
				for _, node := range failedNodes {
					c.recordHint(node, key, entry)
				}
				if len(inFlight) == 0 {
					writeCancel()
					return nil
				}
				started := c.spawnBG(func() {
					defer writeCancel()
					c.finishWriteHints(writeCtx, results, inFlight, key, entry)
				})
				if !started {
					writeCancel()
				}
				return nil
			}
		}
	}

	for {
		select {
		case res := <-results:
			handle(res)
			if acks >= c.cfg.W {
				return finishSuccess()
			}
			if received == len(nodes) {
				writeCancel()
				return quorumFailure("write acks", acks, c.cfg.W, failures)
			}
		case <-ctx.Done():
			for {
				select {
				case res := <-results:
					handle(res)
					if acks >= c.cfg.W {
						return finishSuccess()
					}
				default:
					writeCancel()
					failures = append(failures, ctx.Err())
					return quorumFailure("write acks", acks, c.cfg.W, failures)
				}
			}
		case <-writeCtx.Done():
			for {
				select {
				case res := <-results:
					handle(res)
					if acks >= c.cfg.W {
						return finishSuccess()
					}
				default:
					writeCancel()
					failures = append(failures, writeCtx.Err())
					return quorumFailure("write acks", acks, c.cfg.W, failures)
				}
			}
		}
	}
}

func (c *Coordinator) finishWriteHints(writeCtx context.Context, results <-chan writeResult, inFlight map[string]bool, key string, entry store.Entry) {
	for len(inFlight) > 0 {
		select {
		case res := <-results:
			delete(inFlight, res.node)
			if res.err != nil {
				c.recordHint(res.node, key, entry)
			}
		case <-writeCtx.Done():
			for {
				select {
				case res := <-results:
					delete(inFlight, res.node)
					if res.err != nil {
						c.recordHint(res.node, key, entry)
					}
				default:
					for node := range inFlight {
						c.recordHint(node, key, entry)
					}
					return
				}
			}
		}
	}
}

type readResult struct {
	node  string
	entry store.Entry
	found bool
	err   error
}

// Get reads from the N preference-list replicas and returns the newest value
// once R successful responses arrive. A missing key or newest tombstone returns
// ("", false, nil); an empty string value returns ("", true, nil). When read
// repair is enabled, any lagging or missing responders are asynchronously
// updated to the newest entry seen.
func (c *Coordinator) Get(ctx context.Context, key string) (value string, ok bool, err error) {
	nodes, readCtx, readCancel, err := c.begin(ctx, key)
	if err != nil {
		return "", false, err
	}

	results := make(chan readResult, len(nodes))
	for _, node := range nodes {
		if c.isNodeDown(node) {
			results <- readResult{node: node, err: ErrNodeDown}
			continue
		}
		replica, ok := c.replicas[node]
		if !ok {
			results <- readResult{node: node, err: fmt.Errorf("no replica configured for node %q", node)}
			continue
		}
		go func(node string, replica Replica) {
			entry, found, err := replica.GetVersioned(readCtx, key)
			results <- readResult{node: node, entry: entry, found: found, err: err}
		}(node, replica)
	}

	successes := 0
	received := 0
	var newest store.Entry
	haveNewest := false
	var failures []error
	responses := make([]readResult, 0, len(nodes))

	handle := func(res readResult) {
		received++
		responses = append(responses, res)
		if res.err != nil {
			failures = append(failures, fmt.Errorf("replica %s: %w", res.node, res.err))
			return
		}
		successes++
		if res.found && (!haveNewest || res.entry.Compare(newest) > 0) {
			newest = res.entry
			haveNewest = true
		}
	}

	finishSuccess := func() (string, bool, error) {
		for {
			select {
			case res := <-results:
				handle(res)
			default:
				val, present := "", false
				if haveNewest && !newest.Tombstone {
					val, present = newest.Value, true
				}
				if c.disableReadRepair {
					readCancel()
					return val, present, nil
				}
				if received == len(nodes) && !hasStaleResponse(responses, newest, haveNewest) {
					readCancel()
					return val, present, nil
				}
				started := c.spawnBG(func() {
					defer readCancel()
					c.collectAndRepair(readCtx, results, len(nodes)-received, key, responses, newest, haveNewest)
				})
				if !started {
					readCancel()
				}
				return val, present, nil
			}
		}
	}

	for {
		select {
		case res := <-results:
			handle(res)
			if successes >= c.cfg.R {
				return finishSuccess()
			}
			if received == len(nodes) {
				readCancel()
				return "", false, quorumFailure("read responses", successes, c.cfg.R, failures)
			}
		case <-ctx.Done():
			for {
				select {
				case res := <-results:
					handle(res)
					if successes >= c.cfg.R {
						return finishSuccess()
					}
				default:
					readCancel()
					failures = append(failures, ctx.Err())
					return "", false, quorumFailure("read responses", successes, c.cfg.R, failures)
				}
			}
		case <-readCtx.Done():
			for {
				select {
				case res := <-results:
					handle(res)
					if successes >= c.cfg.R {
						return finishSuccess()
					}
				default:
					readCancel()
					failures = append(failures, readCtx.Err())
					return "", false, quorumFailure("read responses", successes, c.cfg.R, failures)
				}
			}
		}
	}
}

func (c *Coordinator) collectAndRepair(
	readCtx context.Context,
	results <-chan readResult,
	remaining int,
	key string,
	responses []readResult,
	newest store.Entry,
	haveNewest bool,
) {
	for remaining > 0 {
		select {
		case res := <-results:
			remaining--
			responses = append(responses, res)
			if res.err == nil && res.found && (!haveNewest || res.entry.Compare(newest) > 0) {
				newest = res.entry
				haveNewest = true
			}
		case <-readCtx.Done():
			for remaining > 0 {
				select {
				case res := <-results:
					remaining--
					responses = append(responses, res)
					if res.err == nil && res.found && (!haveNewest || res.entry.Compare(newest) > 0) {
						newest = res.entry
						haveNewest = true
					}
				default:
					remaining = 0
				}
			}
		}
	}

	if !haveNewest {
		return
	}

	var stale []string
	for _, res := range responses {
		if res.err == nil && (!res.found || res.entry.Compare(newest) < 0) {
			stale = append(stale, res.node)
		}
	}
	if len(stale) == 0 {
		return
	}

	repairCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.Timeout)
	defer cancel()

	var wg sync.WaitGroup
	for _, node := range stale {
		replica, ok := c.replicas[node]
		if !ok || c.isNodeDown(node) {
			continue
		}
		wg.Add(1)
		go func(node string, replica Replica) {
			defer wg.Done()
			if _, err := replica.PutVersioned(repairCtx, key, newest); err != nil && !c.disableHintedHandoff {
				c.recordHint(node, key, newest)
			}
		}(node, replica)
	}
	wg.Wait()
}

func hasStaleResponse(responses []readResult, newest store.Entry, haveNewest bool) bool {
	if !haveNewest {
		return false
	}
	for _, res := range responses {
		if res.err == nil && (!res.found || res.entry.Compare(newest) < 0) {
			return true
		}
	}
	return false
}

// NotifyNodeAlive triggers an asynchronous hinted-handoff replay for nodeID if
// any hints are queued for it.
func (c *Coordinator) NotifyNodeAlive(nodeID string) {
	if c.disableHintedHandoff || c.hints.countFor(nodeID) == 0 {
		return
	}
	c.spawnBG(func() {
		_ = c.replayNodeHints(c.bgCtx, nodeID)
	})
}

// FlushHints synchronously replays queued hints for all target nodes that are
// currently eligible (Alive according to the failure detector, or all target
// nodes if no detector is configured).
func (c *Coordinator) FlushHints(ctx context.Context) error {
	if c.disableHintedHandoff {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var errs []error
	for _, node := range c.hints.targets() {
		if !c.isEligibleForHintReplay(node) {
			continue
		}
		if err := c.replayNodeHints(ctx, node); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *Coordinator) replayNodeHints(ctx context.Context, node string) error {
	nodeMu := c.hints.nodeReplayMutex(node)
	nodeMu.Lock()
	defer nodeMu.Unlock()

	replica, ok := c.replicas[node]
	if !ok {
		return fmt.Errorf("replication: replay hints for %q: no replica configured", node)
	}

	items := c.hints.snapshotNode(node)
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !c.isEligibleForHintReplay(node) {
			return nil
		}
		rpcCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
		_, err := replica.PutVersioned(rpcCtx, item.key, item.entry)
		cancel()
		if err != nil {
			return fmt.Errorf("replication: replay hint to %s for key %q: %w", node, item.key, err)
		}
		c.hints.removeIfMatch(node, item.key, item.entry)
	}
	return nil
}

// PendingHints returns the total number of queued hinted-handoff entries.
func (c *Coordinator) PendingHints() int {
	return c.hints.countTotal()
}

// PendingHintsFor returns the number of queued hinted-handoff entries waiting
// for target nodeID.
func (c *Coordinator) PendingHintsFor(nodeID string) int {
	return c.hints.countFor(nodeID)
}

// WaitBackground blocks until all currently active background read-repair and
// hinted-handoff tasks reach quiescence or ctx expires.
func (c *Coordinator) WaitBackground(ctx context.Context) error {
	c.bgMu.Lock()
	idle := c.bgIdle
	c.bgMu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels background repair/replay tasks, detaches from any failure
// detector subscription, and waits for background goroutines to finish.
func (c *Coordinator) Close() error {
	c.bgMu.Lock()
	if c.closed {
		c.bgMu.Unlock()
		return nil
	}
	c.closed = true
	c.bgCancel()
	unsub := c.unsubDetector
	c.unsubDetector = nil
	idle := c.bgIdle
	replayerDone := c.replayerDone
	c.bgMu.Unlock()

	if unsub != nil {
		unsub()
	}
	if idle != nil {
		<-idle
	}
	if replayerDone != nil {
		<-replayerDone
	}
	return nil
}

func (c *Coordinator) spawnBG(fn func()) bool {
	c.bgMu.Lock()
	if c.closed {
		c.bgMu.Unlock()
		return false
	}
	if c.bgActive == 0 {
		c.bgIdle = make(chan struct{})
	}
	c.bgActive++
	c.bgMu.Unlock()

	go func() {
		defer func() {
			c.bgMu.Lock()
			c.bgActive--
			if c.bgActive == 0 && c.bgIdle != nil {
				close(c.bgIdle)
				c.bgIdle = nil
			}
			c.bgMu.Unlock()
		}()
		fn()
	}()
	return true
}

func (c *Coordinator) recordHint(node, key string, entry store.Entry) {
	if _, ok := c.replicas[node]; !ok {
		return
	}
	c.hints.add(node, key, entry)
}

func (c *Coordinator) isNodeDown(node string) bool {
	if c.detector == nil {
		return false
	}
	st, ok := c.detector.State(node)
	return ok && st == failure.Down
}

func (c *Coordinator) isEligibleForHintReplay(node string) bool {
	if c.detector == nil {
		return true
	}
	st, ok := c.detector.State(node)
	return !ok || st == failure.Alive
}

// begin checks ctx, resolves the N preference-list replicas for key, and
// derives the per-operation timeout context from bgCtx. An already-canceled
// parent returns its context error unchanged; cancellation or deadline expiry
// after fan-out is handled by the caller as ErrUnavailable.
func (c *Coordinator) begin(ctx context.Context, key string) ([]string, context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	nodes, err := c.ring.Lookup(key, c.cfg.N)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("replication: lookup replicas for key %q: %w", key, err)
	}
	opCtx, cancel := context.WithTimeout(c.bgCtx, c.cfg.Timeout)
	return nodes, opCtx, cancel, nil
}

// nextVersion returns a strictly increasing timestamp for this coordinator
// with localID as the tie-break node. If the wall clock repeats or moves
// backwards, the last timestamp plus one keeps writes ordered. Timestamps
// saturate at math.MaxInt64, which avoids overflow but means a process that
// reaches that value can no longer advance; monotonicity also restarts from
// the wall clock when a coordinator process restarts.
func (c *Coordinator) nextVersion() store.Version {
	c.clockMu.Lock()
	defer c.clockMu.Unlock()

	ts := c.clock()
	if ts <= c.lastTimestamp {
		if c.lastTimestamp == math.MaxInt64 {
			ts = math.MaxInt64
		} else {
			ts = c.lastTimestamp + 1
		}
	}
	c.lastTimestamp = ts
	return store.Version{Timestamp: ts, NodeID: c.localID}
}

func quorumFailure(kind string, got, want int, failures []error) error {
	joined := errors.Join(failures...)
	if joined == nil {
		return fmt.Errorf("%w: %s %d/%d", ErrUnavailable, kind, got, want)
	}
	return fmt.Errorf("%w: %s %d/%d: %w", ErrUnavailable, kind, got, want, joined)
}
