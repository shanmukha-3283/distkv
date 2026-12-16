// Package failure implements a heartbeat-based failure detector that marks
// peers as Alive, Suspect, or Down based on missed heartbeats.
package failure

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	// DefaultInterval is the default interval between heartbeat rounds in Run.
	DefaultInterval = 500 * time.Millisecond
	// DefaultProbeTimeout is the default timeout for a single peer probe.
	DefaultProbeTimeout = 300 * time.Millisecond
	// DefaultSuspectTimeout is the default elapsed time without a heartbeat
	// before a node is marked Suspect.
	DefaultSuspectTimeout = 1500 * time.Millisecond
	// DefaultDownTimeout is the default elapsed time without a heartbeat
	// before a node is marked Down.
	DefaultDownTimeout = 3000 * time.Millisecond
)

var (
	// ErrInvalidConfig is returned by New for invalid timeouts or a nil prober.
	ErrInvalidConfig = errors.New("failure: invalid config")
	// ErrInvalidNode is returned for an empty node ID.
	ErrInvalidNode = errors.New("failure: invalid node id")
	// ErrDuplicateNode is returned when adding a node that is already tracked.
	ErrDuplicateNode = errors.New("failure: duplicate node")
	// ErrUnknownNode is returned when removing a node that is not tracked.
	ErrUnknownNode = errors.New("failure: unknown node")
)

// State represents the detector's view of a peer node's health.
type State int

const (
	// Alive indicates the node responded to a recent heartbeat.
	Alive State = iota
	// Suspect indicates the node missed heartbeats past SuspectTimeout but has
	// not yet reached DownTimeout.
	Suspect
	// Down indicates the node has not responded for at least DownTimeout.
	Down
)

// String returns a human-readable state name.
func (s State) String() string {
	switch s {
	case Alive:
		return "alive"
	case Suspect:
		return "suspect"
	case Down:
		return "down"
	default:
		return fmt.Sprintf("unknown(%d)", int(s))
	}
}

// Prober checks whether a peer node is responsive. Implementations must be
// safe for concurrent use and respect ctx cancellation/deadlines.
type Prober interface {
	Probe(ctx context.Context, nodeID string) error
}

// ProbeFunc adapts a function to the Prober interface.
type ProbeFunc func(ctx context.Context, nodeID string) error

// Probe calls f(ctx, nodeID).
func (f ProbeFunc) Probe(ctx context.Context, nodeID string) error {
	return f(ctx, nodeID)
}

// Config configures a Detector. Zero duration fields select defaults.
type Config struct {
	Interval       time.Duration
	ProbeTimeout   time.Duration
	SuspectTimeout time.Duration
	DownTimeout    time.Duration
	// Clock supplies the current time. Nil defaults to time.Now.
	Clock func() time.Time
}

// DefaultConfig returns the default failure detector configuration.
func DefaultConfig() Config {
	return Config{
		Interval:       DefaultInterval,
		ProbeTimeout:   DefaultProbeTimeout,
		SuspectTimeout: DefaultSuspectTimeout,
		DownTimeout:    DefaultDownTimeout,
	}
}

type nodeEntry struct {
	state     State
	lastHeard time.Time
}

type stateTransition struct {
	nodeID string
	from   State
	to     State
}

// Detector tracks peer liveness via periodic heartbeat probes and timeouts.
// All methods are safe for concurrent use; a Detector must not be copied after
// first use.
type Detector struct {
	cfg    Config
	prober Prober
	clock  func() time.Time

	mu        sync.RWMutex
	nodes     map[string]*nodeEntry
	listeners map[uint64]func(nodeID string, from, to State)
	nextSubID uint64
}

// New validates cfg and creates a Detector tracking nodes (each initially
// Alive). Duplicate or empty node IDs are rejected.
func New(cfg Config, prober Prober, nodes ...string) (*Detector, error) {
	if prober == nil {
		return nil, fmt.Errorf("%w: nil prober", ErrInvalidConfig)
	}
	if cfg.Interval < 0 || cfg.ProbeTimeout < 0 || cfg.SuspectTimeout < 0 || cfg.DownTimeout < 0 {
		return nil, fmt.Errorf("%w: durations must not be negative", ErrInvalidConfig)
	}
	if cfg.Interval == 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.ProbeTimeout == 0 {
		cfg.ProbeTimeout = DefaultProbeTimeout
	}
	if cfg.SuspectTimeout == 0 {
		cfg.SuspectTimeout = DefaultSuspectTimeout
	}
	if cfg.DownTimeout == 0 {
		cfg.DownTimeout = DefaultDownTimeout
	}
	if cfg.DownTimeout <= cfg.SuspectTimeout {
		return nil, fmt.Errorf("%w: DownTimeout (%s) must exceed SuspectTimeout (%s)", ErrInvalidConfig, cfg.DownTimeout, cfg.SuspectTimeout)
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	now := clock()
	tracked := make(map[string]*nodeEntry, len(nodes))
	for _, id := range nodes {
		if id == "" {
			return nil, ErrInvalidNode
		}
		if _, exists := tracked[id]; exists {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateNode, id)
		}
		tracked[id] = &nodeEntry{state: Alive, lastHeard: now}
	}

	return &Detector{
		cfg:       cfg,
		prober:    prober,
		clock:     clock,
		nodes:     tracked,
		listeners: make(map[uint64]func(string, State, State)),
	}, nil
}

// AddNode begins tracking id in the Alive state.
func (d *Detector) AddNode(id string) error {
	if id == "" {
		return ErrInvalidNode
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.nodes[id]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateNode, id)
	}
	d.nodes[id] = &nodeEntry{state: Alive, lastHeard: d.clock()}
	return nil
}

// RemoveNode stops tracking id.
func (d *Detector) RemoveNode(id string) error {
	if id == "" {
		return ErrInvalidNode
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.nodes[id]; !exists {
		return fmt.Errorf("%w: %q", ErrUnknownNode, id)
	}
	delete(d.nodes, id)
	return nil
}

// State returns the current state for id and whether id is tracked.
func (d *Detector) State(id string) (State, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	entry, ok := d.nodes[id]
	if !ok {
		return Alive, false
	}
	return entry.state, true
}

// Snapshot returns a copy of all tracked node states.
func (d *Detector) Snapshot() map[string]State {
	d.mu.RLock()
	defer d.mu.RUnlock()

	out := make(map[string]State, len(d.nodes))
	for id, entry := range d.nodes {
		out[id] = entry.state
	}
	return out
}

// Subscribe registers fn to be invoked whenever a tracked node changes state.
// Callbacks run synchronously outside the detector lock; callers must not
// block inside fn. Calling the returned function unregisters fn.
func (d *Detector) Subscribe(fn func(nodeID string, from, to State)) (unsubscribe func()) {
	if fn == nil {
		return func() {}
	}
	d.mu.Lock()
	d.nextSubID++
	id := d.nextSubID
	d.listeners[id] = fn
	d.mu.Unlock()

	return func() {
		d.mu.Lock()
		delete(d.listeners, id)
		d.mu.Unlock()
	}
}

// RecordHeartbeat records a successful heartbeat from id, updating its last
// heard timestamp and marking it Alive. Unknown nodes are ignored.
func (d *Detector) RecordHeartbeat(id string) {
	d.mu.Lock()
	entry, ok := d.nodes[id]
	if !ok {
		d.mu.Unlock()
		return
	}
	entry.lastHeard = d.clock()
	var transitions []stateTransition
	var listeners []func(string, State, State)
	if entry.state != Alive {
		transitions = []stateTransition{{nodeID: id, from: entry.state, to: Alive}}
		entry.state = Alive
		listeners = d.snapshotListenersLocked()
	}
	d.mu.Unlock()

	notifyListeners(listeners, transitions)
}

// Evaluate recomputes every tracked node's state from the elapsed time since
// its last heartbeat. Only RecordHeartbeat returns a Suspect or Down node to
// Alive.
func (d *Detector) Evaluate() {
	d.mu.Lock()
	now := d.clock()
	var transitions []stateTransition
	for id, entry := range d.nodes {
		if !now.After(entry.lastHeard) {
			continue
		}
		elapsed := now.Sub(entry.lastHeard)
		next := entry.state
		switch {
		case elapsed >= d.cfg.DownTimeout:
			next = Down
		case elapsed >= d.cfg.SuspectTimeout && entry.state != Down:
			next = Suspect
		}
		if next != entry.state {
			transitions = append(transitions, stateTransition{nodeID: id, from: entry.state, to: next})
			entry.state = next
		}
	}
	var listeners []func(string, State, State)
	if len(transitions) > 0 {
		listeners = d.snapshotListenersLocked()
	}
	d.mu.Unlock()

	notifyListeners(listeners, transitions)
}

// ProbeOnce probes every currently tracked node concurrently (bounded by one
// goroutine per peer and ProbeTimeout per probe), records heartbeats for
// successful probes, and evaluates timeout transitions.
func (d *Detector) ProbeOnce(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	d.mu.RLock()
	targets := make([]string, 0, len(d.nodes))
	for id := range d.nodes {
		targets = append(targets, id)
	}
	d.mu.RUnlock()

	var wg sync.WaitGroup
	for _, id := range targets {
		wg.Add(1)
		go func(nodeID string) {
			defer wg.Done()
			probeCtx, cancel := context.WithTimeout(ctx, d.cfg.ProbeTimeout)
			defer cancel()
			if err := d.prober.Probe(probeCtx, nodeID); err == nil {
				d.RecordHeartbeat(nodeID)
			}
		}(id)
	}
	wg.Wait()

	d.Evaluate()
	return ctx.Err()
}

// Run probes peers on every Interval tick until ctx is canceled. It returns
// ctx.Err() when stopped.
func (d *Detector) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	ticker := time.NewTicker(d.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := d.ProbeOnce(ctx); err != nil {
				return err
			}
		}
	}
}

func (d *Detector) snapshotListenersLocked() []func(string, State, State) {
	if len(d.listeners) == 0 {
		return nil
	}
	out := make([]func(string, State, State), 0, len(d.listeners))
	for _, fn := range d.listeners {
		out = append(out, fn)
	}
	return out
}

func notifyListeners(listeners []func(string, State, State), transitions []stateTransition) {
	if len(listeners) == 0 || len(transitions) == 0 {
		return
	}
	for _, tr := range transitions {
		for _, fn := range listeners {
			fn(tr.nodeID, tr.from, tr.to)
		}
	}
}
