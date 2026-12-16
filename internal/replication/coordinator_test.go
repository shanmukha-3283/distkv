package replication

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"distkv/internal/ring"
	"distkv/internal/store"
)

// fakeReplica is an in-process replica with a mutex-guarded map for fault
// injection and deterministic gating (no sleeps).
type fakeReplica struct {
	mu      sync.Mutex
	data    map[string]store.Entry
	putErr  error
	getErr  error
	putGate <-chan struct{}
	getGate <-chan struct{}
	putCall int
	getCall int

	putStarted   chan struct{}
	getStarted   chan struct{}
	putStartOnce sync.Once
	getStartOnce sync.Once
}

func newFakeReplica() *fakeReplica {
	return &fakeReplica{
		data:       make(map[string]store.Entry),
		putStarted: make(chan struct{}),
		getStarted: make(chan struct{}),
	}
}

func (f *fakeReplica) PutVersioned(ctx context.Context, key string, entry store.Entry) (bool, error) {
	f.mu.Lock()
	f.putCall++
	err := f.putErr
	gate := f.putGate
	f.mu.Unlock()
	f.putStartOnce.Do(func() { close(f.putStarted) })
	if err != nil {
		return false, err
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	current, ok := f.data[key]
	if ok {
		switch entry.Version.Compare(current.Version) {
		case -1:
			return false, nil
		case 0:
			return entry == current, nil
		}
	}
	f.data[key] = entry
	return true, nil
}

func (f *fakeReplica) GetVersioned(ctx context.Context, key string) (store.Entry, bool, error) {
	f.mu.Lock()
	f.getCall++
	err := f.getErr
	gate := f.getGate
	f.mu.Unlock()
	f.getStartOnce.Do(func() { close(f.getStarted) })
	if err != nil {
		return store.Entry{}, false, err
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return store.Entry{}, false, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return store.Entry{}, false, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	entry, ok := f.data[key]
	return entry, ok, nil
}

func (f *fakeReplica) setPutErr(err error) {
	f.mu.Lock()
	f.putErr = err
	f.mu.Unlock()
}

func (f *fakeReplica) setGetErr(err error) {
	f.mu.Lock()
	f.getErr = err
	f.mu.Unlock()
}

func (f *fakeReplica) setPutGate(gate <-chan struct{}) {
	f.mu.Lock()
	f.putGate = gate
	f.mu.Unlock()
}

func (f *fakeReplica) setGetGate(gate <-chan struct{}) {
	f.mu.Lock()
	f.getGate = gate
	f.mu.Unlock()
}

func (f *fakeReplica) putCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.putCall
}

func (f *fakeReplica) getCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCall
}

func (f *fakeReplica) plant(key string, entry store.Entry) {
	f.mu.Lock()
	f.data[key] = entry
	f.mu.Unlock()
}

func (f *fakeReplica) get(key string) (store.Entry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, ok := f.data[key]
	return entry, ok
}

func newTestRing(t *testing.T, nodes ...string) *ring.Ring {
	t.Helper()
	r, err := ring.New(20, nodes...)
	if err != nil {
		t.Fatalf("ring.New: %v", err)
	}
	return r
}

func newTestCoordinator(t *testing.T, cfg Config, nodes ...string) (*Coordinator, map[string]*fakeReplica) {
	t.Helper()
	r := newTestRing(t, nodes...)
	replicas := make(map[string]Replica, len(nodes))
	fakes := make(map[string]*fakeReplica, len(nodes))
	for _, node := range nodes {
		fake := newFakeReplica()
		replicas[node] = fake
		fakes[node] = fake
	}
	c, err := New(cfg, r, "local", replicas)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// A fixed clock still produces strictly increasing timestamps through the
	// coordinator's monotonic guard.
	c.clock = func() int64 { return 1000 }
	return c, fakes
}

func TestNewValidatesConfig(t *testing.T) {
	r := newTestRing(t, "a", "b", "c")
	reps := func() map[string]Replica {
		return map[string]Replica{
			"a": newFakeReplica(),
			"b": newFakeReplica(),
			"c": newFakeReplica(),
		}
	}

	tests := []struct {
		name    string
		cfg     Config
		ring    *ring.Ring
		localID string
		reps    map[string]Replica
	}{
		{name: "zero N", cfg: Config{N: 0, W: 1, R: 1}, ring: r, localID: "local", reps: reps()},
		{name: "zero W", cfg: Config{N: 1, W: 0, R: 1}, ring: r, localID: "local", reps: reps()},
		{name: "zero R", cfg: Config{N: 1, W: 1, R: 0}, ring: r, localID: "local", reps: reps()},
		{name: "negative N", cfg: Config{N: -1, W: 1, R: 1}, ring: r, localID: "local", reps: reps()},
		{name: "W exceeds N", cfg: Config{N: 2, W: 3, R: 2}, ring: r, localID: "local", reps: reps()},
		{name: "R exceeds N", cfg: Config{N: 2, W: 2, R: 3}, ring: r, localID: "local", reps: reps()},
		{name: "negative timeout", cfg: Config{N: 3, W: 2, R: 2, Timeout: -time.Second}, ring: r, localID: "local", reps: reps()},
		{name: "nil ring", cfg: Config{N: 3, W: 2, R: 2}, ring: nil, localID: "local", reps: reps()},
		{name: "empty local ID", cfg: Config{N: 3, W: 2, R: 2}, ring: r, localID: "", reps: reps()},
		{name: "nil replicas", cfg: Config{N: 3, W: 2, R: 2}, ring: r, localID: "local", reps: nil},
		{name: "empty replica ID", cfg: Config{N: 3, W: 2, R: 2}, ring: r, localID: "local", reps: map[string]Replica{"": newFakeReplica()}},
		{name: "nil replica value", cfg: Config{N: 3, W: 2, R: 2}, ring: r, localID: "local", reps: map[string]Replica{"a": nil}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg, tc.ring, tc.localID, tc.reps); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("New() error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestNewDefaultsAndCopiesReplicas(t *testing.T) {
	r := newTestRing(t, "a", "b", "c")
	reps := map[string]Replica{
		"a": newFakeReplica(),
		"b": newFakeReplica(),
		"c": newFakeReplica(),
	}
	cfg := DefaultConfig()
	if cfg.N != 3 || cfg.W != 2 || cfg.R != 2 {
		t.Fatalf("DefaultConfig() = %+v, want N=3 W=2 R=2", cfg)
	}
	c, err := New(cfg, r, "local", reps)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if c.cfg.Timeout != DefaultTimeout {
		t.Fatalf("Timeout = %v, want DefaultTimeout %v", c.cfg.Timeout, DefaultTimeout)
	}

	delete(reps, "a")
	if _, ok := c.replicas["a"]; !ok {
		t.Fatal("New did not copy the replicas map; deleting from caller map changed coordinator")
	}
}

func TestPutSucceedsWithDeadReplica(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 200 * time.Millisecond}, "a", "b", "c")
	fakes["b"].setPutErr(errors.New("node down"))

	if err := c.Put(context.Background(), "key", "value"); err != nil {
		t.Fatalf("Put() error = %v, want nil with 2 live replicas", err)
	}

	gotA, okA := fakes["a"].get("key")
	gotC, okC := fakes["c"].get("key")
	if !okA || !okC {
		t.Fatalf("live replicas have entries: a=%v c=%v, want both true", okA, okC)
	}
	if gotA != gotC {
		t.Fatalf("live replicas disagree: a=%+v c=%+v", gotA, gotC)
	}
	if gotA.Value != "value" || gotA.Tombstone {
		t.Fatalf("stored entry = %+v, want live value %q", gotA, "value")
	}
	if gotA.Version.NodeID != "local" || gotA.Version.Timestamp <= 0 {
		t.Fatalf("stored version = %+v, want NodeID local and positive timestamp", gotA.Version)
	}
	if _, ok := fakes["b"].get("key"); ok {
		t.Fatal("dead replica unexpectedly stored the key")
	}
}

func TestPutFailsWithoutWriteQuorum(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 200 * time.Millisecond}, "a", "b", "c")
	fakes["a"].setPutErr(errors.New("down a"))
	fakes["b"].setPutErr(errors.New("down b"))

	err := c.Put(context.Background(), "key", "value")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Put() error = %v, want ErrUnavailable", err)
	}
	if !strings.Contains(err.Error(), "replica a") || !strings.Contains(err.Error(), "replica b") {
		t.Fatalf("Put() error = %v, want both replica failures included", err)
	}
	// The one successful replica may have the partial write; that is safe
	// because retries are ordered by version.
	if _, ok := fakes["c"].get("key"); !ok {
		t.Fatal("healthy replica did not receive the partial write")
	}
}

func TestPutAllReplicasAck(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 3, R: 2, Timeout: time.Second}, "a", "b", "c")

	if err := c.Put(context.Background(), "key", "value"); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	var want store.Entry
	for _, node := range []string{"a", "b", "c"} {
		got, ok := fakes[node].get("key")
		if !ok {
			t.Fatalf("replica %q did not store key", node)
		}
		if want.Version.Timestamp == 0 {
			want = got
		}
		if got != want {
			t.Fatalf("replica %q entry = %+v, want %+v", node, got, want)
		}
	}
}

func TestPutReturnsAfterWAcksWithSlowReplica(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 30 * time.Second}, "a", "b", "c")
	gate := make(chan struct{})
	defer close(gate)
	fakes["c"].setPutGate(gate)

	done := make(chan error, 1)
	go func() {
		done <- c.Put(context.Background(), "key", "value")
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Put() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Put blocked on slow replica instead of returning after W acknowledgements")
	}

	for _, node := range []string{"a", "b"} {
		if _, ok := fakes[node].get("key"); !ok {
			t.Fatalf("fast replica %q did not store key", node)
		}
	}
	if _, ok := fakes["c"].get("key"); ok {
		t.Fatal("gated slow replica applied the write before its gate opened")
	}
}

func TestPutTimeoutWhenQuorumNotReached(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 50 * time.Millisecond}, "a", "b", "c")
	gateB := make(chan struct{})
	gateC := make(chan struct{})
	defer close(gateB)
	defer close(gateC)
	fakes["b"].setPutGate(gateB)
	fakes["c"].setPutGate(gateC)

	err := c.Put(context.Background(), "key", "value")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Put() error = %v, want ErrUnavailable", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put() error = %v, want wrapped DeadlineExceeded", err)
	}
}

func TestCanceledContextDoesNotCallReplicas(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := c.Put(ctx, "key", "value"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Put(canceled) error = %v, want context.Canceled", err)
	}
	if err := c.Delete(ctx, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Delete(canceled) error = %v, want context.Canceled", err)
	}
	if _, _, err := c.Get(ctx, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get(canceled) error = %v, want context.Canceled", err)
	}
	for node, fake := range fakes {
		if got := fake.putCalls(); got != 0 {
			t.Errorf("replica %q PutVersioned calls = %d, want 0", node, got)
		}
		if got := fake.getCalls(); got != 0 {
			t.Errorf("replica %q GetVersioned calls = %d, want 0", node, got)
		}
	}
}

func TestDeleteWritesTombstone(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
	ctx := context.Background()

	if err := c.Put(ctx, "key", "value"); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := c.Delete(ctx, "key"); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}

	tombstones := 0
	var want store.Entry
	for _, node := range []string{"a", "b", "c"} {
		entry, ok := fakes[node].get("key")
		if !ok || !entry.Tombstone {
			continue
		}
		tombstones++
		if want.Version.Timestamp == 0 {
			want = entry
		} else if entry != want {
			t.Fatalf("tombstones disagree: got %+v, want %+v", entry, want)
		}
	}
	if tombstones < 2 {
		t.Fatalf("replicas holding tombstone = %d, want at least W=2", tombstones)
	}
	if want.Value != "" || want.Version.NodeID != "local" || want.Version.Timestamp <= 0 {
		t.Fatalf("tombstone entry = %+v, want empty value and local version", want)
	}

	value, ok, err := c.Get(ctx, "key")
	if err != nil || ok || value != "" {
		t.Fatalf("Get() after Delete = (%q, %v, %v), want (\"\", false, nil)", value, ok, err)
	}
}

func TestRingLookupErrors(t *testing.T) {
	t.Run("not enough nodes", func(t *testing.T) {
		r := newTestRing(t, "a")
		c, err := New(Config{N: 2, W: 2, R: 2, Timeout: time.Second}, r, "local", map[string]Replica{"a": newFakeReplica()})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := c.Put(context.Background(), "key", "value"); !errors.Is(err, ring.ErrNotEnoughNodes) {
			t.Fatalf("Put() error = %v, want ring.ErrNotEnoughNodes", err)
		}
		if _, _, err := c.Get(context.Background(), "key"); !errors.Is(err, ring.ErrNotEnoughNodes) {
			t.Fatalf("Get() error = %v, want ring.ErrNotEnoughNodes", err)
		}
	})

	t.Run("empty ring", func(t *testing.T) {
		r, err := ring.New(10)
		if err != nil {
			t.Fatalf("ring.New() error = %v", err)
		}
		c, err := New(Config{N: 1, W: 1, R: 1, Timeout: time.Second}, r, "local", map[string]Replica{})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := c.Put(context.Background(), "key", "value"); !errors.Is(err, ring.ErrEmptyRing) {
			t.Fatalf("Put() error = %v, want ring.ErrEmptyRing", err)
		}
		if _, _, err := c.Get(context.Background(), "key"); !errors.Is(err, ring.ErrEmptyRing) {
			t.Fatalf("Get() error = %v, want ring.ErrEmptyRing", err)
		}
	})
}

func TestMissingReplicaIsPerReplicaFailure(t *testing.T) {
	r := newTestRing(t, "a", "b", "c")
	fakeA := newFakeReplica()
	fakeB := newFakeReplica()
	reps := map[string]Replica{"a": fakeA, "b": fakeB}

	t.Run("quorum W=2 R=2 succeeds without c", func(t *testing.T) {
		c, err := New(Config{N: 3, W: 2, R: 2, Timeout: time.Second}, r, "local", reps)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := c.Put(context.Background(), "key", "value"); err != nil {
			t.Fatalf("Put() error = %v, want nil using a and b", err)
		}
		if value, ok, err := c.Get(context.Background(), "key"); err != nil || !ok || value != "value" {
			t.Fatalf("Get() = (%q, %v, %v), want (value, true, nil)", value, ok, err)
		}
	})

	t.Run("W=3 R=3 fails without c", func(t *testing.T) {
		c, err := New(Config{N: 3, W: 3, R: 3, Timeout: time.Second}, r, "local", reps)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := c.Put(context.Background(), "missing-key", "value"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Put() error = %v, want ErrUnavailable", err)
		}
		if _, _, err := c.Get(context.Background(), "missing-key"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Get() error = %v, want ErrUnavailable", err)
		}
	})
}

func TestGetReturnsNewestByVersion(t *testing.T) {
	tests := []struct {
		name   string
		r      int
		plant  map[string]store.Entry // keyed by replica node
		want   string
		wantOK bool
	}{
		{
			name: "highest timestamp wins",
			r:    3,
			plant: map[string]store.Entry{
				"a": {Value: "old", Version: store.Version{Timestamp: 100, NodeID: "a"}},
				"b": {Value: "newest", Version: store.Version{Timestamp: 300, NodeID: "b"}},
				"c": {Value: "middle", Version: store.Version{Timestamp: 200, NodeID: "c"}},
			},
			want:   "newest",
			wantOK: true,
		},
		{
			name: "same timestamp higher node ID wins",
			r:    3,
			plant: map[string]store.Entry{
				"a": {Value: "a", Version: store.Version{Timestamp: 200, NodeID: "a"}},
				"b": {Value: "b", Version: store.Version{Timestamp: 200, NodeID: "b"}},
				"c": {Value: "c", Version: store.Version{Timestamp: 200, NodeID: "c"}},
			},
			want:   "c",
			wantOK: true,
		},
		{
			name: "R=2 returns newest among responses",
			r:    2,
			plant: map[string]store.Entry{
				"a": {Value: "newest", Version: store.Version{Timestamp: 300, NodeID: "local"}},
				"b": {Value: "newest", Version: store.Version{Timestamp: 300, NodeID: "local"}},
				"c": {Value: "old", Version: store.Version{Timestamp: 100, NodeID: "local"}},
			},
			want:   "newest",
			wantOK: true,
		},
		{
			name: "newest tombstone hides older value",
			r:    2,
			plant: map[string]store.Entry{
				"a": {Version: store.Version{Timestamp: 300, NodeID: "local"}, Tombstone: true},
				"b": {Version: store.Version{Timestamp: 300, NodeID: "local"}, Tombstone: true},
				"c": {Value: "old", Version: store.Version{Timestamp: 100, NodeID: "local"}},
			},
			wantOK: false,
		},
		{
			name: "newer value beats older tombstone",
			r:    2,
			plant: map[string]store.Entry{
				"a": {Value: "live", Version: store.Version{Timestamp: 300, NodeID: "local"}},
				"b": {Value: "live", Version: store.Version{Timestamp: 300, NodeID: "local"}},
				"c": {Version: store.Version{Timestamp: 100, NodeID: "local"}, Tombstone: true},
			},
			want:   "live",
			wantOK: true,
		},
		{
			name:   "all missing",
			r:      2,
			plant:  map[string]store.Entry{},
			wantOK: false,
		},
		{
			name: "empty value is present",
			r:    2,
			plant: map[string]store.Entry{
				"a": {Value: "", Version: store.Version{Timestamp: 300, NodeID: "local"}},
				"b": {Value: "", Version: store.Version{Timestamp: 300, NodeID: "local"}},
			},
			want:   "",
			wantOK: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: tc.r, Timeout: time.Second}, "a", "b", "c")
			for node, entry := range tc.plant {
				fakes[node].plant("key", entry)
			}
			value, ok, err := c.Get(context.Background(), "key")
			if err != nil {
				t.Fatalf("Get() error = %v", err)
			}
			if value != tc.want || ok != tc.wantOK {
				t.Fatalf("Get() = (%q, %v), want (%q, %v)", value, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestGetToleratesDeadReplica(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
	fakes["a"].setGetErr(errors.New("down"))
	fakes["b"].plant("key", store.Entry{Value: "newest", Version: store.Version{Timestamp: 300, NodeID: "b"}})
	fakes["c"].plant("key", store.Entry{Value: "old", Version: store.Version{Timestamp: 100, NodeID: "c"}})

	value, ok, err := c.Get(context.Background(), "key")
	if err != nil || !ok || value != "newest" {
		t.Fatalf("Get() = (%q, %v, %v), want (newest, true, nil)", value, ok, err)
	}
}

func TestGetFailsWithoutReadQuorum(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
	fakes["a"].setGetErr(errors.New("down a"))
	fakes["b"].setGetErr(errors.New("down b"))

	value, ok, err := c.Get(context.Background(), "key")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Get() error = %v, want ErrUnavailable", err)
	}
	if value != "" || ok {
		t.Fatalf("Get() = (%q, %v) on failure, want (\"\", false)", value, ok)
	}
	if !strings.Contains(err.Error(), "replica a") || !strings.Contains(err.Error(), "replica b") {
		t.Fatalf("Get() error = %v, want both replica failures included", err)
	}
}

func TestGetReturnsAfterRResponsesWithSlowReplica(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 30 * time.Second}, "a", "b", "c")
	fakes["a"].plant("key", store.Entry{Value: "old", Version: store.Version{Timestamp: 100, NodeID: "a"}})
	fakes["b"].plant("key", store.Entry{Value: "new", Version: store.Version{Timestamp: 300, NodeID: "b"}})
	gate := make(chan struct{})
	defer close(gate)
	fakes["c"].setGetGate(gate)

	type result struct {
		value string
		ok    bool
		err   error
	}
	done := make(chan result, 1)
	go func() {
		value, ok, err := c.Get(context.Background(), "key")
		done <- result{value: value, ok: ok, err: err}
	}()
	select {
	case got := <-done:
		if got.err != nil || !got.ok || got.value != "new" {
			t.Fatalf("Get() = (%q, %v, %v), want (new, true, nil)", got.value, got.ok, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get blocked on slow replica instead of returning after R responses")
	}
}

func TestGetTimeoutWhenQuorumNotReached(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 50 * time.Millisecond}, "a", "b", "c")
	gateB := make(chan struct{})
	gateC := make(chan struct{})
	defer close(gateB)
	defer close(gateC)
	fakes["b"].setGetGate(gateB)
	fakes["c"].setGetGate(gateC)

	value, ok, err := c.Get(context.Background(), "key")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Get() error = %v, want ErrUnavailable", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Get() error = %v, want wrapped DeadlineExceeded", err)
	}
	if value != "" || ok {
		t.Fatalf("Get() = (%q, %v) on failure, want (\"\", false)", value, ok)
	}
}

func TestReadAfterWritesAndDelete(t *testing.T) {
	c, _ := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
	ctx := context.Background()

	if err := c.Put(ctx, "key", "one"); err != nil {
		t.Fatalf("Put(one) error = %v", err)
	}
	if value, ok, err := c.Get(ctx, "key"); err != nil || !ok || value != "one" {
		t.Fatalf("Get() = (%q, %v, %v), want (one, true, nil)", value, ok, err)
	}

	if err := c.Put(ctx, "key", "two"); err != nil {
		t.Fatalf("Put(two) error = %v", err)
	}
	if value, ok, err := c.Get(ctx, "key"); err != nil || !ok || value != "two" {
		t.Fatalf("Get() = (%q, %v, %v), want (two, true, nil)", value, ok, err)
	}

	if err := c.Delete(ctx, "key"); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if value, ok, err := c.Get(ctx, "key"); err != nil || ok || value != "" {
		t.Fatalf("Get() after Delete = (%q, %v, %v), want (\"\", false, nil)", value, ok, err)
	}

	if err := c.Put(ctx, "key", "three"); err != nil {
		t.Fatalf("Put(three) error = %v", err)
	}
	if value, ok, err := c.Get(ctx, "key"); err != nil || !ok || value != "three" {
		t.Fatalf("Get() = (%q, %v, %v), want (three, true, nil)", value, ok, err)
	}
}

func TestNextVersionIsStrictlyIncreasing(t *testing.T) {
	r := newTestRing(t, "a")
	c, err := New(Config{N: 1, W: 1, R: 1}, r, "node-a", map[string]Replica{"a": newFakeReplica()})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	seq := []int64{100, 90, 100, 105}
	next := 0
	c.clock = func() int64 {
		v := seq[next]
		next++
		return v
	}
	want := []int64{100, 101, 102, 105}
	for i, wantTS := range want {
		got := c.nextVersion()
		if got.Timestamp != wantTS || got.NodeID != "node-a" {
			t.Fatalf("nextVersion #%d = %+v, want Timestamp=%d NodeID=node-a", i, got, wantTS)
		}
	}
}

func TestNextVersionConcurrent(t *testing.T) {
	r := newTestRing(t, "a")
	c, err := New(Config{N: 1, W: 1, R: 1}, r, "node-a", map[string]Replica{"a": newFakeReplica()})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	c.clock = func() int64 { return 500 }

	const count = 100
	timestamps := make(chan int64, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			timestamps <- c.nextVersion().Timestamp
		}()
	}
	wg.Wait()
	close(timestamps)

	seen := make(map[int64]bool, count)
	for ts := range timestamps {
		if seen[ts] {
			t.Fatalf("duplicate timestamp %d", ts)
		}
		seen[ts] = true
	}
	if len(seen) != count {
		t.Fatalf("got %d unique timestamps, want %d", len(seen), count)
	}
}

func TestConcurrentOperations(t *testing.T) {
	c, _ := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: 2 * time.Second}, "a", "b", "c")
	ctx := context.Background()

	const (
		writers    = 4
		iterations = 20
	)
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, writers*2)

	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			key := fmt.Sprintf("key-%d", g)
			for i := 0; i < iterations; i++ {
				if err := c.Put(ctx, key, fmt.Sprintf("v-%d", i)); err != nil {
					errCh <- err
					return
				}
			}
			if err := c.Delete(ctx, key); err != nil {
				errCh <- err
			}
		}(g)
	}
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				if _, _, err := c.Get(ctx, fmt.Sprintf("key-%d", i%writers)); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}

	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent operation error = %v", err)
	}

	for g := 0; g < writers; g++ {
		key := fmt.Sprintf("key-%d", g)
		if value, ok, err := c.Get(ctx, key); err != nil || ok || value != "" {
			t.Fatalf("Get(%q) after delete = (%q, %v, %v), want (\"\", false, nil)", key, value, ok, err)
		}
	}
}

func TestPutDoesNotCountStaleRejections(t *testing.T) {
	newer := store.Entry{Value: "newer", Version: store.Version{Timestamp: 300, NodeID: "other"}}

	t.Run("all replicas reject", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
		c.clock = func() int64 { return 100 }
		for _, node := range []string{"a", "b", "c"} {
			fakes[node].plant("key", newer)
		}

		err := c.Put(context.Background(), "key", "stale")
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Put() error = %v, want ErrUnavailable", err)
		}
		if !strings.Contains(err.Error(), "rejected version 100") {
			t.Fatalf("Put() error = %v, want rejected version detail", err)
		}
		for _, node := range []string{"a", "b", "c"} {
			if got, ok := fakes[node].get("key"); !ok || got != newer {
				t.Fatalf("replica %q entry = (%+v, %v), want unchanged %+v", node, got, ok, newer)
			}
		}
	})

	t.Run("rejecting replica is not an ack", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
		c.clock = func() int64 { return 100 }
		fakes["a"].plant("key", newer)
		fakes["b"].setPutErr(errors.New("down"))

		err := c.Put(context.Background(), "key", "stale")
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Put() error = %v, want ErrUnavailable", err)
		}
		if !strings.Contains(err.Error(), "replica a: rejected") || !strings.Contains(err.Error(), "replica b: down") {
			t.Fatalf("Put() error = %v, want rejection and replica failure included", err)
		}
		gotC, okC := fakes["c"].get("key")
		if !okC || gotC.Value != "stale" || gotC.Version.Timestamp != 100 {
			t.Fatalf("replica c entry = (%+v, %v), want partial stale write", gotC, okC)
		}
	})

	t.Run("rejection tolerated when W other replicas apply", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
		c.clock = func() int64 { return 100 }
		fakes["a"].plant("key", newer)

		if err := c.Put(context.Background(), "key", "value"); err != nil {
			t.Fatalf("Put() error = %v", err)
		}
		if got, _ := fakes["a"].get("key"); got != newer {
			t.Fatalf("replica a entry = %+v, want unchanged %+v", got, newer)
		}
		for _, node := range []string{"b", "c"} {
			got, ok := fakes[node].get("key")
			if !ok || got.Value != "value" || got.Version.Timestamp != 100 {
				t.Fatalf("replica %q entry = (%+v, %v), want value at 100", node, got, ok)
			}
		}
	})

	t.Run("stale delete rejected", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
		c.clock = func() int64 { return 100 }
		for _, node := range []string{"a", "b", "c"} {
			fakes[node].plant("key", newer)
		}
		if err := c.Delete(context.Background(), "key"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Delete() error = %v, want ErrUnavailable", err)
		}
		for _, node := range []string{"a", "b", "c"} {
			if got, _ := fakes[node].get("key"); got != newer {
				t.Fatalf("replica %q entry = %+v after stale delete, want %+v", node, got, newer)
			}
		}
	})

	t.Run("identical duplicate is acknowledged", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
		c.clock = func() int64 { return 100 }
		duplicate := store.Entry{Value: "same", Version: store.Version{Timestamp: 100, NodeID: "local"}}
		for _, node := range []string{"a", "b", "c"} {
			fakes[node].plant("key", duplicate)
		}
		if err := c.Put(context.Background(), "key", "same"); err != nil {
			t.Fatalf("Put() of identical duplicate error = %v, want nil", err)
		}
	})
}

func TestDeleteFailsWithoutWriteQuorum(t *testing.T) {
	c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, "a", "b", "c")
	fakes["a"].setPutErr(errors.New("down a"))
	fakes["b"].setPutErr(errors.New("down b"))

	err := c.Delete(context.Background(), "key")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Delete() error = %v, want ErrUnavailable", err)
	}
	if !strings.Contains(err.Error(), "replica a") || !strings.Contains(err.Error(), "replica b") {
		t.Fatalf("Delete() error = %v, want both replica failures included", err)
	}
}

func TestQuorumIntersects(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		want bool
	}{
		{name: "defaults", cfg: DefaultConfig(), want: true},
		{name: "W plus R equals N", cfg: Config{N: 3, W: 2, R: 1}, want: false},
		{name: "strict majority", cfg: Config{N: 5, W: 3, R: 3}, want: true},
		{name: "weak quorums", cfg: Config{N: 3, W: 1, R: 1}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.QuorumIntersects(); got != tc.want {
				t.Fatalf("QuorumIntersects() = %v, want %v", got, tc.want)
			}
		})
	}

	r := newTestRing(t, "a", "b", "c")
	reps := map[string]Replica{
		"a": newFakeReplica(),
		"b": newFakeReplica(),
		"c": newFakeReplica(),
	}
	if _, err := New(Config{N: 3, W: 1, R: 1}, r, "local", reps); err != nil {
		t.Fatalf("New() with non-intersecting quorum error = %v, want nil", err)
	}
}

func TestCancelDuringOperation(t *testing.T) {
	t.Run("put", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Minute}, "a", "b", "c")
		gate := make(chan struct{})
		defer close(gate)
		for _, node := range []string{"a", "b", "c"} {
			fakes[node].setPutGate(gate)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- c.Put(ctx, "key", "value") }()
		waitStarted(t, fakes, []string{"a", "b", "c"}, false)
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("Put() error = %v, want ErrUnavailable", err)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Put() error = %v, want wrapped context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Put did not return after context cancellation")
		}
	})

	t.Run("get", func(t *testing.T) {
		c, fakes := newTestCoordinator(t, Config{N: 3, W: 2, R: 2, Timeout: time.Minute}, "a", "b", "c")
		gate := make(chan struct{})
		defer close(gate)
		for _, node := range []string{"a", "b", "c"} {
			fakes[node].setGetGate(gate)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		type result struct {
			value string
			ok    bool
			err   error
		}
		done := make(chan result, 1)
		go func() {
			value, ok, err := c.Get(ctx, "key")
			done <- result{value: value, ok: ok, err: err}
		}()
		waitStarted(t, fakes, []string{"a", "b", "c"}, true)
		cancel()

		select {
		case got := <-done:
			if !errors.Is(got.err, ErrUnavailable) {
				t.Fatalf("Get() error = %v, want ErrUnavailable", got.err)
			}
			if !errors.Is(got.err, context.Canceled) {
				t.Fatalf("Get() error = %v, want wrapped context.Canceled", got.err)
			}
			if got.value != "" || got.ok {
				t.Fatalf("Get() = (%q, %v) on cancellation, want (\"\", false)", got.value, got.ok)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Get did not return after context cancellation")
		}
	})
}

func TestNextVersionSaturatesAtMaxInt64(t *testing.T) {
	r := newTestRing(t, "a")
	c, err := New(Config{N: 1, W: 1, R: 1}, r, "node-a", map[string]Replica{"a": newFakeReplica()})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	c.lastTimestamp = math.MaxInt64
	c.clock = func() int64 { return 0 }
	if got := c.nextVersion(); got.Timestamp != math.MaxInt64 {
		t.Fatalf("nextVersion() timestamp = %d, want MaxInt64", got.Timestamp)
	}
}

func waitStarted(t *testing.T, fakes map[string]*fakeReplica, nodes []string, get bool) {
	t.Helper()
	for _, node := range nodes {
		ch := fakes[node].putStarted
		if get {
			ch = fakes[node].getStarted
		}
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for replica %q to start", node)
		}
	}
}
