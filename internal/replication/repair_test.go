package replication

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"distkv/internal/failure"
	"distkv/internal/store"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type fakeProber struct {
	mu   sync.Mutex
	errs map[string]error
}

func newFakeProber() *fakeProber {
	return &fakeProber{errs: make(map[string]error)}
}

func (p *fakeProber) Probe(ctx context.Context, nodeID string) error {
	p.mu.Lock()
	err := p.errs[nodeID]
	p.mu.Unlock()
	if err != nil {
		return err
	}
	return ctx.Err()
}

func (p *fakeProber) setErr(nodeID string, err error) {
	p.mu.Lock()
	if err == nil {
		delete(p.errs, nodeID)
	} else {
		p.errs[nodeID] = err
	}
	p.mu.Unlock()
}

func newTestCoordinatorWithOptions(t *testing.T, cfg Config, opts Options, nodes ...string) (*Coordinator, map[string]*fakeReplica) {
	t.Helper()
	r := newTestRing(t, nodes...)
	fakes := make(map[string]*fakeReplica, len(nodes))
	reps := make(map[string]Replica, len(nodes))
	for _, node := range nodes {
		f := newFakeReplica()
		fakes[node] = f
		reps[node] = f
	}
	c, err := NewWithOptions(cfg, r, "local", reps, opts)
	if err != nil {
		t.Fatalf("NewWithOptions() error = %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, fakes
}

func TestNewWithOptionsValidation(t *testing.T) {
	r := newTestRing(t, "a")
	reps := map[string]Replica{"a": newFakeReplica()}

	if _, err := NewWithOptions(Config{N: 1, W: 1, R: 1}, r, "local", reps, Options{MaxHintsPerNode: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("MaxHintsPerNode=-1 error = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewWithOptions(Config{N: 1, W: 1, R: 1}, r, "local", reps, Options{HintReplayInterval: -time.Millisecond}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("HintReplayInterval=-1ms error = %v, want ErrInvalidConfig", err)
	}
}

func TestReadRepairConvergesStaleAndMissingReplicas(t *testing.T) {
	t.Run("stale replica in quorum", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{}, "a", "b", "c")
		newest := store.Entry{Value: "v2", Version: store.Version{Timestamp: 200, NodeID: "local"}}
		fakes["a"].plant("key", newest)
		fakes["b"].plant("key", store.Entry{Value: "v1", Version: store.Version{Timestamp: 100, NodeID: "local"}})
		fakes["c"].setGetErr(errors.New("unreachable"))

		val, ok, err := c.Get(context.Background(), "key")
		if err != nil || !ok || val != "v2" {
			t.Fatalf("Get() = (%q, %v, %v), want (v2, true, nil)", val, ok, err)
		}
		if err := c.WaitBackground(context.Background()); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got, ok := fakes["b"].get("key"); !ok || got != newest {
			t.Fatalf("stale replica b after read repair = (%+v, %v), want %+v", got, ok, newest)
		}
	})

	t.Run("missing key on replica", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{}, "a", "b", "c")
		newest := store.Entry{Value: "v2", Version: store.Version{Timestamp: 200, NodeID: "local"}}
		fakes["a"].plant("key", newest)
		fakes["b"].plant("key", newest)

		val, ok, err := c.Get(context.Background(), "key")
		if err != nil || !ok || val != "v2" {
			t.Fatalf("Get() = (%q, %v, %v), want (v2, true, nil)", val, ok, err)
		}
		if err := c.WaitBackground(context.Background()); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got, ok := fakes["c"].get("key"); !ok || got != newest {
			t.Fatalf("missing replica c after read repair = (%+v, %v), want %+v", got, ok, newest)
		}
	})

	t.Run("straggler beyond R is repaired", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{}, "a", "b", "c")
		newest := store.Entry{Value: "v2", Version: store.Version{Timestamp: 200, NodeID: "local"}}
		fakes["a"].plant("key", newest)
		fakes["b"].plant("key", newest)
		fakes["c"].plant("key", store.Entry{Value: "v1", Version: store.Version{Timestamp: 100, NodeID: "local"}})

		gate := make(chan struct{})
		fakes["c"].setGetGate(gate)

		val, ok, err := c.Get(context.Background(), "key")
		if err != nil || !ok || val != "v2" {
			t.Fatalf("Get() = (%q, %v, %v), want (v2, true, nil)", val, ok, err)
		}
		// Release straggler after Get already returned on R=2.
		close(gate)

		if err := c.WaitBackground(context.Background()); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got, ok := fakes["c"].get("key"); !ok || got != newest {
			t.Fatalf("straggler c after read repair = (%+v, %v), want %+v", got, ok, newest)
		}
	})

	t.Run("tombstone propagates to stale live replica", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{}, "a", "b", "c")
		tomb := store.Entry{Version: store.Version{Timestamp: 300, NodeID: "local"}, Tombstone: true}
		fakes["a"].plant("key", tomb)
		fakes["b"].plant("key", tomb)
		fakes["c"].plant("key", store.Entry{Value: "zombie", Version: store.Version{Timestamp: 100, NodeID: "local"}})

		val, ok, err := c.Get(context.Background(), "key")
		if err != nil || ok || val != "" {
			t.Fatalf("Get() = (%q, %v, %v), want (\"\", false, nil)", val, ok, err)
		}
		if err := c.WaitBackground(context.Background()); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got, ok := fakes["c"].get("key"); !ok || got != tomb {
			t.Fatalf("replica c after tombstone repair = (%+v, %v), want %+v", got, ok, tomb)
		}
	})

	t.Run("disabled read repair leaves stale replica unchanged", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{DisableReadRepair: true}, "a", "b", "c")
		stale := store.Entry{Value: "v1", Version: store.Version{Timestamp: 100, NodeID: "local"}}
		newest := store.Entry{Value: "v2", Version: store.Version{Timestamp: 200, NodeID: "local"}}
		fakes["a"].plant("key", newest)
		fakes["b"].plant("key", stale)
		fakes["c"].plant("key", newest)

		val, ok, err := c.Get(context.Background(), "key")
		if err != nil || !ok || val != "v2" {
			t.Fatalf("Get() = (%q, %v, %v), want (v2, true, nil)", val, ok, err)
		}
		if err := c.WaitBackground(context.Background()); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got, ok := fakes["b"].get("key"); !ok || got != stale {
			t.Fatalf("replica b = (%+v, %v), want unchanged stale %+v", got, ok, stale)
		}
	})
}

func TestHintedHandoffNodeDownThenBackUpConverges(t *testing.T) {
	clk := newFakeClock(time.Unix(5000, 0))
	prober := newFakeProber()
	detector, err := failure.New(failure.Config{
		Interval:       50 * time.Millisecond,
		ProbeTimeout:   50 * time.Millisecond,
		SuspectTimeout: 200 * time.Millisecond,
		DownTimeout:    500 * time.Millisecond,
		Clock:          clk.Now,
	}, prober, "a", "b", "c")
	if err != nil {
		t.Fatalf("failure.New() error = %v", err)
	}

	c, fakes := newTestCoordinatorWithOptions(
		t,
		Config{N: 3, W: 2, R: 2, Timeout: time.Second},
		Options{Detector: detector},
		"a", "b", "c",
	)
	ctx := context.Background()

	// Initial writes with all replicas healthy.
	if err := c.Put(ctx, "k1", "v1"); err != nil {
		t.Fatalf("Put(k1, v1) error = %v", err)
	}
	if err := c.Put(ctx, "k3", "alive-before-down"); err != nil {
		t.Fatalf("Put(k3) error = %v", err)
	}
	if err := c.WaitBackground(ctx); err != nil {
		t.Fatalf("WaitBackground() error = %v", err)
	}

	// Node "c" goes down: probes fail and DownTimeout elapses.
	prober.setErr("c", errors.New("connection refused"))
	fakes["c"].setPutErr(errors.New("down"))
	fakes["c"].setGetErr(errors.New("down"))
	clk.Advance(600 * time.Millisecond)
	if err := detector.ProbeOnce(ctx); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := detector.State("c"); st != failure.Down {
		t.Fatalf("State(c) = %v, want Down", st)
	}

	putCallsBefore := fakes["c"].putCalls()

	// Mutations while "c" is Down succeed on quorum (a, b) and queue hints for c.
	if err := c.Put(ctx, "k1", "v2"); err != nil {
		t.Fatalf("Put(k1, v2) error = %v", err)
	}
	if err := c.Put(ctx, "k1", "v3"); err != nil {
		t.Fatalf("Put(k1, v3) error = %v", err)
	}
	if err := c.Put(ctx, "k2", "hello"); err != nil {
		t.Fatalf("Put(k2, hello) error = %v", err)
	}
	if err := c.Delete(ctx, "k3"); err != nil {
		t.Fatalf("Delete(k3) error = %v", err)
	}
	if err := c.WaitBackground(ctx); err != nil {
		t.Fatalf("WaitBackground() error = %v", err)
	}

	// Because detector marked "c" Down, coordinator skipped sending RPCs to "c".
	if got := fakes["c"].putCalls(); got != putCallsBefore {
		t.Fatalf("down replica c received %d PutVersioned calls while Down, want 0 new calls", got-putCallsBefore)
	}
	// Overwrites on k1 coalesce into a single hint per key.
	if got := c.PendingHintsFor("c"); got != 3 {
		t.Fatalf("PendingHintsFor(c) = %d, want 3 (k1, k2, k3)", got)
	}

	// Node "c" comes back up and answers heartbeats -> triggers replay.
	prober.setErr("c", nil)
	fakes["c"].setPutErr(nil)
	fakes["c"].setGetErr(nil)
	clk.Advance(100 * time.Millisecond)
	if err := detector.ProbeOnce(ctx); err != nil {
		t.Fatalf("ProbeOnce(recovery) error = %v", err)
	}
	if st, _ := detector.State("c"); st != failure.Alive {
		t.Fatalf("State(c) after recovery = %v, want Alive", st)
	}

	if err := c.WaitBackground(ctx); err != nil {
		t.Fatalf("WaitBackground(after recovery) error = %v", err)
	}
	if got := c.PendingHints(); got != 0 {
		t.Fatalf("PendingHints() after recovery = %d, want 0", got)
	}

	// All 3 replicas converged to identical entries without requiring a Get.
	for _, key := range []string{"k1", "k2", "k3"} {
		want, ok := fakes["a"].get(key)
		if !ok {
			t.Fatalf("primary a missing %q", key)
		}
		for _, node := range []string{"b", "c"} {
			got, gotOK := fakes[node].get(key)
			if !gotOK || got != want {
				t.Fatalf("replica %s[%q] = (%+v, %v), want %+v", node, key, got, gotOK, want)
			}
		}
	}
}

func TestHintedHandoffDoesNotReplayWhileSuspect(t *testing.T) {
	clk := newFakeClock(time.Unix(6000, 0))
	prober := newFakeProber()
	detector, err := failure.New(failure.Config{
		SuspectTimeout: 100 * time.Millisecond,
		DownTimeout:    500 * time.Millisecond,
		Clock:          clk.Now,
	}, prober, "a", "b", "c")
	if err != nil {
		t.Fatalf("failure.New() error = %v", err)
	}

	c, fakes := newTestCoordinatorWithOptions(
		t,
		Config{N: 3, W: 2, R: 2, Timeout: time.Second},
		Options{Detector: detector},
		"a", "b", "c",
	)
	ctx := context.Background()

	// Make c fail PutVersioned and enter Suspect state.
	fakes["c"].setPutErr(errors.New("flaky"))
	prober.setErr("c", errors.New("timeout"))
	clk.Advance(150 * time.Millisecond)
	_ = detector.ProbeOnce(ctx)
	if st, _ := detector.State("c"); st != failure.Suspect {
		t.Fatalf("State(c) = %v, want Suspect", st)
	}

	if err := c.Put(ctx, "k", "v1"); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := c.WaitBackground(ctx); err != nil {
		t.Fatalf("WaitBackground() error = %v", err)
	}
	if got := c.PendingHintsFor("c"); got != 1 {
		t.Fatalf("PendingHintsFor(c) = %d, want 1", got)
	}

	// Clear replica error, but detector still sees c as Suspect: FlushHints skips c.
	fakes["c"].setPutErr(nil)
	if err := c.FlushHints(ctx); err != nil {
		t.Fatalf("FlushHints() while suspect error = %v", err)
	}
	if got := c.PendingHintsFor("c"); got != 1 {
		t.Fatalf("PendingHintsFor(c) while Suspect = %d, want 1", got)
	}

	// Probe succeeds -> c returns to Alive and replays hint.
	prober.setErr("c", nil)
	clk.Advance(50 * time.Millisecond)
	_ = detector.ProbeOnce(ctx)
	if err := c.WaitBackground(ctx); err != nil {
		t.Fatalf("WaitBackground() error = %v", err)
	}
	if got := c.PendingHintsFor("c"); got != 0 {
		t.Fatalf("PendingHintsFor(c) after Alive = %d, want 0", got)
	}
	if got, ok := fakes["c"].get("k"); !ok || got.Value != "v1" {
		t.Fatalf("replica c[k] = (%+v, %v), want v1", got, ok)
	}
}

func TestHintedHandoffEdgeCases(t *testing.T) {
	t.Run("failed write queues no hints", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{}, "a", "b", "c")
		fakes["b"].setPutErr(errors.New("down"))
		fakes["c"].setPutErr(errors.New("down"))
		if err := c.Put(context.Background(), "k", "v"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Put() error = %v, want ErrUnavailable", err)
		}
		if got := c.PendingHints(); got != 0 {
			t.Fatalf("PendingHints() after failed write = %d, want 0", got)
		}
	})

	t.Run("replay failure preserves newer hint and clears stale hint", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{}, "a", "b", "c")
		ctx := context.Background()
		fakes["c"].setPutErr(errors.New("down"))
		if err := c.Put(ctx, "k", "v1"); err != nil {
			t.Fatalf("Put(v1) error = %v", err)
		}
		if err := c.WaitBackground(ctx); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got := c.PendingHintsFor("c"); got != 1 {
			t.Fatalf("PendingHintsFor(c) = %d, want 1", got)
		}

		// Flush while c still errors keeps hint queued.
		if err := c.FlushHints(ctx); err == nil {
			t.Fatal("FlushHints() while c errors = nil, want error")
		}
		if got := c.PendingHintsFor("c"); got != 1 {
			t.Fatalf("PendingHintsFor(c) after failed flush = %d, want 1", got)
		}

		// Even if c already received a newer version directly, FlushHints sees
		// err==nil (applied=false) and clears the obsolete hint.
		fakes["c"].setPutErr(nil)
		newer := store.Entry{Value: "v2", Version: store.Version{Timestamp: time.Now().Add(time.Hour).UnixNano(), NodeID: "other"}}
		fakes["c"].plant("k", newer)
		if err := c.FlushHints(ctx); err != nil {
			t.Fatalf("FlushHints() error = %v", err)
		}
		if got := c.PendingHintsFor("c"); got != 0 {
			t.Fatalf("PendingHintsFor(c) = %d, want 0", got)
		}
		if got, _ := fakes["c"].get("k"); got != newer {
			t.Fatalf("c[k] = %+v, want newer %+v preserved", got, newer)
		}
	})

	t.Run("max hints per node bounds memory", func(t *testing.T) {
		c, fakes := newTestCoordinatorWithOptions(t, Config{N: 3, W: 2, R: 2, Timeout: time.Second}, Options{MaxHintsPerNode: 2}, "a", "b", "c")
		ctx := context.Background()
		fakes["c"].setPutErr(errors.New("down"))

		for _, k := range []string{"k1", "k2", "k3"} {
			if err := c.Put(ctx, k, "v1"); err != nil {
				t.Fatalf("Put(%s) error = %v", k, err)
			}
		}
		// Updating an existing hinted key succeeds even at cap.
		if err := c.Put(ctx, "k1", "v2"); err != nil {
			t.Fatalf("Put(k1, v2) error = %v", err)
		}
		if err := c.WaitBackground(ctx); err != nil {
			t.Fatalf("WaitBackground() error = %v", err)
		}
		if got := c.PendingHintsFor("c"); got != 2 {
			t.Fatalf("PendingHintsFor(c) = %d, want 2", got)
		}
	})
}

func TestPeriodicHintReplayerAndClose(t *testing.T) {
	c, fakes := newTestCoordinatorWithOptions(
		t,
		Config{N: 3, W: 2, R: 2, Timeout: time.Second},
		Options{HintReplayInterval: 5 * time.Millisecond},
		"a", "b", "c",
	)
	ctx := context.Background()
	fakes["c"].setPutErr(errors.New("transient"))
	if err := c.Put(ctx, "k", "v1"); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if got := c.PendingHintsFor("c"); got > 1 {
		t.Fatalf("PendingHintsFor(c) = %d, want <= 1", got)
	}

	// Clear error and wait for the periodic replayer to flush the hint.
	fakes["c"].setPutErr(nil)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := fakes["c"].get("k"); ok && got.Value == "v1" && c.PendingHints() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got, ok := fakes["c"].get("k"); !ok || got.Value != "v1" {
		t.Fatalf("replica c[k] = (%+v, %v), want v1 via periodic replayer", got, ok)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	// Close is idempotent.
	if err := c.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}

func TestConcurrentRepairAndHintReplay(t *testing.T) {
	clk := newFakeClock(time.Unix(7000, 0))
	prober := newFakeProber()
	detector, err := failure.New(failure.Config{
		SuspectTimeout: 50 * time.Millisecond,
		DownTimeout:    150 * time.Millisecond,
		Clock:          clk.Now,
	}, prober, "a", "b", "c")
	if err != nil {
		t.Fatalf("failure.New() error = %v", err)
	}

	c, fakes := newTestCoordinatorWithOptions(
		t,
		Config{N: 3, W: 2, R: 2, Timeout: time.Second},
		Options{Detector: detector, HintReplayInterval: 5 * time.Millisecond},
		"a", "b", "c",
	)

	ctx := context.Background()
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				key := fmt.Sprintf("k-%d-%d", id, i%5)
				if err := c.Put(ctx, key, fmt.Sprintf("val-%d", i)); err != nil {
					errCh <- err
					return
				}
				if _, _, err := c.Get(ctx, key); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}

	// Concurrently flap node "c" down and back up via detector + replica errors.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			prober.setErr("c", errors.New("down"))
			fakes["c"].setPutErr(errors.New("down"))
			fakes["c"].setGetErr(errors.New("down"))
			clk.Advance(200 * time.Millisecond)
			_ = detector.ProbeOnce(ctx)
			_ = c.FlushHints(ctx)

			prober.setErr("c", nil)
			fakes["c"].setPutErr(nil)
			fakes["c"].setGetErr(nil)
			_ = detector.ProbeOnce(ctx)
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent operation error = %v", err)
	}

	if err := c.FlushHints(ctx); err != nil {
		t.Fatalf("final FlushHints() error = %v", err)
	}
	if err := c.WaitBackground(ctx); err != nil {
		t.Fatalf("WaitBackground() error = %v", err)
	}
}
