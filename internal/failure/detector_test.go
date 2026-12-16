package failure

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
	mu    sync.Mutex
	errs  map[string]error
	gates map[string]chan struct{}
	calls map[string]int
}

func newFakeProber() *fakeProber {
	return &fakeProber{
		errs:  make(map[string]error),
		gates: make(map[string]chan struct{}),
		calls: make(map[string]int),
	}
}

func (p *fakeProber) Probe(ctx context.Context, nodeID string) error {
	p.mu.Lock()
	p.calls[nodeID]++
	err := p.errs[nodeID]
	gate := p.gates[nodeID]
	p.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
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

func (p *fakeProber) setGate(nodeID string, gate chan struct{}) {
	p.mu.Lock()
	if gate == nil {
		delete(p.gates, nodeID)
	} else {
		p.gates[nodeID] = gate
	}
	p.mu.Unlock()
}

func (p *fakeProber) callCount(nodeID string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[nodeID]
}

func TestStateString(t *testing.T) {
	cases := []struct {
		state State
		want  string
	}{
		{Alive, "alive"},
		{Suspect, "suspect"},
		{Down, "down"},
		{State(99), "unknown(99)"},
	}
	for _, tc := range cases {
		if got := tc.state.String(); got != tc.want {
			t.Errorf("State(%d).String() = %q, want %q", tc.state, got, tc.want)
		}
	}
}

func TestNewValidatesConfigAndNodes(t *testing.T) {
	okProber := newFakeProber()
	valid := DefaultConfig()

	tests := []struct {
		name    string
		cfg     Config
		prober  Prober
		nodes   []string
		wantErr error
	}{
		{name: "nil prober", cfg: valid, prober: nil, wantErr: ErrInvalidConfig},
		{name: "negative interval", cfg: Config{Interval: -time.Millisecond}, prober: okProber, wantErr: ErrInvalidConfig},
		{name: "negative probe timeout", cfg: Config{ProbeTimeout: -time.Millisecond}, prober: okProber, wantErr: ErrInvalidConfig},
		{name: "negative suspect timeout", cfg: Config{SuspectTimeout: -time.Millisecond}, prober: okProber, wantErr: ErrInvalidConfig},
		{name: "negative down timeout", cfg: Config{DownTimeout: -time.Millisecond}, prober: okProber, wantErr: ErrInvalidConfig},
		{name: "down equals suspect", cfg: Config{SuspectTimeout: time.Second, DownTimeout: time.Second}, prober: okProber, wantErr: ErrInvalidConfig},
		{name: "down below suspect", cfg: Config{SuspectTimeout: 2 * time.Second, DownTimeout: time.Second}, prober: okProber, wantErr: ErrInvalidConfig},
		{name: "empty node id", cfg: valid, prober: okProber, nodes: []string{"a", ""}, wantErr: ErrInvalidNode},
		{name: "duplicate node id", cfg: valid, prober: okProber, nodes: []string{"a", "b", "a"}, wantErr: ErrDuplicateNode},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.cfg, tc.prober, tc.nodes...)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("New() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestStateTransitionsAndRecovery(t *testing.T) {
	clk := newFakeClock(time.Unix(1000, 0))
	prober := newFakeProber()
	cfg := Config{
		Interval:       100 * time.Millisecond,
		ProbeTimeout:   50 * time.Millisecond,
		SuspectTimeout: 500 * time.Millisecond,
		DownTimeout:    1500 * time.Millisecond,
		Clock:          clk.Now,
	}

	d, err := New(cfg, prober, "a", "b")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	type event struct {
		node     string
		from, to State
	}
	var eventsMu sync.Mutex
	var events []event
	unsub := d.Subscribe(func(nodeID string, from, to State) {
		// Verify subscribers can query Detector without deadlocking.
		_, _ = d.State(nodeID)
		eventsMu.Lock()
		events = append(events, event{node: nodeID, from: from, to: to})
		eventsMu.Unlock()
	})
	defer unsub()

	// Initial state is Alive.
	for _, id := range []string{"a", "b"} {
		if st, ok := d.State(id); !ok || st != Alive {
			t.Fatalf("initial State(%q) = (%v, %v), want (Alive, true)", id, st, ok)
		}
	}

	// Make "b" fail probes; keep "a" healthy.
	prober.setErr("b", errors.New("connection refused"))

	// Below SuspectTimeout: "b" stays Alive even if one probe failed.
	clk.Advance(400 * time.Millisecond)
	if err := d.ProbeOnce(context.Background()); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := d.State("b"); st != Alive {
		t.Fatalf("State(b) before SuspectTimeout = %v, want Alive", st)
	}

	// Cross SuspectTimeout: "a" stayed fresh via ProbeOnce; "b" becomes Suspect.
	clk.Advance(200 * time.Millisecond)
	if err := d.ProbeOnce(context.Background()); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := d.State("a"); st != Alive {
		t.Fatalf("State(a) = %v, want Alive", st)
	}
	if st, _ := d.State("b"); st != Suspect {
		t.Fatalf("State(b) = %v, want Suspect", st)
	}

	// Cross DownTimeout: "b" becomes Down.
	clk.Advance(1000 * time.Millisecond)
	if err := d.ProbeOnce(context.Background()); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := d.State("b"); st != Down {
		t.Fatalf("State(b) = %v, want Down", st)
	}

	// Bring "b" back up: ProbeOnce restores it to Alive.
	prober.setErr("b", nil)
	clk.Advance(100 * time.Millisecond)
	if err := d.ProbeOnce(context.Background()); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := d.State("b"); st != Alive {
		t.Fatalf("State(b) after recovery = %v, want Alive", st)
	}

	eventsMu.Lock()
	defer eventsMu.Unlock()
	wantEvents := []event{
		{node: "b", from: Alive, to: Suspect},
		{node: "b", from: Suspect, to: Down},
		{node: "b", from: Down, to: Alive},
	}
	if len(events) != len(wantEvents) {
		t.Fatalf("events = %+v, want %+v", events, wantEvents)
	}
	for i := range wantEvents {
		if events[i] != wantEvents[i] {
			t.Fatalf("events[%d] = %+v, want %+v", i, events[i], wantEvents[i])
		}
	}
}

func TestProbeTimeoutMarksHangingNodeSuspectAndDown(t *testing.T) {
	clk := newFakeClock(time.Unix(2000, 0))
	prober := newFakeProber()
	gate := make(chan struct{})
	defer close(gate)
	prober.setGate("slow", gate)

	cfg := Config{
		Interval:       50 * time.Millisecond,
		ProbeTimeout:   15 * time.Millisecond,
		SuspectTimeout: 100 * time.Millisecond,
		DownTimeout:    250 * time.Millisecond,
		Clock:          clk.Now,
	}
	d, err := New(cfg, prober, "slow")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	clk.Advance(120 * time.Millisecond)
	if err := d.ProbeOnce(context.Background()); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := d.State("slow"); st != Suspect {
		t.Fatalf("State(slow) = %v, want Suspect", st)
	}

	clk.Advance(150 * time.Millisecond)
	if err := d.ProbeOnce(context.Background()); err != nil {
		t.Fatalf("ProbeOnce() error = %v", err)
	}
	if st, _ := d.State("slow"); st != Down {
		t.Fatalf("State(slow) = %v, want Down", st)
	}
}

func TestRecordHeartbeatAndMembership(t *testing.T) {
	clk := newFakeClock(time.Unix(3000, 0))
	d, err := New(Config{
		SuspectTimeout: 100 * time.Millisecond,
		DownTimeout:    300 * time.Millisecond,
		Clock:          clk.Now,
	}, newFakeProber(), "a")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	// Unknown node heartbeat is ignored.
	d.RecordHeartbeat("missing")
	if _, ok := d.State("missing"); ok {
		t.Fatal("unknown node appeared after RecordHeartbeat")
	}

	clk.Advance(350 * time.Millisecond)
	d.Evaluate()
	if st, _ := d.State("a"); st != Down {
		t.Fatalf("State(a) = %v, want Down", st)
	}

	// Direct heartbeat restores Alive.
	d.RecordHeartbeat("a")
	if st, _ := d.State("a"); st != Alive {
		t.Fatalf("State(a) after RecordHeartbeat = %v, want Alive", st)
	}

	// AddNode / RemoveNode errors and Snapshot copy safety.
	if err := d.AddNode(""); !errors.Is(err, ErrInvalidNode) {
		t.Fatalf("AddNode(\"\") error = %v, want ErrInvalidNode", err)
	}
	if err := d.AddNode("a"); !errors.Is(err, ErrDuplicateNode) {
		t.Fatalf("AddNode(\"a\") error = %v, want ErrDuplicateNode", err)
	}
	if err := d.AddNode("b"); err != nil {
		t.Fatalf("AddNode(\"b\") error = %v", err)
	}
	snap := d.Snapshot()
	if snap["a"] != Alive || snap["b"] != Alive || len(snap) != 2 {
		t.Fatalf("Snapshot() = %+v, want a=Alive, b=Alive", snap)
	}
	snap["a"] = Down
	if st, _ := d.State("a"); st != Alive {
		t.Fatal("mutating Snapshot affected Detector internal state")
	}

	if err := d.RemoveNode(""); !errors.Is(err, ErrInvalidNode) {
		t.Fatalf("RemoveNode(\"\") error = %v, want ErrInvalidNode", err)
	}
	if err := d.RemoveNode("missing"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("RemoveNode(\"missing\") error = %v, want ErrUnknownNode", err)
	}
	if err := d.RemoveNode("b"); err != nil {
		t.Fatalf("RemoveNode(\"b\") error = %v", err)
	}
	if _, ok := d.State("b"); ok {
		t.Fatal("removed node still tracked")
	}
}

func TestSubscribeUnsubscribeAndCanceledContext(t *testing.T) {
	clk := newFakeClock(time.Unix(4000, 0))
	d, err := New(Config{
		SuspectTimeout: 100 * time.Millisecond,
		DownTimeout:    200 * time.Millisecond,
		Clock:          clk.Now,
	}, newFakeProber(), "a")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	var count atomic.Int32
	unsub := d.Subscribe(func(string, State, State) {
		count.Add(1)
	})
	unsubNil := d.Subscribe(nil)
	unsubNil()

	clk.Advance(150 * time.Millisecond)
	d.Evaluate()
	if got := count.Load(); got != 1 {
		t.Fatalf("callback count = %d, want 1", got)
	}

	unsub()
	clk.Advance(150 * time.Millisecond)
	d.Evaluate()
	if got := count.Load(); got != 1 {
		t.Fatalf("callback count after unsubscribe = %d, want 1", got)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.ProbeOnce(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("ProbeOnce(canceled) error = %v, want context.Canceled", err)
	}
	if err := d.Run(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(canceled) error = %v, want context.Canceled", err)
	}
}

func TestRunLoopStopsOnCancel(t *testing.T) {
	prober := newFakeProber()
	probed := make(chan struct{})
	var once sync.Once
	wrapped := ProbeFunc(func(ctx context.Context, nodeID string) error {
		once.Do(func() { close(probed) })
		return prober.Probe(ctx, nodeID)
	})

	d, err := New(Config{
		Interval:       5 * time.Millisecond,
		ProbeTimeout:   50 * time.Millisecond,
		SuspectTimeout: 500 * time.Millisecond,
		DownTimeout:    time.Second,
	}, wrapped, "a", "b")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- d.Run(ctx)
	}()

	select {
	case <-probed:
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not probe peers")
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() exit error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not exit after cancel")
	}
	if prober.callCount("a")+prober.callCount("b") == 0 {
		t.Fatal("expected at least one probe call")
	}
}

func TestDetectorConcurrency(t *testing.T) {
	prober := newFakeProber()
	d, err := New(Config{
		Interval:       5 * time.Millisecond,
		ProbeTimeout:   10 * time.Millisecond,
		SuspectTimeout: 50 * time.Millisecond,
		DownTimeout:    150 * time.Millisecond,
	}, prober, "a", "b", "c")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			node := fmt.Sprintf("dyn-%d", id)
			for i := 0; i < 30; i++ {
				_ = d.ProbeOnce(ctx)
				d.RecordHeartbeat("a")
				_, _ = d.State("a")
				_ = d.Snapshot()
				_ = d.AddNode(node)
				_ = d.RemoveNode(node)
			}
		}(g)
	}
	unsub := d.Subscribe(func(string, State, State) {})
	defer unsub()

	wg.Wait()
}
