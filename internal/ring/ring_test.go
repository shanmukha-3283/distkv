package ring_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"

	"distkv/internal/ring"
)

func newRing(t *testing.T, vnodes int, nodes ...string) *ring.Ring {
	t.Helper()
	r, err := ring.New(vnodes, nodes...)
	if err != nil {
		t.Fatalf("ring.New(%d, %v): %v", vnodes, nodes, err)
	}
	return r
}

func lookup(t *testing.T, r *ring.Ring, key string, n int) []string {
	t.Helper()
	got, err := r.Lookup(key, n)
	if err != nil {
		t.Fatalf("Lookup(%q, %d): %v", key, n, err)
	}
	if len(got) != n {
		t.Fatalf("Lookup(%q, %d) returned %d nodes: %v", key, n, len(got), got)
	}
	return got
}

func TestLookupReturnsDistinctNodes(t *testing.T) {
	nodes := []string{"node-a", "node-b", "node-c", "node-d"}
	r := newRing(t, ring.DefaultVnodes, nodes...)

	member := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		member[node] = true
	}

	for _, n := range []int{1, 2, 3, 4} {
		for i := 0; i < 200; i++ {
			key := fmt.Sprintf("key-%03d", i)
			got := lookup(t, r, key, n)
			if len(got) != n {
				t.Fatalf("Lookup(%q, %d) returned %d nodes: %v", key, n, len(got), got)
			}
			seen := make(map[string]bool, n)
			for _, node := range got {
				if !member[node] {
					t.Fatalf("Lookup(%q, %d) returned unknown node %q", key, n, node)
				}
				if seen[node] {
					t.Fatalf("Lookup(%q, %d) returned duplicate node %q: %v", key, n, node, got)
				}
				seen[node] = true
			}
		}
	}

	// The empty key is a valid key like any other.
	if got := lookup(t, r, "", 2); len(got) != 2 {
		t.Fatalf("Lookup(empty key, 2) = %v, want 2 nodes", got)
	}
}

func TestLookupIsDeterministicAndOrderIndependent(t *testing.T) {
	orders := [][]string{
		{"a", "b", "c", "d"},
		{"d", "b", "a", "c"},
		{"c", "a", "d", "b"},
	}
	rings := make([]*ring.Ring, len(orders))
	for i, order := range orders {
		rings[i] = newRing(t, 50, order...)
	}

	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("key-%d", i)
		want := lookup(t, rings[0], key, 4)
		for j := 1; j < len(rings); j++ {
			if got := lookup(t, rings[j], key, 4); !slices.Equal(got, want) {
				t.Fatalf("key %q: ring built in order %v returned %v, want %v", key, orders[j], got, want)
			}
		}
		if got := lookup(t, rings[0], key, 4); !slices.Equal(got, want) {
			t.Fatalf("key %q: repeated lookup returned %v, want %v", key, got, want)
		}
	}
}

func TestLookupReturnsIndependentSlice(t *testing.T) {
	r := newRing(t, 20, "a", "b", "c")
	got := lookup(t, r, "key", 2)
	got[0] = "mutated"

	again := lookup(t, r, "key", 2)
	if again[0] == "mutated" {
		t.Fatal("mutating the returned slice changed the ring")
	}
}

// TestDistributionBalance checks that vnodes spread keys evenly across nodes.
// The 0.25 relative standard deviation limit is deliberately loose: it only
// catches gross imbalance (for example, ignoring vnodes), not small sampling
// noise.
func TestDistributionBalance(t *testing.T) {
	const (
		nodeCount         = 5
		keyCount          = 10000
		maxRelativeStddev = 0.25
	)
	nodes := []string{"n0", "n1", "n2", "n3", "n4"}
	r := newRing(t, ring.DefaultVnodes, nodes...)

	counts := make(map[string]int, nodeCount)
	for i := 0; i < keyCount; i++ {
		primary := lookup(t, r, fmt.Sprintf("key-%05d", i), 1)[0]
		counts[primary]++
	}

	mean := float64(keyCount) / nodeCount
	var sumSquared float64
	for _, node := range nodes {
		if counts[node] == 0 {
			t.Fatalf("node %q owns no keys: %v", node, counts)
		}
		diff := float64(counts[node]) - mean
		sumSquared += diff * diff
	}
	stddev := math.Sqrt(sumSquared / nodeCount)
	relative := stddev / mean
	if relative > maxRelativeStddev {
		t.Fatalf("relative stddev %.3f exceeds %.2f; counts=%v", relative, maxRelativeStddev, counts)
	}
	t.Logf("primary counts=%v relative stddev=%.3f", counts, relative)
}

// TestJoinMovesOnlyToNewNode checks the consistent hashing property that a
// joining node only takes keys from existing nodes; no key moves between two
// old nodes.
func TestJoinMovesOnlyToNewNode(t *testing.T) {
	const keyCount = 5000
	before := newRing(t, ring.DefaultVnodes, "a", "b", "c")
	after := newRing(t, ring.DefaultVnodes, "a", "b", "c", "d")

	moved := 0
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("key-%05d", i)
		oldPrimary := lookup(t, before, key, 1)[0]
		newPrimary := lookup(t, after, key, 1)[0]
		if oldPrimary == newPrimary {
			continue
		}
		moved++
		if newPrimary != "d" {
			t.Fatalf("key %q moved from %q to %q, but only the new node should gain keys", key, oldPrimary, newPrimary)
		}
	}

	// With 100 vnodes the new node should take roughly 1/4 of the keys. The
	// wide bounds keep the test deterministic but still catch a broken join.
	fraction := float64(moved) / keyCount
	if fraction < 0.15 || fraction > 0.35 {
		t.Fatalf("join moved %.3f of keys, want roughly 0.25", fraction)
	}
	t.Logf("join moved %d/%d keys (%.3f)", moved, keyCount, fraction)
}

// TestLeaveKeepsUnaffectedKeys checks that removing a node only remaps keys
// that were owned by that node, and that re-adding it restores the mapping.
func TestLeaveKeepsUnaffectedKeys(t *testing.T) {
	const keyCount = 5000
	before := newRing(t, ring.DefaultVnodes, "a", "b", "c", "d")
	after := newRing(t, ring.DefaultVnodes, "a", "b", "c")

	moved := 0
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("key-%05d", i)
		oldPrimary := lookup(t, before, key, 1)[0]
		newPrimary := lookup(t, after, key, 1)[0]
		if newPrimary == "d" {
			t.Fatalf("Lookup(%q, 1) returned removed node %q", key, newPrimary)
		}
		if oldPrimary != "d" {
			if newPrimary != oldPrimary {
				t.Fatalf("key %q moved from %q to %q although its owner was not removed", key, oldPrimary, newPrimary)
			}
			continue
		}
		moved++
	}
	if moved == 0 {
		t.Fatal("removing a node moved no keys")
	}
	t.Logf("leave moved %d/%d keys", moved, keyCount)

	if err := after.AddNode("d"); err != nil {
		t.Fatalf("AddNode(d) after removal: %v", err)
	}
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("key-%05d", i)
		if got := lookup(t, after, key, 1)[0]; got != lookup(t, before, key, 1)[0] {
			t.Fatalf("key %q: re-adding d produced %q, want original %q", key, got, lookup(t, before, key, 1)[0])
		}
	}
}

func TestLookupErrors(t *testing.T) {
	empty := newRing(t, 10)
	if _, err := empty.Lookup("key", 1); !errors.Is(err, ring.ErrEmptyRing) {
		t.Fatalf("Lookup on empty ring error = %v, want ErrEmptyRing", err)
	}

	r := newRing(t, 10, "a", "b")
	for _, n := range []int{0, -1} {
		if _, err := r.Lookup("key", n); !errors.Is(err, ring.ErrInvalidCount) {
			t.Fatalf("Lookup(key, %d) error = %v, want ErrInvalidCount", n, err)
		}
	}
	if _, err := r.Lookup("key", 3); !errors.Is(err, ring.ErrNotEnoughNodes) {
		t.Fatalf("Lookup(key, 3) error = %v, want ErrNotEnoughNodes", err)
	}
	if got := lookup(t, r, "key", 2); len(got) != 2 {
		t.Fatalf("Lookup(key, 2) = %v, want both nodes", got)
	}
}

func TestMembershipErrors(t *testing.T) {
	if _, err := ring.New(10, "a", ""); !errors.Is(err, ring.ErrInvalidNode) {
		t.Fatalf("New with empty node error = %v, want ErrInvalidNode", err)
	}
	if _, err := ring.New(10, "a", "a"); !errors.Is(err, ring.ErrDuplicateNode) {
		t.Fatalf("New with duplicate node error = %v, want ErrDuplicateNode", err)
	}

	r := newRing(t, 10, "a")
	if err := r.AddNode(""); !errors.Is(err, ring.ErrInvalidNode) {
		t.Fatalf("AddNode(empty) error = %v, want ErrInvalidNode", err)
	}
	if err := r.AddNode("a"); !errors.Is(err, ring.ErrDuplicateNode) {
		t.Fatalf("AddNode(existing) error = %v, want ErrDuplicateNode", err)
	}
	if err := r.RemoveNode(""); !errors.Is(err, ring.ErrInvalidNode) {
		t.Fatalf("RemoveNode(empty) error = %v, want ErrInvalidNode", err)
	}
	if err := r.RemoveNode("missing"); !errors.Is(err, ring.ErrUnknownNode) {
		t.Fatalf("RemoveNode(missing) error = %v, want ErrUnknownNode", err)
	}

	// Failed mutations must leave the ring unchanged.
	want := lookup(t, r, "key", 1)
	_ = r.AddNode("")
	_ = r.AddNode("a")
	_ = r.RemoveNode("")
	_ = r.RemoveNode("missing")
	if got := lookup(t, r, "key", 1); !slices.Equal(got, want) {
		t.Fatalf("failed mutations changed lookup: got %v, want %v", got, want)
	}
	if got := r.Nodes(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("failed mutations changed nodes: got %v, want [a]", got)
	}
}

func TestRemoveLastNode(t *testing.T) {
	r := newRing(t, 10, "a")
	if err := r.RemoveNode("a"); err != nil {
		t.Fatalf("RemoveNode(a): %v", err)
	}
	if got := r.Nodes(); len(got) != 0 {
		t.Fatalf("Nodes() after removing last node = %v, want empty", got)
	}
	if _, err := r.Lookup("key", 1); !errors.Is(err, ring.ErrEmptyRing) {
		t.Fatalf("Lookup after removing last node error = %v, want ErrEmptyRing", err)
	}

	if err := r.AddNode("b"); err != nil {
		t.Fatalf("AddNode(b) on empty ring: %v", err)
	}
	if got := lookup(t, r, "key", 1); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("Lookup after adding b = %v, want [b]", got)
	}
}

func TestNodes(t *testing.T) {
	r := newRing(t, 10, "c", "a", "b")
	want := []string{"a", "b", "c"}
	got := r.Nodes()
	if !slices.Equal(got, want) {
		t.Fatalf("Nodes() = %v, want %v", got, want)
	}

	got[0] = "mutated"
	if again := r.Nodes(); !slices.Equal(again, want) {
		t.Fatalf("mutating the returned slice changed the ring: got %v, want %v", again, want)
	}

	if got := newRing(t, 10).Nodes(); len(got) != 0 {
		t.Fatalf("Nodes() on empty ring = %v, want empty", got)
	}
}

func TestZeroValueRing(t *testing.T) {
	var r ring.Ring
	if _, err := r.Lookup("key", 1); !errors.Is(err, ring.ErrEmptyRing) {
		t.Fatalf("zero-value Lookup error = %v, want ErrEmptyRing", err)
	}
	if err := r.AddNode("a"); err != nil {
		t.Fatalf("zero-value AddNode: %v", err)
	}
	if got := lookup(t, &r, "key", 1); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("zero-value Lookup = %v, want [a]", got)
	}
}

func TestConcurrentLookupAndMembership(t *testing.T) {
	r := newRing(t, 20, "a", "b", "c")
	allowed := map[string]bool{"a": true, "b": true, "c": true, "d": true, "e": true}
	start := make(chan struct{})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < 300; i++ {
				key := fmt.Sprintf("g%d-key%d", g, i)
				got, err := r.Lookup(key, 3)
				if err != nil {
					t.Errorf("Lookup(%q, 3): %v", key, err)
					return
				}
				if len(got) != 3 {
					t.Errorf("Lookup(%q, 3) returned %d nodes: %v", key, len(got), got)
					return
				}
				seen := make(map[string]bool, len(got))
				for _, node := range got {
					if !allowed[node] {
						t.Errorf("Lookup(%q, 3) returned unknown node %q: %v", key, node, got)
						return
					}
					if seen[node] {
						t.Errorf("Lookup(%q, 3) returned duplicate node %q: %v", key, node, got)
						return
					}
					seen[node] = true
				}
			}
		}(g)
	}

	churn := func(id string) {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			if err := r.AddNode(id); err != nil {
				t.Errorf("AddNode(%q): %v", id, err)
				return
			}
			if err := r.RemoveNode(id); err != nil {
				t.Errorf("RemoveNode(%q): %v", id, err)
				return
			}
		}
	}
	wg.Add(2)
	go churn("d")
	go churn("e")

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 300; i++ {
			nodes := r.Nodes()
			if !slices.IsSorted(nodes) {
				t.Errorf("Nodes() is not sorted: %v", nodes)
				return
			}
			for _, base := range []string{"a", "b", "c"} {
				if !slices.Contains(nodes, base) {
					t.Errorf("Nodes() missing permanent node %q: %v", base, nodes)
					return
				}
			}
		}
	}()

	close(start)
	wg.Wait()
}
