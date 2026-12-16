package ring

import (
	"slices"
	"testing"
)

func TestBuildEntriesInvariants(t *testing.T) {
	r, err := New(7, "b", "a", "c")
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if len(r.entries) != 3*7 {
		t.Fatalf("len(entries) = %d, want %d", len(r.entries), 3*7)
	}
	perNode := make(map[string]int)
	for i, e := range r.entries {
		perNode[e.node]++
		if i == 0 {
			continue
		}
		prev := r.entries[i-1]
		if prev.hash > e.hash ||
			(prev.hash == e.hash && prev.node > e.node) ||
			(prev.hash == e.hash && prev.node == e.node && prev.vnode >= e.vnode) {
			t.Fatalf("entries not sorted at index %d: %+v then %+v", i, prev, e)
		}
	}
	for _, node := range []string{"a", "b", "c"} {
		if perNode[node] != 7 {
			t.Fatalf("node %q has %d vnodes, want 7", node, perNode[node])
		}
	}
}

func TestLookupTieBreakAndWrap(t *testing.T) {
	// Sorted by hash, then node, then vnode. Two vnodes of "a" share a hash
	// so the walk must skip the duplicate physical node.
	entries := []entry{
		{hash: 10, node: "a", vnode: 0},
		{hash: 10, node: "a", vnode: 1},
		{hash: 10, node: "b", vnode: 0},
		{hash: 30, node: "c", vnode: 0},
	}

	tests := []struct {
		name string
		hash uint64
		n    int
		want []string
	}{
		{name: "exact hash tie-break skips duplicate node", hash: 10, n: 2, want: []string{"a", "b"}},
		{name: "exact hash all nodes", hash: 10, n: 3, want: []string{"a", "b", "c"}},
		{name: "between entries", hash: 15, n: 3, want: []string{"c", "a", "b"}},
		{name: "wraps past end", hash: 31, n: 2, want: []string{"a", "b"}},
		{name: "before first entry", hash: 1, n: 2, want: []string{"a", "b"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := lookup(entries, tc.hash, tc.n); !slices.Equal(got, tc.want) {
				t.Fatalf("lookup(hash=%d, n=%d) = %v, want %v", tc.hash, tc.n, got, tc.want)
			}
		})
	}

	if got := lookup(nil, 1, 2); len(got) != 0 {
		t.Fatalf("lookup(empty entries) = %v, want empty", got)
	}
}

func TestRemoveNodeCleansVnodes(t *testing.T) {
	r, err := New(4, "a", "b")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.RemoveNode("a"); err != nil {
		t.Fatalf("RemoveNode(a): %v", err)
	}
	if len(r.entries) != 4 {
		t.Fatalf("len(entries) after removal = %d, want 4", len(r.entries))
	}
	for _, e := range r.entries {
		if e.node != "b" {
			t.Fatalf("entry for removed node remains: %+v", e)
		}
	}
	if _, ok := r.nodes["a"]; ok {
		t.Fatal("removed node remains in nodes map")
	}

	if err := r.AddNode("a"); err != nil {
		t.Fatalf("AddNode(a) after removal: %v", err)
	}
	if len(r.entries) != 8 {
		t.Fatalf("len(entries) after re-add = %d, want 8", len(r.entries))
	}
}

func TestDefaultVnodes(t *testing.T) {
	for _, vnodes := range []int{0, -1} {
		r, err := New(vnodes, "a")
		if err != nil {
			t.Fatalf("New(%d): %v", vnodes, err)
		}
		if r.vnodes != DefaultVnodes {
			t.Fatalf("New(%d).vnodes = %d, want %d", vnodes, r.vnodes, DefaultVnodes)
		}
		if len(r.entries) != DefaultVnodes {
			t.Fatalf("New(%d) has %d entries, want %d", vnodes, len(r.entries), DefaultVnodes)
		}
	}

	var zr Ring
	if err := zr.AddNode("a"); err != nil {
		t.Fatalf("zero-value AddNode: %v", err)
	}
	if zr.vnodes != DefaultVnodes || len(zr.entries) != DefaultVnodes {
		t.Fatalf("zero-value ring has vnodes=%d entries=%d, want both %d", zr.vnodes, len(zr.entries), DefaultVnodes)
	}
}

// TestHashAndVnodeLabelPinned guards the on-ring position of virtual nodes.
// Changing the hash function or the "node#vnode" label format would make nodes
// running different versions disagree about where replicas live.
func TestHashAndVnodeLabelPinned(t *testing.T) {
	const wantA0 = uint64(0x70792ea4401a7770)
	if got := hashString("a#0"); got != wantA0 {
		t.Fatalf("hashString(%q) = %#x, want %#x", "a#0", got, wantA0)
	}

	r, err := New(2, "a")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if len(r.entries) != 2 {
		t.Fatalf("len(entries) = %d, want 2", len(r.entries))
	}
	want := map[uint64]bool{wantA0: true, hashString("a#1"): true}
	for _, e := range r.entries {
		if !want[e.hash] {
			t.Fatalf("unexpected vnode hash %#x for node %q vnode %d", e.hash, e.node, e.vnode)
		}
	}
}
