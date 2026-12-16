package merkle

import (
	"errors"
	"fmt"
	"testing"

	"distkv/internal/store"
)

func TestBuildTreeAndDiff(t *testing.T) {
	base := map[string]store.Entry{
		"k1": {Value: "v1", Version: store.Version{Timestamp: 10, NodeID: "n1"}},
		"k2": {Value: "v2", Version: store.Version{Timestamp: 20, NodeID: "n1"}},
		"k3": {Version: store.Version{Timestamp: 30, NodeID: "n1"}, Tombstone: true},
	}

	t1, err := BuildTree(16, base)
	if err != nil {
		t.Fatalf("BuildTree(t1) error = %v", err)
	}
	t2, err := BuildTree(16, base)
	if err != nil {
		t.Fatalf("BuildTree(t2) error = %v", err)
	}

	diff, err := t1.Diff(t2)
	if err != nil {
		t.Fatalf("Diff(identical) error = %v", err)
	}
	if len(diff) != 0 {
		t.Fatalf("Diff(identical) = %v, want empty", diff)
	}

	// Mutate a single key and verify Diff isolates its exact bucket.
	modified := map[string]store.Entry{
		"k1": base["k1"],
		"k2": {Value: "v2-updated", Version: store.Version{Timestamp: 21, NodeID: "n2"}},
		"k3": base["k3"],
	}
	t3, err := BuildTree(16, modified)
	if err != nil {
		t.Fatalf("BuildTree(t3) error = %v", err)
	}
	if t1.Root() == t3.Root() {
		t.Fatal("expected different roots after mutation")
	}

	diff, err = t1.Diff(t3)
	if err != nil {
		t.Fatalf("Diff(modified) error = %v", err)
	}
	wantBucket := BucketIndex("k2", 16)
	if len(diff) != 1 || diff[0] != wantBucket {
		t.Fatalf("Diff(modified) = %v, want [%d]", diff, wantBucket)
	}

	// Round-trip through TreeFromNodes.
	rebuilt, err := TreeFromNodes(t3.Buckets(), t3.Nodes())
	if err != nil {
		t.Fatalf("TreeFromNodes() error = %v", err)
	}
	if diff2, err := rebuilt.Diff(t3); err != nil || len(diff2) != 0 {
		t.Fatalf("rebuilt.Diff(t3) = (%v, %v), want empty", diff2, err)
	}
}

func TestBucketEntriesAndValidation(t *testing.T) {
	if _, err := BuildTree(0, nil); !errors.Is(err, ErrInvalidBuckets) {
		t.Fatalf("BuildTree(0) = %v, want ErrInvalidBuckets", err)
	}
	if _, err := BuildTree(12, nil); !errors.Is(err, ErrInvalidBuckets) {
		t.Fatalf("BuildTree(12) = %v, want ErrInvalidBuckets", err)
	}
	if _, err := TreeFromNodes(8, make([][32]byte, 4)); !errors.Is(err, ErrMismatchedTrees) {
		t.Fatalf("TreeFromNodes(wrong len) = %v, want ErrMismatchedTrees", err)
	}

	t8, _ := BuildTree(8, nil)
	t16, _ := BuildTree(16, nil)
	if _, err := t8.Diff(t16); !errors.Is(err, ErrMismatchedTrees) {
		t.Fatalf("Diff(8, 16) = %v, want ErrMismatchedTrees", err)
	}
	if _, err := t8.Diff(nil); !errors.Is(err, ErrMismatchedTrees) {
		t.Fatalf("Diff(nil) = %v, want ErrMismatchedTrees", err)
	}

	entries := make(map[string]store.Entry, 40)
	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("key-%d", i)
		entries[k] = store.Entry{Value: "v", Version: store.Version{Timestamp: int64(i + 1), NodeID: "n1"}}
	}
	target := BucketIndex("key-7", 8)
	filtered := BucketEntries(entries, 8, target)
	if _, ok := filtered["key-7"]; !ok {
		t.Fatal("BucketEntries missing key-7")
	}
	for k := range filtered {
		if BucketIndex(k, 8) != target {
			t.Fatalf("BucketEntries included key %q from wrong bucket", k)
		}
	}
}
