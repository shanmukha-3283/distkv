package store_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"distkv/internal/store"
	"distkv/internal/wal"
)

func TestVersionedInMemoryLWW(t *testing.T) {
	s := store.New()

	if _, ok := s.GetVersioned("k"); ok {
		t.Fatal("GetVersioned(missing) reported present")
	}

	v1 := store.Version{Timestamp: 10, NodeID: "a"}
	e1 := store.Entry{Value: "one", Version: v1}
	applied, err := s.PutVersioned("k", e1)
	if err != nil || !applied {
		t.Fatalf("PutVersioned(first) = (%v, %v), want (true, nil)", applied, err)
	}
	if got, ok := s.GetVersioned("k"); !ok || got != e1 {
		t.Fatalf("GetVersioned(k) = (%+v, %v), want (%+v, true)", got, ok, e1)
	}
	assertGet(t, s, "k", "one", true)

	// Older version is rejected.
	applied, err = s.PutVersioned("k", store.Entry{Value: "old", Version: store.Version{Timestamp: 9, NodeID: "z"}})
	if err != nil || applied {
		t.Fatalf("PutVersioned(older) = (%v, %v), want (false, nil)", applied, err)
	}
	if got, _ := s.GetVersioned("k"); got != e1 {
		t.Fatalf("GetVersioned(k) after stale put = %+v, want %+v", got, e1)
	}

	// Equal version is an idempotent no-op even with a different value.
	applied, err = s.PutVersioned("k", store.Entry{Value: "other", Version: v1})
	if err != nil || applied {
		t.Fatalf("PutVersioned(equal) = (%v, %v), want (false, nil)", applied, err)
	}
	if got, _ := s.GetVersioned("k"); got != e1 {
		t.Fatalf("GetVersioned(k) after equal put = %+v, want %+v", got, e1)
	}

	// Same timestamp: lexicographically higher node ID wins.
	v2 := store.Version{Timestamp: 10, NodeID: "b"}
	e2 := store.Entry{Value: "", Version: v2}
	applied, err = s.PutVersioned("k", e2)
	if err != nil || !applied {
		t.Fatalf("PutVersioned(higher node) = (%v, %v), want (true, nil)", applied, err)
	}
	if got, ok := s.GetVersioned("k"); !ok || got != e2 {
		t.Fatalf("GetVersioned(k) = (%+v, %v), want (%+v, true)", got, ok, e2)
	}
	assertGet(t, s, "k", "", true)

	// Same timestamp, lower node ID is rejected.
	applied, err = s.PutVersioned("k", store.Entry{Value: "lower", Version: store.Version{Timestamp: 10, NodeID: "a"}})
	if err != nil || applied {
		t.Fatalf("PutVersioned(lower node) = (%v, %v), want (false, nil)", applied, err)
	}
	if got, _ := s.GetVersioned("k"); got != e2 {
		t.Fatalf("GetVersioned(k) after lower-node put = %+v, want %+v", got, e2)
	}

	// Newer tombstone hides the value and is idempotent on repeated apply.
	v3 := store.Version{Timestamp: 11, NodeID: "a"}
	applied, err = s.DeleteVersioned("k", v3)
	if err != nil || !applied {
		t.Fatalf("DeleteVersioned(newer) = (%v, %v), want (true, nil)", applied, err)
	}
	wantTombstone := store.Entry{Version: v3, Tombstone: true}
	if got, ok := s.GetVersioned("k"); !ok || got != wantTombstone {
		t.Fatalf("GetVersioned(k) = (%+v, %v), want (%+v, true)", got, ok, wantTombstone)
	}
	assertGet(t, s, "k", "", false)
	if existed, err := s.Delete("k"); !errors.Is(err, store.ErrMixedOperations) || existed {
		t.Fatalf("raw Delete(tombstoned key) = (%v, %v), want (false, ErrMixedOperations)", existed, err)
	}
	applied, err = s.DeleteVersioned("k", v3)
	if err != nil || !applied {
		t.Fatalf("DeleteVersioned(identical duplicate) = (%v, %v), want (true, nil)", applied, err)
	}

	// Older values cannot resurrect a tombstoned key.
	applied, err = s.PutVersioned("k", store.Entry{Value: "resurrect", Version: store.Version{Timestamp: 10, NodeID: "z"}})
	if err != nil || applied {
		t.Fatalf("PutVersioned(stale after delete) = (%v, %v), want (false, nil)", applied, err)
	}
	if got, _ := s.GetVersioned("k"); got != wantTombstone {
		t.Fatalf("GetVersioned(k) after stale resurrect = %+v, want tombstone %+v", got, wantTombstone)
	}

	// A newer value resurrects the key.
	v4 := store.Version{Timestamp: 12, NodeID: "a"}
	e4 := store.Entry{Value: "back", Version: v4}
	applied, err = s.PutVersioned("k", e4)
	if err != nil || !applied {
		t.Fatalf("PutVersioned(newer after delete) = (%v, %v), want (true, nil)", applied, err)
	}
	if got, ok := s.GetVersioned("k"); !ok || got != e4 {
		t.Fatalf("GetVersioned(k) = (%+v, %v), want (%+v, true)", got, ok, e4)
	}
	assertGet(t, s, "k", "back", true)
}

func TestVersionedDurableReplayAndCompaction(t *testing.T) {
	dir := t.TempDir()
	v1 := store.Version{Timestamp: 100, NodeID: "node-a"}
	v2 := store.Version{Timestamp: 200, NodeID: "node-b"}
	v3 := store.Version{Timestamp: 300, NodeID: "node-a"}

	s := openStore(t, dir, store.Options{})
	mustPutVersioned(t, s, "live", store.Entry{Value: "one", Version: v1}, true)
	mustPutVersioned(t, s, "live", store.Entry{Value: "stale", Version: store.Version{Timestamp: 50, NodeID: "z"}}, false)
	mustPutVersioned(t, s, "live", store.Entry{Value: "two", Version: v2}, true)
	mustPutVersioned(t, s, "deleted", store.Entry{Value: "gone", Version: v1}, true)
	mustDeleteVersioned(t, s, "deleted", v3, true)
	mustPutVersioned(t, s, "deleted", store.Entry{Value: "back", Version: v2}, false)
	mustPutVersioned(t, s, "empty", store.Entry{Value: "", Version: v1}, true)
	mustClose(t, s)

	checkState := func(t *testing.T, s *store.Store) {
		t.Helper()
		wantLive := store.Entry{Value: "two", Version: v2}
		if got, ok := s.GetVersioned("live"); !ok || got != wantLive {
			t.Errorf("GetVersioned(live) = (%+v, %v), want (%+v, true)", got, ok, wantLive)
		}
		assertGet(t, s, "live", "two", true)

		wantDeleted := store.Entry{Version: v3, Tombstone: true}
		if got, ok := s.GetVersioned("deleted"); !ok || got != wantDeleted {
			t.Errorf("GetVersioned(deleted) = (%+v, %v), want (%+v, true)", got, ok, wantDeleted)
		}
		assertGet(t, s, "deleted", "", false)

		wantEmpty := store.Entry{Value: "", Version: v1}
		if got, ok := s.GetVersioned("empty"); !ok || got != wantEmpty {
			t.Errorf("GetVersioned(empty) = (%+v, %v), want (%+v, true)", got, ok, wantEmpty)
		}
		assertGet(t, s, "empty", "", true)
	}

	s = openStore(t, dir, store.Options{})
	checkState(t, s)
	mustCompact(t, s)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	checkState(t, s)
	mustPutVersioned(t, s, "live", store.Entry{Value: "four", Version: store.Version{Timestamp: 400, NodeID: "node-c"}}, true)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	wantLive := store.Entry{Value: "four", Version: store.Version{Timestamp: 400, NodeID: "node-c"}}
	if got, ok := s.GetVersioned("live"); !ok || got != wantLive {
		t.Fatalf("GetVersioned(live) = (%+v, %v), want (%+v, true)", got, ok, wantLive)
	}
	assertGet(t, s, "deleted", "", false)
}

func TestVersionedStaleWriteDoesNotAppendWAL(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	s := openStore(t, dir, store.Options{})

	mustPutVersioned(t, s, "key", store.Entry{Value: "one", Version: store.Version{Timestamp: 100, NodeID: "a"}}, true)
	before := statSize(t, walPath)

	mustPutVersioned(t, s, "key", store.Entry{Value: "old", Version: store.Version{Timestamp: 50, NodeID: "z"}}, false)
	mustPutVersioned(t, s, "key", store.Entry{Value: "equal", Version: store.Version{Timestamp: 100, NodeID: "a"}}, false)
	mustDeleteVersioned(t, s, "key", store.Version{Timestamp: 50, NodeID: "z"}, false)
	mustDeleteVersioned(t, s, "key", store.Version{Timestamp: 100, NodeID: "a"}, false)

	if after := statSize(t, walPath); after != before {
		t.Fatalf("WAL size after stale versioned writes = %d, want unchanged %d", after, before)
	}
	mustClose(t, s)

	// A newer versioned delete is durable and replays as a tombstone.
	s = openStore(t, dir, store.Options{})
	mustDeleteVersioned(t, s, "key", store.Version{Timestamp: 200, NodeID: "a"}, true)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	want := store.Entry{Version: store.Version{Timestamp: 200, NodeID: "a"}, Tombstone: true}
	if got, ok := s.GetVersioned("key"); !ok || got != want {
		t.Fatalf("GetVersioned(key) after reopen = (%+v, %v), want (%+v, true)", got, ok, want)
	}
}

func TestVersionedCompactionCrashWindowIgnoresStaleWAL(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	s := openStore(t, dir, store.Options{})
	v1 := store.Version{Timestamp: 100, NodeID: "a"}
	v2 := store.Version{Timestamp: 200, NodeID: "a"}
	mustPutVersioned(t, s, "alpha", store.Entry{Value: "one", Version: v1}, true)
	oldWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile(wal) error = %v", err)
	}

	mustPutVersioned(t, s, "alpha", store.Entry{Value: "two", Version: v2}, true)
	mustCompact(t, s)
	mustClose(t, s)

	// Simulate a crash after the snapshot rename but before WAL truncation:
	// replaying the old v1 record over the v2 snapshot must not regress state.
	if err := os.WriteFile(walPath, oldWAL, 0o644); err != nil {
		t.Fatalf("WriteFile(old WAL) error = %v", err)
	}

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	want := store.Entry{Value: "two", Version: v2}
	if got, ok := s.GetVersioned("alpha"); !ok || got != want {
		t.Fatalf("GetVersioned(alpha) = (%+v, %v), want (%+v, true)", got, ok, want)
	}
	assertGet(t, s, "alpha", "two", true)
}

func TestConcurrentVersionedWritesAndCompaction(t *testing.T) {
	const (
		writers    = 8
		iterations = 20
	)
	dir := t.TempDir()
	s := openStore(t, dir, store.Options{SyncPolicy: wal.SyncNever})

	start := make(chan struct{})
	errCh := make(chan error, 32)
	var wg sync.WaitGroup

	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				ts := int64(g*iterations + i + 1)
				version := store.Version{Timestamp: ts, NodeID: fmt.Sprintf("node-%d", g)}
				entry := store.Entry{Value: fmt.Sprintf("v-%d-%d", g, i), Version: version}
				if _, err := s.PutVersioned("shared", entry); err != nil {
					errCh <- err
					return
				}
				if _, err := s.PutVersioned(fmt.Sprintf("own-%d-%d", g, i), entry); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iterations*2; i++ {
				s.GetVersioned("shared")
				s.Get("shared")
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 4; i++ {
			if err := s.Compact(); err != nil {
				errCh <- err
				return
			}
		}
	}()

	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent operation error = %v", err)
	}
	mustClose(t, s)

	s = openStore(t, dir, store.Options{SyncPolicy: wal.SyncNever})
	defer mustClose(t, s)

	const maxTS = int64(writers * iterations)
	maxG := (maxTS - 1) / iterations
	maxI := (maxTS - 1) % iterations
	want := store.Entry{
		Value:   fmt.Sprintf("v-%d-%d", maxG, maxI),
		Version: store.Version{Timestamp: maxTS, NodeID: fmt.Sprintf("node-%d", maxG)},
	}
	got, ok := s.GetVersioned("shared")
	if !ok || got != want {
		t.Fatalf("GetVersioned(shared) = (%+v, %v), want (%+v, true)", got, ok, want)
	}
	assertGet(t, s, "shared", want.Value, true)

	for g := 0; g < writers; g++ {
		for i := 0; i < iterations; i++ {
			key := fmt.Sprintf("own-%d-%d", g, i)
			wantEntry := store.Entry{
				Value:   fmt.Sprintf("v-%d-%d", g, i),
				Version: store.Version{Timestamp: int64(g*iterations + i + 1), NodeID: fmt.Sprintf("node-%d", g)},
			}
			got, ok := s.GetVersioned(key)
			if !ok || got != wantEntry {
				t.Fatalf("GetVersioned(%q) = (%+v, %v), want (%+v, true)", key, got, ok, wantEntry)
			}
		}
	}
}

func TestEntryCompare(t *testing.T) {
	tests := []struct {
		name string
		a, b store.Entry
		want int
	}{
		{
			name: "higher timestamp wins",
			a:    store.Entry{Version: store.Version{Timestamp: 2, NodeID: "a"}},
			b:    store.Entry{Version: store.Version{Timestamp: 1, NodeID: "z"}},
			want: 1,
		},
		{
			name: "higher node ID breaks timestamp tie",
			a:    store.Entry{Version: store.Version{Timestamp: 1, NodeID: "b"}},
			b:    store.Entry{Version: store.Version{Timestamp: 1, NodeID: "a"}},
			want: 1,
		},
		{
			name: "tombstone wins equal version",
			a:    store.Entry{Version: store.Version{Timestamp: 1, NodeID: "a"}, Tombstone: true},
			b:    store.Entry{Value: "z", Version: store.Version{Timestamp: 1, NodeID: "a"}},
			want: 1,
		},
		{
			name: "value breaks remaining equal-version tie",
			a:    store.Entry{Value: "b", Version: store.Version{Timestamp: 1, NodeID: "a"}},
			b:    store.Entry{Value: "a", Version: store.Version{Timestamp: 1, NodeID: "a"}},
			want: 1,
		},
		{
			name: "identical entries compare equal",
			a:    store.Entry{Value: "v", Version: store.Version{Timestamp: 1, NodeID: "a"}},
			b:    store.Entry{Value: "v", Version: store.Version{Timestamp: 1, NodeID: "a"}},
			want: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.a.Compare(tc.b)
			if (got > 0) != (tc.want > 0) || (got < 0) != (tc.want < 0) || (got == 0) != (tc.want == 0) {
				t.Fatalf("Compare() = %d, want sign of %d", got, tc.want)
			}
			reverse := tc.b.Compare(tc.a)
			if (reverse > 0) != (got < 0) || (reverse < 0) != (got > 0) || (reverse == 0) != (got == 0) {
				t.Fatalf("Compare() not antisymmetric: got %d reverse %d", got, reverse)
			}
		})
	}
}

func TestVersionedExactDuplicateAcknowledgedWithoutWAL(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	s := openStore(t, dir, store.Options{})

	v1 := store.Version{Timestamp: 100, NodeID: "a"}
	entry := store.Entry{Value: "one", Version: v1}
	mustPutVersioned(t, s, "key", entry, true)
	before := statSize(t, walPath)

	applied, err := s.PutVersioned("key", entry)
	if err != nil || !applied {
		t.Fatalf("PutVersioned(identical duplicate) = (%v, %v), want (true, nil)", applied, err)
	}
	if after := statSize(t, walPath); after != before {
		t.Fatalf("WAL size after identical duplicate = %d, want unchanged %d", after, before)
	}

	applied, err = s.PutVersioned("key", store.Entry{Value: "conflict", Version: v1})
	if err != nil || applied {
		t.Fatalf("PutVersioned(conflicting equal version) = (%v, %v), want (false, nil)", applied, err)
	}
	applied, err = s.PutVersioned("key", store.Entry{Version: v1, Tombstone: true})
	if err != nil || applied {
		t.Fatalf("PutVersioned(tombstone at equal version) = (%v, %v), want (false, nil)", applied, err)
	}
	if after := statSize(t, walPath); after != before {
		t.Fatalf("WAL size after conflicting equal versions = %d, want unchanged %d", after, before)
	}

	v2 := store.Version{Timestamp: 200, NodeID: "a"}
	mustDeleteVersioned(t, s, "key", v2, true)
	before = statSize(t, walPath)
	mustDeleteVersioned(t, s, "key", v2, true)
	if after := statSize(t, walPath); after != before {
		t.Fatalf("WAL size after duplicate tombstone = %d, want unchanged %d", after, before)
	}
	mustDeleteVersioned(t, s, "key", v1, false)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	want := store.Entry{Version: v2, Tombstone: true}
	if got, ok := s.GetVersioned("key"); !ok || got != want {
		t.Fatalf("GetVersioned(key) after reopen = (%+v, %v), want (%+v, true)", got, ok, want)
	}
}

func TestTombstoneValueNormalizedAcrossWALAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	version := store.Version{Timestamp: 100, NodeID: "a"}
	want := store.Entry{Version: version, Tombstone: true}

	s := openStore(t, dir, store.Options{})
	applied, err := s.PutVersioned("key", store.Entry{Value: "ignored", Version: version, Tombstone: true})
	if err != nil || !applied {
		t.Fatalf("PutVersioned(tombstone with value) = (%v, %v), want (true, nil)", applied, err)
	}
	if got, ok := s.GetVersioned("key"); !ok || got != want {
		t.Fatalf("GetVersioned(key) = (%+v, %v), want normalized (%+v, true)", got, ok, want)
	}
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	if got, ok := s.GetVersioned("key"); !ok || got != want {
		t.Fatalf("GetVersioned(key) after WAL replay = (%+v, %v), want normalized (%+v, true)", got, ok, want)
	}
	mustCompact(t, s)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	if got, ok := s.GetVersioned("key"); !ok || got != want {
		t.Fatalf("GetVersioned(key) after snapshot reload = (%+v, %v), want normalized (%+v, true)", got, ok, want)
	}
}

func TestMixedRawAndVersionedWritesRejected(t *testing.T) {
	t.Run("versioned then raw", func(t *testing.T) {
		s := store.New()
		v := store.Version{Timestamp: 100, NodeID: "a"}
		mustPutVersioned(t, s, "key", store.Entry{Value: "one", Version: v}, true)

		if err := s.Put("key", "raw"); !errors.Is(err, store.ErrMixedOperations) {
			t.Fatalf("Put() after versioned write error = %v, want ErrMixedOperations", err)
		}
		if existed, err := s.Delete("key"); existed || !errors.Is(err, store.ErrMixedOperations) {
			t.Fatalf("Delete() after versioned write = (%v, %v), want (false, ErrMixedOperations)", existed, err)
		}
		want := store.Entry{Value: "one", Version: v}
		if got, ok := s.GetVersioned("key"); !ok || got != want {
			t.Fatalf("GetVersioned(key) = (%+v, %v), want unchanged (%+v, true)", got, ok, want)
		}
	})

	t.Run("raw then versioned", func(t *testing.T) {
		s := store.New()
		mustPut(t, s, "key", "raw")
		v := store.Version{Timestamp: 100, NodeID: "a"}
		if applied, err := s.PutVersioned("key", store.Entry{Value: "versioned", Version: v}); applied || !errors.Is(err, store.ErrMixedOperations) {
			t.Fatalf("PutVersioned() after raw write = (%v, %v), want (false, ErrMixedOperations)", applied, err)
		}
		if applied, err := s.DeleteVersioned("key", v); applied || !errors.Is(err, store.ErrMixedOperations) {
			t.Fatalf("DeleteVersioned() after raw write = (%v, %v), want (false, ErrMixedOperations)", applied, err)
		}
		assertGet(t, s, "key", "raw", true)
	})

	t.Run("reopened versioned store rejects raw", func(t *testing.T) {
		dir := t.TempDir()
		s := openStore(t, dir, store.Options{})
		v := store.Version{Timestamp: 100, NodeID: "a"}
		mustPutVersioned(t, s, "key", store.Entry{Value: "one", Version: v}, true)
		mustClose(t, s)

		s = openStore(t, dir, store.Options{})
		if err := s.Put("key", "raw"); !errors.Is(err, store.ErrMixedOperations) {
			t.Fatalf("Put() after reopening versioned store error = %v, want ErrMixedOperations", err)
		}
		if existed, err := s.Delete("key"); existed || !errors.Is(err, store.ErrMixedOperations) {
			t.Fatalf("Delete() after reopening versioned store = (%v, %v), want (false, ErrMixedOperations)", existed, err)
		}
		mustPutVersioned(t, s, "key", store.Entry{Value: "two", Version: store.Version{Timestamp: 200, NodeID: "a"}}, true)
		mustClose(t, s)
	})
}

func TestVersionedZeroVersionRejected(t *testing.T) {
	s := store.New()
	if applied, err := s.PutVersioned("key", store.Entry{Value: "v"}); applied || !errors.Is(err, store.ErrInvalidVersion) {
		t.Fatalf("PutVersioned(zero version) = (%v, %v), want (false, ErrInvalidVersion)", applied, err)
	}
	if applied, err := s.DeleteVersioned("key", store.Version{}); applied || !errors.Is(err, store.ErrInvalidVersion) {
		t.Fatalf("DeleteVersioned(zero version) = (%v, %v), want (false, ErrInvalidVersion)", applied, err)
	}
	if _, ok := s.GetVersioned("key"); ok {
		t.Fatal("zero-version write left an entry in the store")
	}
	// A rejected zero-version write must not lock the store into versioned mode.
	mustPut(t, s, "key", "raw")
	assertGet(t, s, "key", "raw", true)
}

func TestVersionedClosedStoreErrors(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, store.Options{})
	v := store.Version{Timestamp: 100, NodeID: "a"}
	want := store.Entry{Value: "one", Version: v}
	mustPutVersioned(t, s, "key", want, true)
	mustClose(t, s)

	if applied, err := s.PutVersioned("other", want); applied || !errors.Is(err, store.ErrClosed) {
		t.Fatalf("PutVersioned() after Close = (%v, %v), want (false, ErrClosed)", applied, err)
	}
	if applied, err := s.DeleteVersioned("key", store.Version{Timestamp: 200, NodeID: "a"}); applied || !errors.Is(err, store.ErrClosed) {
		t.Fatalf("DeleteVersioned() after Close = (%v, %v), want (false, ErrClosed)", applied, err)
	}
	if got, ok := s.GetVersioned("key"); !ok || got != want {
		t.Fatalf("GetVersioned(key) after Close = (%+v, %v), want (%+v, true)", got, ok, want)
	}
}

func TestVersionedReplayIgnoresTornWALTail(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	v1 := store.Version{Timestamp: 100, NodeID: "a"}
	v2 := store.Version{Timestamp: 200, NodeID: "a"}

	s := openStore(t, dir, store.Options{})
	mustPutVersioned(t, s, "live", store.Entry{Value: "one", Version: v1}, true)
	mustDeleteVersioned(t, s, "deleted", v1, true)
	mustPutVersioned(t, s, "deleted", store.Entry{Value: "gone", Version: v1}, false)
	mustClose(t, s)
	validSize := statSize(t, walPath)

	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile(%q) error = %v", walPath, err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 9, 1, 2, 3}); err != nil {
		t.Fatalf("Write(garbage) error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(wal) error = %v", err)
	}

	s = openStore(t, dir, store.Options{})
	if got := s.ReplayResult(); got.WALCorruptAt != validSize || got.WALRecords != 2 {
		t.Fatalf("ReplayResult() = %+v, want 2 records and corruption at %d", got, validSize)
	}
	if got, ok := s.GetVersioned("live"); !ok || got != (store.Entry{Value: "one", Version: v1}) {
		t.Fatalf("GetVersioned(live) = (%+v, %v), want one at v1", got, ok)
	}
	wantTombstone := store.Entry{Version: v1, Tombstone: true}
	if got, ok := s.GetVersioned("deleted"); !ok || got != wantTombstone {
		t.Fatalf("GetVersioned(deleted) = (%+v, %v), want %+v", got, ok, wantTombstone)
	}
	mustPutVersioned(t, s, "live", store.Entry{Value: "two", Version: v2}, true)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	if got, ok := s.GetVersioned("live"); !ok || got != (store.Entry{Value: "two", Version: v2}) {
		t.Fatalf("GetVersioned(live) after torn-tail recovery = (%+v, %v), want two at v2", got, ok)
	}
	if got, ok := s.GetVersioned("deleted"); !ok || got != wantTombstone {
		t.Fatalf("GetVersioned(deleted) after torn-tail recovery = (%+v, %v), want %+v", got, ok, wantTombstone)
	}
}

func TestSnapshotEntriesIncludesTombstonesAndCopiesMap(t *testing.T) {
	s := store.New()
	v1 := store.Version{Timestamp: 10, NodeID: "n1"}
	v2 := store.Version{Timestamp: 20, NodeID: "n1"}
	mustPutVersioned(t, s, "k1", store.Entry{Value: "v1", Version: v1}, true)
	mustDeleteVersioned(t, s, "k2", v2, true)

	snap := s.SnapshotEntries()
	if len(snap) != 2 || snap["k1"].Value != "v1" || !snap["k2"].Tombstone {
		t.Fatalf("SnapshotEntries() = %+v, want k1 and tombstone k2", snap)
	}
	snap["k1"] = store.Entry{Value: "mutated"}
	if got, _ := s.GetVersioned("k1"); got.Value != "v1" {
		t.Fatal("mutating SnapshotEntries() map affected store")
	}
}

func mustPutVersioned(t *testing.T, s *store.Store, key string, entry store.Entry, wantApplied bool) {
	t.Helper()
	applied, err := s.PutVersioned(key, entry)
	if err != nil {
		t.Fatalf("PutVersioned(%q, %+v) error = %v", key, entry, err)
	}
	if applied != wantApplied {
		t.Fatalf("PutVersioned(%q, %+v) applied = %v, want %v", key, entry, applied, wantApplied)
	}
}

func mustDeleteVersioned(t *testing.T, s *store.Store, key string, version store.Version, wantApplied bool) {
	t.Helper()
	applied, err := s.DeleteVersioned(key, version)
	if err != nil {
		t.Fatalf("DeleteVersioned(%q, %+v) error = %v", key, version, err)
	}
	if applied != wantApplied {
		t.Fatalf("DeleteVersioned(%q, %+v) applied = %v, want %v", key, version, applied, wantApplied)
	}
}
