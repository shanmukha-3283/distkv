package store_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"distkv/internal/store"
	"distkv/internal/wal"
)

func TestOpenFreshStore(t *testing.T) {
	dir := t.TempDir()

	s := openStore(t, dir, store.Options{})
	assertGet(t, s, "missing", "", false)
	mustClose(t, s)

	if _, err := os.Stat(filepath.Join(dir, "wal.log")); err != nil {
		t.Fatalf("wal.log after Open() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "snapshot")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("snapshot before Compact() error = %v, want os.ErrNotExist", err)
	}

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	assertGet(t, s, "missing", "", false)
}

func TestDurableReplayPreservesState(t *testing.T) {
	dir := t.TempDir()
	opaqueKey := "\xff\x00key"
	opaqueValue := "\xff value\n"

	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	mustPut(t, s, "beta", "two")
	mustPut(t, s, "alpha", "three")
	mustDelete(t, s, "beta", true)
	mustDelete(t, s, "missing", false)
	mustPut(t, s, "blank", "")
	mustPut(t, s, opaqueKey, opaqueValue)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)

	assertGet(t, s, "alpha", "three", true)
	assertGet(t, s, "beta", "", false)
	assertGet(t, s, "blank", "", true)
	assertGet(t, s, opaqueKey, opaqueValue, true)
}

func TestRecoveryIgnoresTornWALTail(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	mustPut(t, s, "beta", "two")
	mustClose(t, s)
	validSize := statSize(t, walPath)

	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile(%q) error = %v", walPath, err)
	}
	// A partial header followed by bytes from an interrupted write.
	if _, err := f.Write([]byte{0, 0, 0, 9, 1, 2, 3}); err != nil {
		t.Fatalf("Write(garbage) error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(wal) error = %v", err)
	}
	if got := statSize(t, walPath); got <= validSize {
		t.Fatalf("wal size before recovery = %d, want > %d", got, validSize)
	}

	s = openStore(t, dir, store.Options{})
	assertGet(t, s, "alpha", "one", true)
	assertGet(t, s, "beta", "two", true)
	if got := statSize(t, walPath); got != validSize {
		t.Errorf("wal size after recovery = %d, want %d", got, validSize)
	}

	mustPut(t, s, "gamma", "three")
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	assertGet(t, s, "alpha", "one", true)
	assertGet(t, s, "beta", "two", true)
	assertGet(t, s, "gamma", "three", true)
}

func TestCompactTruncatesWALAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	snapshotPath := filepath.Join(dir, "snapshot")

	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	mustPut(t, s, "beta", "two")
	mustDelete(t, s, "beta", true)
	mustPut(t, s, "gamma", "three")
	if got := statSize(t, walPath); got == 0 {
		t.Fatal("wal size before Compact() = 0, want > 0")
	}

	mustCompact(t, s)
	if got := statSize(t, walPath); got != 0 {
		t.Errorf("wal size after Compact() = %d, want 0", got)
	}
	if got := statSize(t, snapshotPath); got == 0 {
		t.Error("snapshot size after Compact() = 0, want > 0")
	}

	mustPut(t, s, "delta", "four")
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	assertGet(t, s, "alpha", "one", true)
	assertGet(t, s, "beta", "", false)
	assertGet(t, s, "gamma", "three", true)
	assertGet(t, s, "delta", "four", true)
}

func TestCompactCrashWindowReplaysOldWALOverSnapshot(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	mustPut(t, s, "beta", "two")
	mustDelete(t, s, "alpha", true)
	mustPut(t, s, "gamma", "three")

	oldWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile(wal) error = %v", err)
	}
	mustCompact(t, s)
	mustClose(t, s)

	// Simulate a crash after the snapshot rename but before WAL truncation.
	if err := os.WriteFile(walPath, oldWAL, 0o644); err != nil {
		t.Fatalf("WriteFile(old WAL) error = %v", err)
	}

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	assertGet(t, s, "alpha", "", false)
	assertGet(t, s, "beta", "two", true)
	assertGet(t, s, "gamma", "three", true)
}

func TestCorruptSnapshotFailsOpen(t *testing.T) {
	tests := []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{
			name: "flipped payload byte",
			mutate: func(raw []byte) []byte {
				raw[len(raw)-1] ^= 0xff
				return raw
			},
		},
		{
			name: "truncated",
			mutate: func(raw []byte) []byte {
				return raw[:len(raw)-1]
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			snapshotPath := filepath.Join(dir, "snapshot")

			s := openStore(t, dir, store.Options{})
			mustPut(t, s, "alpha", "one")
			mustCompact(t, s)
			mustClose(t, s)

			raw, err := os.ReadFile(snapshotPath)
			if err != nil {
				t.Fatalf("ReadFile(snapshot) error = %v", err)
			}
			if err := os.WriteFile(snapshotPath, tc.mutate(raw), 0o644); err != nil {
				t.Fatalf("WriteFile(snapshot) error = %v", err)
			}

			if _, err := store.Open(dir, store.Options{}); err == nil {
				t.Fatal("Open() with corrupt snapshot error = nil, want non-nil")
			}
		})
	}
}

func TestStaleSnapshotTempIgnored(t *testing.T) {
	dir := t.TempDir()
	tmpPath := filepath.Join(dir, "snapshot.tmp")
	if err := os.WriteFile(tmpPath, []byte("incomplete snapshot"), 0o644); err != nil {
		t.Fatalf("WriteFile(snapshot.tmp) error = %v", err)
	}

	s := openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	assertGet(t, s, "alpha", "", false)
	if _, err := os.Stat(tmpPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale snapshot.tmp still exists after Open(), err = %v", err)
	}
}

func TestCorruptWALOperationFailsOpenWithoutTruncating(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	payload := []byte("{not json")
	record := make([]byte, wal.HeaderSize+len(payload))
	binary.BigEndian.PutUint32(record[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(record[4:8], crc32.ChecksumIEEE(payload))
	copy(record[wal.HeaderSize:], payload)
	if err := os.WriteFile(walPath, record, 0o644); err != nil {
		t.Fatalf("WriteFile(wal.log) error = %v", err)
	}

	if _, err := store.Open(dir, store.Options{}); err == nil {
		t.Fatal("Open() with invalid WAL operation error = nil, want non-nil")
	}
	if got := statSize(t, walPath); got != int64(len(record)) {
		t.Errorf("wal size after failed Open() = %d, want %d", got, len(record))
	}
}

func TestDurableClosedStoreErrors(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	mustClose(t, s)
	if err := s.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	if err := s.Put("beta", "two"); !errors.Is(err, store.ErrClosed) {
		t.Errorf("Put() after Close error = %v, want ErrClosed", err)
	}
	if _, err := s.Delete("alpha"); !errors.Is(err, store.ErrClosed) {
		t.Errorf("Delete() after Close error = %v, want ErrClosed", err)
	}
	if err := s.Compact(); !errors.Is(err, store.ErrClosed) {
		t.Errorf("Compact() after Close error = %v, want ErrClosed", err)
	}
	assertGet(t, s, "alpha", "one", true)
}

func TestConcurrentDurableWrites(t *testing.T) {
	const (
		goroutines = 8
		iterations = 20
	)

	dir := t.TempDir()
	s := openStore(t, dir, store.Options{SyncPolicy: wal.SyncNever})

	errCh := make(chan error, goroutines*iterations)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("g%d-i%d", g, i)
				value := fmt.Sprintf("v%d-%d", g, i)
				if err := s.Put(key, value); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("Put() error = %v", err)
	}
	mustClose(t, s)

	s = openStore(t, dir, store.Options{SyncPolicy: wal.SyncNever})
	defer mustClose(t, s)
	for g := 0; g < goroutines; g++ {
		for i := 0; i < iterations; i++ {
			key := fmt.Sprintf("g%d-i%d", g, i)
			want := fmt.Sprintf("v%d-%d", g, i)
			assertGet(t, s, key, want, true)
		}
	}
}

func TestDeleteMissingDoesNotWriteWAL(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	before := statSize(t, walPath)
	mustDelete(t, s, "missing", false)
	if after := statSize(t, walPath); after != before {
		t.Errorf("wal size after deleting missing key = %d, want %d", after, before)
	}
	mustClose(t, s)
}

func TestReplayResultReportsWALRepairAndCompaction(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	s := openStore(t, dir, store.Options{})
	if got := s.ReplayResult(); got.WALCorruptAt != -1 {
		t.Errorf("fresh store ReplayResult().WALCorruptAt = %d, want -1", got.WALCorruptAt)
	}
	mustPut(t, s, "alpha", "one")
	mustPut(t, s, "beta", "two")
	mustClose(t, s)
	validSize := statSize(t, walPath)

	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile(wal.log) error = %v", err)
	}
	garbage := []byte{0, 0, 0, 9, 1, 2, 3}
	if _, err := f.Write(garbage); err != nil {
		t.Fatalf("Write(garbage) error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(wal.log) error = %v", err)
	}

	s = openStore(t, dir, store.Options{})
	got := s.ReplayResult()
	want := store.ReplayResult{
		SnapshotBytes:     0,
		WALRecords:        2,
		WALValidBytes:     validSize,
		WALCorruptAt:      validSize,
		WALDiscardedBytes: int64(len(garbage)),
	}
	if got != want {
		t.Errorf("ReplayResult() after repair = %+v, want %+v", got, want)
	}

	mustCompact(t, s)
	mustPut(t, s, "gamma", "three")
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	got = s.ReplayResult()
	if got.SnapshotBytes == 0 {
		t.Error("ReplayResult().SnapshotBytes = 0, want > 0")
	}
	if got.WALRecords != 1 {
		t.Errorf("ReplayResult().WALRecords = %d, want 1", got.WALRecords)
	}
	if got.WALCorruptAt != -1 || got.WALDiscardedBytes != 0 {
		t.Errorf("ReplayResult() after clean reopen = %+v, want no corruption", got)
	}
	assertGet(t, s, "alpha", "one", true)
	assertGet(t, s, "beta", "two", true)
	assertGet(t, s, "gamma", "three", true)
}

func TestInMemoryReplayResult(t *testing.T) {
	got := store.New().ReplayResult()
	if got.WALCorruptAt != -1 {
		t.Errorf("New().ReplayResult().WALCorruptAt = %d, want -1", got.WALCorruptAt)
	}
	var zero store.Store
	if got := zero.ReplayResult(); got.WALCorruptAt != -1 {
		t.Errorf("zero Store ReplayResult().WALCorruptAt = %d, want -1", got.WALCorruptAt)
	}
}

func TestInvalidSyncPolicyDoesNotTouchFilesystem(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "not-created")
	if _, err := store.Open(dir, store.Options{SyncPolicy: wal.SyncPolicy(99)}); err == nil {
		t.Fatal("Open() with invalid sync policy error = nil, want non-nil")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat(%q) error = %v, want os.ErrNotExist", dir, err)
	}
}

func TestRepeatedCompaction(t *testing.T) {
	dir := t.TempDir()

	s := openStore(t, dir, store.Options{})
	mustPut(t, s, "alpha", "one")
	mustCompact(t, s)
	mustPut(t, s, "beta", "two")
	mustCompact(t, s)
	mustCompact(t, s)
	mustPut(t, s, "alpha", "three")
	mustDelete(t, s, "beta", true)
	mustClose(t, s)

	s = openStore(t, dir, store.Options{})
	defer mustClose(t, s)
	assertGet(t, s, "alpha", "three", true)
	assertGet(t, s, "beta", "", false)
}

func TestConcurrentDurableReadsWritesDeletesAndCompaction(t *testing.T) {
	const (
		writers    = 4
		iterations = 15
		readers    = 2
	)
	dir := t.TempDir()
	s := openStore(t, dir, store.Options{SyncPolicy: wal.SyncNever})
	for g := 0; g < writers; g++ {
		mustPut(t, s, fmt.Sprintf("old-%d", g), "present")
	}

	start := make(chan struct{})
	errCh := make(chan error, 32)
	var wg sync.WaitGroup

	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				if err := s.Put(fmt.Sprintf("write-%d-%d", g, i), fmt.Sprintf("v-%d-%d", g, i)); err != nil {
					errCh <- err
					return
				}
			}
			if _, err := s.Delete(fmt.Sprintf("old-%d", g)); err != nil {
				errCh <- err
			}
		}(g)
	}
	for g := 0; g < readers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations*2; i++ {
				s.Get(fmt.Sprintf("write-%d-%d", g%writers, i%iterations))
			}
		}(g)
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
	for g := 0; g < writers; g++ {
		assertGet(t, s, fmt.Sprintf("old-%d", g), "", false)
		for i := 0; i < iterations; i++ {
			assertGet(t, s, fmt.Sprintf("write-%d-%d", g, i), fmt.Sprintf("v-%d-%d", g, i), true)
		}
	}
}

func openStore(t *testing.T, dir string, opts store.Options) *store.Store {
	t.Helper()
	s, err := store.Open(dir, opts)
	if err != nil {
		t.Fatalf("store.Open(%q) error = %v", dir, err)
	}
	return s
}

func statSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q) error = %v", path, err)
	}
	return info.Size()
}
