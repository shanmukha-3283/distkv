package store

import (
	"testing"

	"distkv/internal/wal"
)

func TestFailedWALAppendLeavesMapUnchanged(t *testing.T) {
	s, err := Open(t.TempDir(), Options{SyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := s.Put("alpha", "one"); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	// Close the WAL behind the store's back so the next append fails while the
	// store still accepts calls and its map remains readable.
	if err := s.wal.Close(); err != nil {
		t.Fatalf("wal.Close() error = %v", err)
	}

	if err := s.Put("beta", "two"); err == nil {
		t.Fatal("Put() with failed WAL error = nil, want non-nil")
	}
	if got, ok := s.Get("beta"); ok {
		t.Errorf("Get(beta) = (%q, true) after failed Put, want absent", got)
	}
	if got, ok := s.Get("alpha"); !ok || got != "one" {
		t.Errorf("Get(alpha) = (%q, %v), want (one, true)", got, ok)
	}

	if existed, err := s.Delete("alpha"); err == nil || existed {
		t.Fatalf("Delete(alpha) = (%v, %v), want (false, non-nil error)", existed, err)
	}
	if got, ok := s.Get("alpha"); !ok || got != "one" {
		t.Errorf("Get(alpha) = (%q, %v) after failed Delete, want (one, true)", got, ok)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
}
