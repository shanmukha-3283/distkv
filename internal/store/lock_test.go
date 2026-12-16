package store_test

import (
	"errors"
	"testing"

	"distkv/internal/store"
)

func TestOpenDirectoryLock(t *testing.T) {
	dir := t.TempDir()

	s1, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("first Open() error = %v", err)
	}

	if _, err := store.Open(dir, store.Options{}); !errors.Is(err, store.ErrLocked) {
		_ = s1.Close()
		t.Fatalf("second Open() error = %v, want ErrLocked", err)
	}

	if err := s1.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	s2, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("Open() after Close() error = %v", err)
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("s2.Close() error = %v", err)
	}
}
