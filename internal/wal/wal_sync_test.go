package wal

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestSyncPolicyControlsAppendSync(t *testing.T) {
	t.Run("always", func(t *testing.T) {
		log, _, err := Open(filepath.Join(t.TempDir(), "wal.log"), SyncAlways)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		syncs := 0
		log.syncFile = func() error {
			syncs++
			return nil
		}

		for i := 0; i < 3; i++ {
			if err := log.Append([]byte("record")); err != nil {
				t.Fatalf("Append() error = %v", err)
			}
		}
		if syncs != 3 {
			t.Errorf("sync calls after 3 appends = %d, want 3", syncs)
		}
		if err := log.Reset(); err != nil {
			t.Fatalf("Reset() error = %v", err)
		}
		if syncs != 4 {
			t.Errorf("sync calls after Reset = %d, want 4", syncs)
		}
		if err := log.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})

	t.Run("never", func(t *testing.T) {
		log, _, err := Open(filepath.Join(t.TempDir(), "wal.log"), SyncNever)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		syncs := 0
		log.syncFile = func() error {
			syncs++
			return nil
		}

		for i := 0; i < 3; i++ {
			if err := log.Append([]byte("record")); err != nil {
				t.Fatalf("Append() error = %v", err)
			}
		}
		if syncs != 0 {
			t.Errorf("sync calls after 3 appends = %d, want 0", syncs)
		}
		if err := log.Reset(); err != nil {
			t.Fatalf("Reset() error = %v", err)
		}
		if syncs != 1 {
			t.Errorf("sync calls after Reset = %d, want 1", syncs)
		}
		if err := log.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})
}

func TestFailedSyncRollsBackRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	log, _, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	calls := 0
	syncErr := errors.New("first sync failed")
	log.syncFile = func() error {
		calls++
		if calls == 1 {
			return syncErr
		}
		return nil
	}
	if err := log.Append([]byte("failed")); !errors.Is(err, syncErr) {
		t.Fatalf("Append() error = %v, want error wrapping %v", err, syncErr)
	}
	if got := log.Size(); got != 0 {
		t.Errorf("Size() after failed sync = %d, want 0", got)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	log, result, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatalf("reopen error = %v", err)
	}
	defer log.Close()
	if len(result.Records) != 0 {
		t.Errorf("replayed records after rolled-back append = %q, want none", result.Records)
	}
	if result.CorruptAt != -1 {
		t.Errorf("CorruptAt = %d, want -1", result.CorruptAt)
	}
}

func TestAppendSyncFailurePoisonsUntilReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	log, _, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer log.Close()

	syncErr := errors.New("sync failed")
	log.syncFile = func() error { return syncErr }
	if err := log.Append([]byte("first")); !errors.Is(err, syncErr) {
		t.Fatalf("Append() error = %v, want error wrapping %v", err, syncErr)
	}
	if err := log.Append([]byte("second")); !errors.Is(err, syncErr) {
		t.Fatalf("second Append() error = %v, want error wrapping %v", err, syncErr)
	}

	log.syncFile = func() error { return nil }
	if err := log.Reset(); err != nil {
		t.Fatalf("Reset() error = %v", err)
	}
	if err := log.Append([]byte("after")); err != nil {
		t.Fatalf("Append() after Reset error = %v", err)
	}
}
