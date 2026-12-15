// Package store provides a mutex-safe in-memory key-value store and an
// optional durable mode backed by a write-ahead log and snapshots.
package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"distkv/internal/wal"
)

var (
	// ErrClosed is returned when a mutating operation uses a closed store.
	ErrClosed = errors.New("store: closed")
	// ErrNotDurable is returned by Compact on an in-memory-only store.
	ErrNotDurable = errors.New("store: not backed by a WAL")
)

// Options configures a durable store opened with Open.
type Options struct {
	// SyncPolicy controls whether each WAL append is fsynced. The zero value
	// is wal.SyncAlways.
	SyncPolicy wal.SyncPolicy
}

// ReplayResult describes the files read and repaired by Open. WALCorruptAt is
// -1 when the WAL had no torn or corrupt tail.
type ReplayResult struct {
	SnapshotBytes     int64
	WALRecords        int
	WALValidBytes     int64
	WALCorruptAt      int64
	WALDiscardedBytes int64
}

// Store is a key-value store safe for concurrent use by multiple goroutines.
// A Store must not be copied after first use.
//
// A store created with New (or the zero value) lives only in memory. A store
// opened with Open owns a WAL and snapshot in its data directory. Keys and
// values are opaque strings; empty keys and values are allowed.
type Store struct {
	writeMu  sync.Mutex   // serializes writers and orders WAL append before map mutation
	mu       sync.RWMutex // guards data only
	data     map[string]string
	dir      string
	wal      *wal.Log
	replay   ReplayResult // immutable after Open
	closed   bool         // guarded by writeMu
	closeErr error        // guarded by writeMu
}

// New returns an empty in-memory Store.
func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Open opens the durable store in dir, creating the directory if needed. It
// loads the snapshot (if any) and replays the WAL, discarding a torn or corrupt
// WAL tail. Snapshot or complete-record semantic corruption is an error.
// Repair details are available from ReplayResult.
func Open(dir string, opts Options) (*Store, error) {
	if !opts.SyncPolicy.Valid() {
		return nil, fmt.Errorf("store: unknown sync policy %d", int(opts.SyncPolicy))
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("store: create data directory: %w", err)
	}
	// A leftover temp file means an earlier compaction did not finish.
	if err := os.Remove(filepath.Join(dir, snapshotTempName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("store: remove stale snapshot temp: %w", err)
	}

	data, snapshotBytes, err := readSnapshot(filepath.Join(dir, snapshotFileName))
	if err != nil {
		return nil, err
	}

	log, result, err := wal.Open(filepath.Join(dir, walFileName), opts.SyncPolicy)
	if err != nil {
		return nil, err
	}
	for i, payload := range result.Records {
		if err := applyLogOp(payload, data); err != nil {
			closeErr := log.Close()
			if closeErr != nil {
				return nil, fmt.Errorf("store: replay WAL record %d: %w (also close WAL: %v)", i, err, closeErr)
			}
			return nil, fmt.Errorf("store: replay WAL record %d: %w", i, err)
		}
	}

	return &Store{
		data: data,
		dir:  dir,
		wal:  log,
		replay: ReplayResult{
			SnapshotBytes:     snapshotBytes,
			WALRecords:        len(result.Records),
			WALValidBytes:     result.ValidBytes,
			WALCorruptAt:      result.CorruptAt,
			WALDiscardedBytes: result.DiscardedBytes,
		},
	}, nil
}

// ReplayResult returns what Open read and repaired. For an in-memory store the
// result is the zero value with WALCorruptAt set to -1.
func (s *Store) ReplayResult() ReplayResult {
	if s.wal == nil {
		return ReplayResult{WALCorruptAt: -1}
	}
	return s.replay
}

// Put stores value under key, replacing any existing value. For a durable
// store the WAL record is appended (and fsynced under SyncAlways) before the
// in-memory map changes. If the WAL fails, the map is left unchanged.
func (s *Store) Put(key, value string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return ErrClosed
	}
	if s.wal != nil {
		payload, err := encodeLogOp(logOpPut, key, value)
		if err != nil {
			return fmt.Errorf("store: encode put: %w", err)
		}
		if err := s.wal.Append(payload); err != nil {
			return fmt.Errorf("store: append put: %w", err)
		}
	}

	s.mu.Lock()
	if s.data == nil {
		s.data = make(map[string]string)
	}
	s.data[key] = value
	s.mu.Unlock()
	return nil
}

// Get returns the value stored under key and whether it exists.
func (s *Store) Get(key string) (value string, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, ok = s.data[key]
	return value, ok
}

// Delete removes key and reports whether it was present. Deleting a missing
// key is an idempotent no-op that returns (false, nil). Deleting an existing
// key in a durable store appends the WAL record before changing the map.
func (s *Store) Delete(key string) (existed bool, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return false, ErrClosed
	}

	s.mu.RLock()
	_, existed = s.data[key]
	s.mu.RUnlock()
	if !existed {
		return false, nil
	}

	if s.wal != nil {
		payload, err := encodeLogOp(logOpDelete, key, "")
		if err != nil {
			return false, fmt.Errorf("store: encode delete: %w", err)
		}
		if err := s.wal.Append(payload); err != nil {
			return false, fmt.Errorf("store: append delete: %w", err)
		}
	}

	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
	return true, nil
}

// Compact writes a snapshot of the current state and then truncates the WAL.
// Writes are blocked for the duration, while reads can continue from memory.
// It returns ErrNotDurable for an in-memory-only store.
func (s *Store) Compact() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return ErrClosed
	}
	if s.wal == nil {
		return ErrNotDurable
	}

	s.mu.RLock()
	data := make(map[string]string, len(s.data))
	for key, value := range s.data {
		data[key] = value
	}
	s.mu.RUnlock()

	if err := writeSnapshot(filepath.Join(s.dir, snapshotFileName), data); err != nil {
		return err
	}
	if err := s.wal.Reset(); err != nil {
		return fmt.Errorf("store: reset WAL: %w", err)
	}
	return nil
}

// Close releases the WAL file, if any, and prevents further writes or
// compaction. Close is idempotent and returns the same error on repeated calls
// if closing failed. Get continues to read from memory.
func (s *Store) Close() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return s.closeErr
	}
	s.closed = true
	if s.wal != nil {
		if err := s.wal.Close(); err != nil {
			s.closeErr = fmt.Errorf("store: close WAL: %w", err)
		}
	}
	return s.closeErr
}
