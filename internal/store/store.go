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
	// ErrMixedOperations is returned when raw Put/Delete and versioned
	// mutations are used on the same store. A single-node store uses raw
	// operations; a replication replica uses versioned operations. Mixing them
	// would erase or ignore version metadata and break conflict resolution.
	ErrMixedOperations = errors.New("store: cannot mix raw and versioned writes")
	// ErrInvalidVersion is returned when a versioned mutation uses the zero
	// Version. The zero version is reserved for legacy unversioned entries and
	// cannot be distinguished from them after a reopen.
	ErrInvalidVersion = errors.New("store: versioned write requires a non-zero version")
	// ErrLocked is returned by Open when another Store already holds the lock
	// for the data directory.
	ErrLocked = errors.New("store: data directory is locked by another process")
)

type writeMode uint8

const (
	writeModeUnset writeMode = iota
	writeModeRaw
	writeModeVersioned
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
//
// Internally every key holds a versioned Entry. The original Put, Get, and
// Delete methods are unversioned single-node helpers; PutVersioned,
// DeleteVersioned, and GetVersioned expose timestamps and tombstones for
// replication. A store accepts either raw mutations or versioned mutations,
// not both; the first mutation selects the mode and later calls from the other
// mode return ErrMixedOperations. Reads are always allowed.
type Store struct {
	writeMu  sync.Mutex   // serializes writers and orders WAL append before map mutation
	mu       sync.RWMutex // guards data only
	data     map[string]Entry
	dir      string
	lockFile *os.File
	wal      *wal.Log
	replay   ReplayResult // immutable after Open
	mode     writeMode    // guarded by writeMu
	closed   bool         // guarded by writeMu
	closeErr error        // guarded by writeMu
}

// New returns an empty in-memory Store.
func New() *Store {
	return &Store{data: make(map[string]Entry)}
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
	lockFile, err := acquireDirLock(dir)
	if err != nil {
		return nil, err
	}
	releaseOnErr := func(opErr error) (*Store, error) {
		if unlockErr := releaseDirLock(lockFile); unlockErr != nil {
			return nil, fmt.Errorf("%w (also release lock: %v)", opErr, unlockErr)
		}
		return nil, opErr
	}

	// A leftover temp file means an earlier compaction did not finish.
	if err := os.Remove(filepath.Join(dir, snapshotTempName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return releaseOnErr(fmt.Errorf("store: remove stale snapshot temp: %w", err))
	}

	data, snapshotBytes, err := readSnapshot(filepath.Join(dir, snapshotFileName))
	if err != nil {
		return releaseOnErr(err)
	}

	log, result, err := wal.Open(filepath.Join(dir, walFileName), opts.SyncPolicy)
	if err != nil {
		return releaseOnErr(err)
	}
	for i, payload := range result.Records {
		if err := applyLogOp(payload, data); err != nil {
			if closeErr := log.Close(); closeErr != nil {
				return releaseOnErr(fmt.Errorf("store: replay WAL record %d: %w (also close WAL: %v)", i, err, closeErr))
			}
			return releaseOnErr(fmt.Errorf("store: replay WAL record %d: %w", i, err))
		}
	}

	mode := writeModeUnset
	for _, entry := range data {
		if entry.Tombstone || entry.Version != (Version{}) {
			mode = writeModeVersioned
			break
		}
	}

	return &Store{
		data:     data,
		dir:      dir,
		lockFile: lockFile,
		wal:      log,
		mode:     mode,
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

// Put stores value under key, replacing any existing entry unconditionally.
// For a durable store the WAL record is appended (and fsynced under SyncAlways)
// before the in-memory map changes. If the WAL fails, the map is left
// unchanged.
func (s *Store) Put(key, value string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return ErrClosed
	}
	if err := s.checkWriteMode(writeModeRaw); err != nil {
		return err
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
		s.data = make(map[string]Entry)
	}
	s.data[key] = Entry{Value: value}
	s.mu.Unlock()
	s.mode = writeModeRaw
	return nil
}

// Get returns the live value stored under key and whether it exists. A
// tombstone is reported as missing.
func (s *Store) Get(key string) (value string, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.data[key]
	if !ok || entry.Tombstone {
		return "", false
	}
	return entry.Value, true
}

// Delete removes key and reports whether a live value was present. Deleting a
// missing or already-tombstoned key is an idempotent no-op that returns
// (false, nil). Deleting an existing key in a durable store appends the WAL
// record before changing the map.
func (s *Store) Delete(key string) (existed bool, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return false, ErrClosed
	}
	if err := s.checkWriteMode(writeModeRaw); err != nil {
		return false, err
	}

	s.mu.RLock()
	entry, ok := s.data[key]
	existed = ok && !entry.Tombstone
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
	s.mode = writeModeRaw
	return true, nil
}

// checkWriteMode rejects a mutation from the other write mode. Callers hold
// writeMu.
func (s *Store) checkWriteMode(mode writeMode) error {
	if s.mode != writeModeUnset && s.mode != mode {
		return ErrMixedOperations
	}
	return nil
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
	data := make(map[string]Entry, len(s.data))
	for key, entry := range s.data {
		data[key] = entry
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
	if err := releaseDirLock(s.lockFile); err != nil && s.closeErr == nil {
		s.closeErr = err
	}
	s.lockFile = nil
	return s.closeErr
}
