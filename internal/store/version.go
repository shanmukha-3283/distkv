package store

import (
	"fmt"
	"strings"
)

// Version orders writes for last-write-wins conflict resolution. A higher
// Timestamp wins; equal timestamps are broken by the lexicographically higher
// NodeID so every replica resolves a tie the same way.
type Version struct {
	Timestamp int64
	NodeID    string
}

// Compare returns -1 if v is older than other, 0 if they are equal, and +1 if
// v is newer than other.
func (v Version) Compare(other Version) int {
	if v.Timestamp < other.Timestamp {
		return -1
	}
	if v.Timestamp > other.Timestamp {
		return 1
	}
	return strings.Compare(v.NodeID, other.NodeID)
}

// Entry is a versioned value stored for a key. Tombstone reports that the key
// was deleted at Version; a tombstone's Value is ignored. Tombstones are kept
// so an older value on a lagging replica cannot resurrect a deleted key.
type Entry struct {
	Value     string
	Version   Version
	Tombstone bool
}

// Compare orders entries for deterministic read resolution. It extends Version
// ordering with a tombstone-first, then value tie-break for the invalid case
// where two coordinators produce the same version. Store writes still require
// a strictly newer Version; M5 does not repair conflicting equal versions.
func (e Entry) Compare(other Entry) int {
	if cmp := e.Version.Compare(other.Version); cmp != 0 {
		return cmp
	}
	if e.Tombstone != other.Tombstone {
		if e.Tombstone {
			return 1
		}
		return -1
	}
	return strings.Compare(e.Value, other.Value)
}

// PutVersioned stores entry under key if its version is newer than the version
// already present. It reports whether the store now holds entry: true when the
// write was applied or the identical entry was already present, false for a
// stale or conflicting equal version. Tombstone values are normalized to the
// empty string. A WAL failure leaves the map unchanged. A store that has
// accepted raw Put/Delete returns ErrMixedOperations.
func (s *Store) PutVersioned(key string, entry Entry) (applied bool, err error) {
	return s.putVersioned(key, entry)
}

// DeleteVersioned records a tombstone for key at version if that version is
// newer than the version already present. It reports whether the tombstone was
// applied or already present. A WAL failure leaves the map unchanged. A store
// that has accepted raw Put/Delete returns ErrMixedOperations.
func (s *Store) DeleteVersioned(key string, version Version) (applied bool, err error) {
	return s.putVersioned(key, Entry{Version: version, Tombstone: true})
}

// GetVersioned returns the stored entry, including a tombstone, and whether
// any entry (live or tombstone) exists for key.
func (s *Store) GetVersioned(key string) (entry Entry, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok = s.data[key]
	return entry, ok
}

// SnapshotEntries returns a shallow copy of all stored entries (including
// tombstones) for anti-entropy synchronization.
func (s *Store) SnapshotEntries() map[string]Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]Entry, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}

func (s *Store) putVersioned(key string, entry Entry) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return false, ErrClosed
	}
	if err := s.checkWriteMode(writeModeVersioned); err != nil {
		return false, err
	}
	if entry.Version == (Version{}) {
		return false, ErrInvalidVersion
	}
	if entry.Tombstone {
		entry.Value = ""
	}

	s.mu.RLock()
	current, exists := s.data[key]
	s.mu.RUnlock()
	if exists {
		switch entry.Version.Compare(current.Version) {
		case -1:
			return false, nil
		case 0:
			// An identical retry is already durable and can be acknowledged;
			// a conflicting entry with the same version is rejected.
			return entry == current, nil
		}
	}

	if s.wal != nil {
		payload, err := encodeVersionedLogOp(key, entry)
		if err != nil {
			return false, fmt.Errorf("store: encode versioned write: %w", err)
		}
		if err := s.wal.Append(payload); err != nil {
			return false, fmt.Errorf("store: append versioned write: %w", err)
		}
	}

	s.mu.Lock()
	if s.data == nil {
		s.data = make(map[string]Entry)
	}
	s.data[key] = entry
	s.mu.Unlock()
	s.mode = writeModeVersioned
	return true, nil
}
