// Package wal implements an append-only write-ahead log with CRC32 checksums.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	// HeaderSize is the number of bytes before each record payload:
	// 4-byte payload length followed by 4-byte CRC32.
	HeaderSize = 8

	// MaxRecordSize bounds a single payload so a corrupt length field cannot
	// trigger a huge allocation during replay.
	MaxRecordSize = 64 << 20
)

var (
	// ErrClosed is returned when an operation uses a closed log.
	ErrClosed = errors.New("wal: log is closed")
	// ErrEmptyRecord is returned when appending an empty payload.
	ErrEmptyRecord = errors.New("wal: empty record")
	// ErrRecordTooLarge is returned when a payload exceeds MaxRecordSize.
	ErrRecordTooLarge = errors.New("wal: record exceeds maximum size")
)

// SyncPolicy controls whether Append calls fsync before returning.
type SyncPolicy int

const (
	// SyncAlways fsyncs every appended record before Append returns. It is the
	// zero value so an unconfigured log is durable.
	SyncAlways SyncPolicy = iota
	// SyncNever leaves flushing to the operating system, which is faster but
	// does not guarantee that acknowledged writes survive a machine crash.
	SyncNever
)

// String returns the policy name used by ParseSyncPolicy.
func (p SyncPolicy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncNever:
		return "never"
	default:
		return fmt.Sprintf("SyncPolicy(%d)", int(p))
	}
}

// Valid reports whether p is a supported sync policy.
func (p SyncPolicy) Valid() bool {
	return p == SyncAlways || p == SyncNever
}

// ParseSyncPolicy parses "always" or "never".
func ParseSyncPolicy(s string) (SyncPolicy, error) {
	switch s {
	case "always":
		return SyncAlways, nil
	case "never":
		return SyncNever, nil
	default:
		return 0, fmt.Errorf("wal: unknown fsync policy %q (want always or never)", s)
	}
}

// ReplayResult describes what Open found while scanning the log.
type ReplayResult struct {
	// Records holds the valid payloads in log order.
	Records [][]byte
	// ValidBytes is the size of the valid prefix that remains after repair.
	ValidBytes int64
	// CorruptAt is the offset of the first truncated or corrupt record, or -1
	// when the whole file was valid.
	CorruptAt int64
	// DiscardedBytes is the number of trailing bytes removed during repair.
	DiscardedBytes int64
}

// Log is an append-only sequence of length, CRC32, and payload records. It is
// safe for concurrent use by multiple goroutines. A Log must not be copied
// after first use.
type Log struct {
	mu       sync.Mutex
	f        *os.File
	size     int64
	policy   SyncPolicy
	closed   bool
	failed   error
	closeErr error
	syncFile func() error // test seam; nil means f.Sync
}

// Open opens or creates path, validates every record, replays the valid
// prefix into the returned ReplayResult, and truncates any torn or corrupt
// tail. A bad tail is not an error; it is reported in the result.
//
// A complete record with a valid checksum is kept even if its payload is
// meaningless to the caller; interpreting payloads is the caller's job.
func Open(path string, policy SyncPolicy) (*Log, ReplayResult, error) {
	if !policy.Valid() {
		return nil, ReplayResult{}, fmt.Errorf("wal: unknown sync policy %d", int(policy))
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, ReplayResult{}, fmt.Errorf("wal: open %s: %w", path, err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, ReplayResult{}, fmt.Errorf("wal: stat %s: %w", path, err)
	}

	result, err := scan(f, info.Size())
	if err != nil {
		_ = f.Close()
		return nil, ReplayResult{}, err
	}

	if result.CorruptAt >= 0 {
		if err := f.Truncate(result.ValidBytes); err != nil {
			_ = f.Close()
			return nil, ReplayResult{}, fmt.Errorf("wal: truncate corrupt tail: %w", err)
		}
		// Repair is synced regardless of policy so the bad bytes do not come
		// back after another crash.
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, ReplayResult{}, fmt.Errorf("wal: sync repaired log: %w", err)
		}
	}

	if err := syncDir(filepath.Dir(path)); err != nil {
		_ = f.Close()
		return nil, ReplayResult{}, err
	}

	return &Log{f: f, size: result.ValidBytes, policy: policy}, result, nil
}

func scan(f *os.File, size int64) (ReplayResult, error) {
	result := ReplayResult{CorruptAt: -1}
	header := make([]byte, HeaderSize)
	var off int64

	for {
		if off == size {
			result.ValidBytes = off
			return result, nil
		}
		if size-off < HeaderSize {
			return markCorruptTail(result, off, size), nil
		}
		if _, err := f.ReadAt(header, off); err != nil {
			return ReplayResult{}, fmt.Errorf("wal: read header at %d: %w", off, err)
		}

		length := binary.BigEndian.Uint32(header[0:4])
		wantCRC := binary.BigEndian.Uint32(header[4:8])
		if length == 0 || length > MaxRecordSize || int64(length) > size-off-HeaderSize {
			return markCorruptTail(result, off, size), nil
		}

		payload := make([]byte, length)
		if _, err := f.ReadAt(payload, off+HeaderSize); err != nil {
			return ReplayResult{}, fmt.Errorf("wal: read payload at %d: %w", off, err)
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			recordEnd := off + HeaderSize + int64(length)
			if recordEnd < size {
				return ReplayResult{}, fmt.Errorf("wal: corrupt record at offset %d with %d trailing bytes; refusing to discard later records", off, size-recordEnd)
			}
			return markCorruptTail(result, off, size), nil
		}

		result.Records = append(result.Records, payload)
		off += HeaderSize + int64(length)
	}
}

func markCorruptTail(result ReplayResult, off, size int64) ReplayResult {
	result.ValidBytes = off
	result.CorruptAt = off
	result.DiscardedBytes = size - off
	return result
}

// Append writes one record and, under SyncAlways, fsyncs it before returning.
// If a write or sync fails, Append attempts to truncate the file back to the
// previous valid size and sync that rollback, then marks the log unusable
// until Reset or reopen. A rollback failure leaves the outcome uncertain; the
// returned error says so.
func (l *Log) Append(payload []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	if l.failed != nil {
		return fmt.Errorf("wal: log unusable after failed append: %w", l.failed)
	}
	if len(payload) == 0 {
		return ErrEmptyRecord
	}
	if len(payload) > MaxRecordSize {
		return ErrRecordTooLarge
	}

	record := make([]byte, HeaderSize+len(payload))
	binary.BigEndian.PutUint32(record[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(record[4:8], crc32.ChecksumIEEE(payload))
	copy(record[HeaderSize:], payload)

	n, err := l.f.Write(record)
	if err == nil && n != len(record) {
		err = io.ErrShortWrite
	}
	if err != nil {
		l.failed = err
		return l.appendFailure("append", err, l.size)
	}

	if l.policy == SyncAlways {
		if err := l.sync(); err != nil {
			l.failed = err
			return l.appendFailure("sync", err, l.size)
		}
	}

	l.size += int64(len(record))
	return nil
}

// appendFailure rolls a failed append back to oldSize. The log stays poisoned
// either way; rollback is best effort so a sync failure does not leave a
// complete record that a reported-failed write would replay after restart.
func (l *Log) appendFailure(op string, err error, oldSize int64) error {
	if truncErr := l.f.Truncate(oldSize); truncErr != nil {
		return fmt.Errorf("wal: %s: %w (rollback truncate to %d failed: %v; record may replay after restart)", op, err, oldSize, truncErr)
	}
	if syncErr := l.sync(); syncErr != nil {
		return fmt.Errorf("wal: %s: %w (rollback sync to %d failed: %v; record may replay after restart)", op, err, oldSize, syncErr)
	}
	return fmt.Errorf("wal: %s: %w", op, err)
}

// Reset truncates the log to zero bytes and fsyncs the empty log, regardless
// of sync policy. It also clears a previous failure so a snapshot can recover
// a poisoned log.
func (l *Log) Reset() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	if err := l.f.Truncate(0); err != nil {
		l.failed = err
		return fmt.Errorf("wal: reset truncate: %w", err)
	}
	if err := l.sync(); err != nil {
		l.failed = err
		return fmt.Errorf("wal: reset sync: %w", err)
	}
	l.size = 0
	l.failed = nil
	return nil
}

// Size returns the number of valid bytes in the log.
func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

// Close closes the underlying file. Close is idempotent and returns the same
// error on repeated calls if closing failed.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return l.closeErr
	}
	l.closed = true
	if err := l.f.Close(); err != nil {
		l.closeErr = fmt.Errorf("wal: close: %w", err)
	}
	return l.closeErr
}

func (l *Log) sync() error {
	if l.syncFile != nil {
		return l.syncFile()
	}
	return l.f.Sync()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: open directory %s: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("wal: sync directory %s: %w", dir, err)
	}
	return nil
}
