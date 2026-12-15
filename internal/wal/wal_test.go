package wal_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"distkv/internal/wal"
)

func TestAppendFramesRecordsAndReplays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, result := openLog(t, path, wal.SyncNever)
	assertReplay(t, result, nil, 0, -1, 0)

	mustAppend(t, log, []byte("first"))
	mustAppend(t, log, []byte("sec\x00nd"))
	mustClose(t, log)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", path, err)
	}
	const (
		firstLen  = wal.HeaderSize + 5
		secondLen = wal.HeaderSize + 6
	)
	if len(raw) != firstLen+secondLen {
		t.Fatalf("wal file size = %d, want %d", len(raw), firstLen+secondLen)
	}

	assertRecordOnDisk(t, raw[0:firstLen], []byte("first"))
	assertRecordOnDisk(t, raw[firstLen:], []byte("sec\x00nd"))

	log, result = openLog(t, path, wal.SyncAlways)
	assertReplay(t, result, []string{"first", "sec\x00nd"}, int64(len(raw)), -1, 0)
	if got := log.Size(); got != int64(len(raw)) {
		t.Errorf("log.Size() = %d, want %d", got, len(raw))
	}
	mustClose(t, log)
}

func TestTornTailAtEveryByte(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, _ := openLog(t, path, wal.SyncNever)
	mustAppend(t, log, []byte("keep-me"))
	mustAppend(t, log, []byte("cut-me"))
	mustClose(t, log)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", path, err)
	}
	firstLen := wal.HeaderSize + len("keep-me")

	for cut := 1; cut < len(raw); cut++ {
		t.Run(fmt.Sprintf("cut_%d", cut), func(t *testing.T) {
			if err := os.WriteFile(path, raw[:cut], 0o644); err != nil {
				t.Fatalf("WriteFile() error = %v", err)
			}

			log, result := openLog(t, path, wal.SyncNever)
			defer mustClose(t, log)

			switch {
			case cut < firstLen:
				assertReplay(t, result, nil, 0, 0, int64(cut))
			case cut == firstLen:
				assertReplay(t, result, []string{"keep-me"}, int64(firstLen), -1, 0)
			default:
				assertReplay(t, result, []string{"keep-me"}, int64(firstLen), int64(firstLen), int64(cut-firstLen))
			}

			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("Stat(%q) error = %v", path, err)
			}
			if info.Size() != result.ValidBytes {
				t.Errorf("file size after recovery = %d, want %d", info.Size(), result.ValidBytes)
			}
		})
	}
}

func TestCorruptCRCTailIsDiscarded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, _ := openLog(t, path, wal.SyncNever)
	mustAppend(t, log, []byte("good"))
	mustAppend(t, log, []byte("second"))
	mustClose(t, log)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", path, err)
	}
	secondStart := wal.HeaderSize + len("good")
	firstLen := int64(secondStart)
	secondLen := int64(wal.HeaderSize + len("second"))

	tests := []struct {
		name    string
		corrupt func([]byte)
	}{
		{
			name: "flip payload byte",
			corrupt: func(b []byte) {
				b[len(b)-1] ^= 0xff
			},
		},
		{
			name: "flip crc byte",
			corrupt: func(b []byte) {
				b[secondStart+4] ^= 0xff
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append([]byte(nil), raw...)
			tc.corrupt(corrupt)
			if err := os.WriteFile(path, corrupt, 0o644); err != nil {
				t.Fatalf("WriteFile() error = %v", err)
			}

			log, result := openLog(t, path, wal.SyncNever)
			assertReplay(t, result, []string{"good"}, firstLen, firstLen, secondLen)

			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("Stat(%q) error = %v", path, err)
			}
			if info.Size() != firstLen {
				t.Errorf("file size after recovery = %d, want %d", info.Size(), firstLen)
			}

			mustAppend(t, log, []byte("after"))
			mustClose(t, log)

			log, result = openLog(t, path, wal.SyncNever)
			assertReplay(t, result, []string{"good", "after"}, firstLen+int64(wal.HeaderSize+len("after")), -1, 0)
			mustClose(t, log)
		})
	}
}

func TestCorruptLengthTailIsDiscarded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, _ := openLog(t, path, wal.SyncNever)
	mustAppend(t, log, []byte("good"))
	mustAppend(t, log, []byte("second"))
	mustClose(t, log)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", path, err)
	}
	secondStart := wal.HeaderSize + len("good")
	firstLen := int64(secondStart)
	secondLen := int64(wal.HeaderSize + len("second"))

	lengths := []struct {
		name string
		val  uint32
	}{
		{name: "zero", val: 0},
		{name: "too large", val: wal.MaxRecordSize + 1},
		{name: "max uint32", val: 0xffffffff},
		{name: "exceeds remaining file", val: 1000},
	}

	for _, tc := range lengths {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append([]byte(nil), raw...)
			binary.BigEndian.PutUint32(corrupt[secondStart:secondStart+4], tc.val)
			if err := os.WriteFile(path, corrupt, 0o644); err != nil {
				t.Fatalf("WriteFile() error = %v", err)
			}

			log, result := openLog(t, path, wal.SyncNever)
			assertReplay(t, result, []string{"good"}, firstLen, firstLen, secondLen)

			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("Stat(%q) error = %v", path, err)
			}
			if info.Size() != firstLen {
				t.Errorf("file size after recovery = %d, want %d", info.Size(), firstLen)
			}
			mustClose(t, log)
		})
	}
}

func TestMidLogCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, _ := openLog(t, path, wal.SyncNever)
	mustAppend(t, log, []byte("one"))
	mustAppend(t, log, []byte("two"))
	mustAppend(t, log, []byte("three"))
	mustClose(t, log)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", path, err)
	}
	firstLen := int64(wal.HeaderSize + len("one"))
	secondStart := int(firstLen)

	t.Run("complete record with bad CRC and trailing records fails open", func(t *testing.T) {
		corrupt := append([]byte(nil), raw...)
		corrupt[secondStart+wal.HeaderSize+1] ^= 0xff
		if err := os.WriteFile(path, corrupt, 0o644); err != nil {
			t.Fatalf("WriteFile() error = %v", err)
		}

		if _, _, err := wal.Open(path, wal.SyncNever); err == nil {
			t.Fatal("Open() with mid-log CRC corruption error = nil, want non-nil")
		}
		if got := statFileSize(t, path); got != int64(len(corrupt)) {
			t.Errorf("file size after failed Open = %d, want unchanged %d", got, len(corrupt))
		}
	})

	t.Run("corrupt length in middle truncates suffix", func(t *testing.T) {
		corrupt := append([]byte(nil), raw...)
		binary.BigEndian.PutUint32(corrupt[secondStart:secondStart+4], 0)
		if err := os.WriteFile(path, corrupt, 0o644); err != nil {
			t.Fatalf("WriteFile() error = %v", err)
		}

		log, result := openLog(t, path, wal.SyncNever)
		defer mustClose(t, log)
		assertReplay(t, result, []string{"one"}, firstLen, firstLen, int64(len(corrupt))-firstLen)
	})
}

func statFileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q) error = %v", path, err)
	}
	return info.Size()
}

func TestOpenMissingFileAndAppend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")

	log, result := openLog(t, path, wal.SyncNever)
	assertReplay(t, result, nil, 0, -1, 0)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q) error = %v", path, err)
	}
	if info.Size() != 0 {
		t.Errorf("new wal file size = %d, want 0", info.Size())
	}
	mustClose(t, log)

	if _, _, err := wal.Open(filepath.Join(dir, "missing", "wal.log"), wal.SyncNever); err == nil {
		t.Fatal("Open() in missing directory error = nil, want non-nil")
	}
}

func TestResetEmptiesLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, _ := openLog(t, path, wal.SyncNever)
	mustAppend(t, log, []byte("a"))
	mustAppend(t, log, []byte("b"))
	if err := log.Reset(); err != nil {
		t.Fatalf("Reset() error = %v", err)
	}
	if got := log.Size(); got != 0 {
		t.Errorf("Size() after Reset = %d, want 0", got)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q) error = %v", path, err)
	}
	if info.Size() != 0 {
		t.Errorf("file size after Reset = %d, want 0", info.Size())
	}

	mustAppend(t, log, []byte("c"))
	mustClose(t, log)

	log, result := openLog(t, path, wal.SyncAlways)
	assertReplay(t, result, []string{"c"}, int64(wal.HeaderSize+1), -1, 0)
	mustClose(t, log)
}

func TestAppendValidationAndClosedLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")

	log, _ := openLog(t, path, wal.SyncNever)
	if err := log.Append(nil); !errors.Is(err, wal.ErrEmptyRecord) {
		t.Errorf("Append(nil) error = %v, want ErrEmptyRecord", err)
	}
	if err := log.Append([]byte{}); !errors.Is(err, wal.ErrEmptyRecord) {
		t.Errorf("Append(empty) error = %v, want ErrEmptyRecord", err)
	}
	if err := log.Append(make([]byte, wal.MaxRecordSize+1)); !errors.Is(err, wal.ErrRecordTooLarge) {
		t.Errorf("Append(too large) error = %v, want ErrRecordTooLarge", err)
	}

	mustAppend(t, log, []byte("ok"))
	mustClose(t, log)

	if err := log.Append([]byte("late")); !errors.Is(err, wal.ErrClosed) {
		t.Errorf("Append after Close error = %v, want ErrClosed", err)
	}
	if err := log.Reset(); !errors.Is(err, wal.ErrClosed) {
		t.Errorf("Reset after Close error = %v, want ErrClosed", err)
	}
	if err := log.Close(); err != nil {
		t.Errorf("second Close() error = %v, want nil", err)
	}

	log, result := openLog(t, path, wal.SyncNever)
	assertReplay(t, result, []string{"ok"}, int64(wal.HeaderSize+2), -1, 0)
	mustClose(t, log)
}

func TestParseSyncPolicy(t *testing.T) {
	tests := []struct {
		input   string
		want    wal.SyncPolicy
		wantErr bool
	}{
		{input: "always", want: wal.SyncAlways},
		{input: "never", want: wal.SyncNever},
		{input: "", wantErr: true},
		{input: "Always", wantErr: true},
		{input: "sometimes", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			got, err := wal.ParseSyncPolicy(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseSyncPolicy(%q) error = nil, want non-nil", tc.input)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseSyncPolicy(%q) error = %v", tc.input, err)
			}
			if got != tc.want {
				t.Errorf("ParseSyncPolicy(%q) = %v, want %v", tc.input, got, tc.want)
			}
			if got.String() != tc.input {
				t.Errorf("SyncPolicy.String() = %q, want %q", got.String(), tc.input)
			}
		})
	}

	if _, _, err := wal.Open(filepath.Join(t.TempDir(), "wal.log"), wal.SyncPolicy(99)); err == nil {
		t.Fatal("Open with unknown SyncPolicy error = nil, want non-nil")
	}
}

func TestConcurrentAppend(t *testing.T) {
	const (
		goroutines = 8
		iterations = 25
	)

	path := filepath.Join(t.TempDir(), "wal.log")
	log, _ := openLog(t, path, wal.SyncNever)

	errCh := make(chan error, goroutines*iterations)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if err := log.Append([]byte(fmt.Sprintf("g%d-i%d", g, i))); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("Append() error = %v", err)
	}
	mustClose(t, log)

	log, result := openLog(t, path, wal.SyncAlways)
	defer mustClose(t, log)
	if len(result.Records) != goroutines*iterations {
		t.Fatalf("replayed %d records, want %d", len(result.Records), goroutines*iterations)
	}
	seen := make(map[string]bool, len(result.Records))
	for _, rec := range result.Records {
		key := string(rec)
		if seen[key] {
			t.Errorf("duplicate record %q", key)
		}
		seen[key] = true
	}
	for g := 0; g < goroutines; g++ {
		for i := 0; i < iterations; i++ {
			key := fmt.Sprintf("g%d-i%d", g, i)
			if !seen[key] {
				t.Errorf("missing record %q", key)
			}
		}
	}
}

func openLog(t *testing.T, path string, policy wal.SyncPolicy) (*wal.Log, wal.ReplayResult) {
	t.Helper()
	log, result, err := wal.Open(path, policy)
	if err != nil {
		t.Fatalf("wal.Open(%q) error = %v", path, err)
	}
	return log, result
}

func mustAppend(t *testing.T, log *wal.Log, payload []byte) {
	t.Helper()
	if err := log.Append(payload); err != nil {
		t.Fatalf("Append(%q) error = %v", payload, err)
	}
}

func mustClose(t *testing.T, log *wal.Log) {
	t.Helper()
	if err := log.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func assertReplay(t *testing.T, result wal.ReplayResult, wantRecords []string, wantValid, wantCorruptAt, wantDiscarded int64) {
	t.Helper()
	got := make([]string, len(result.Records))
	for i, rec := range result.Records {
		got[i] = string(rec)
	}
	if len(wantRecords) == 0 {
		got = nil
	}
	if !slices.Equal(got, wantRecords) {
		t.Errorf("Records = %q, want %q", got, wantRecords)
	}
	if result.ValidBytes != wantValid {
		t.Errorf("ValidBytes = %d, want %d", result.ValidBytes, wantValid)
	}
	if result.CorruptAt != wantCorruptAt {
		t.Errorf("CorruptAt = %d, want %d", result.CorruptAt, wantCorruptAt)
	}
	if result.DiscardedBytes != wantDiscarded {
		t.Errorf("DiscardedBytes = %d, want %d", result.DiscardedBytes, wantDiscarded)
	}
}

func assertRecordOnDisk(t *testing.T, record, wantPayload []byte) {
	t.Helper()
	if len(record) != wal.HeaderSize+len(wantPayload) {
		t.Fatalf("record length = %d, want %d", len(record), wal.HeaderSize+len(wantPayload))
	}
	if got := binary.BigEndian.Uint32(record[0:4]); got != uint32(len(wantPayload)) {
		t.Errorf("length field = %d, want %d", got, len(wantPayload))
	}
	if got := binary.BigEndian.Uint32(record[4:8]); got != crc32.ChecksumIEEE(wantPayload) {
		t.Errorf("crc field = %d, want %d", got, crc32.ChecksumIEEE(wantPayload))
	}
	if !slices.Equal(record[8:], wantPayload) {
		t.Errorf("payload = %q, want %q", record[8:], wantPayload)
	}
}
