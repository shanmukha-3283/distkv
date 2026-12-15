package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"distkv/internal/store"
	"distkv/internal/wal"
)

const wantBanner = "distkv: storage opened (M2), node not implemented yet\n"

func TestRunOpensStore(t *testing.T) {
	dir := t.TempDir()
	var out, errOut bytes.Buffer

	code := run([]string{"--data-dir", dir, "--fsync", "never"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("run() exit code = %d, want 0; stderr = %q", code, errOut.String())
	}
	if got := out.String(); got != wantBanner {
		t.Errorf("stdout = %q, want %q", got, wantBanner)
	}
	if got := errOut.String(); got != "" {
		t.Errorf("stderr = %q, want empty", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal.log")); err != nil {
		t.Errorf("wal.log after run() error = %v", err)
	}
}

func TestRunReplaysExistingStoreAndRepairsTail(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	s, err := store.Open(dir, store.Options{SyncPolicy: wal.SyncAlways})
	if err != nil {
		t.Fatalf("store.Open() error = %v", err)
	}
	if err := s.Put("alpha", "one"); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	info, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("Stat(wal.log) error = %v", err)
	}
	validSize := info.Size()
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile(wal.log) error = %v", err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 4, 1}); err != nil {
		t.Fatalf("Write(torn tail) error = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(wal.log) error = %v", err)
	}

	var out, errOut bytes.Buffer
	if code := run([]string{"--data-dir", dir}, &out, &errOut); code != 0 {
		t.Fatalf("run() exit code = %d, want 0; stderr = %q", code, errOut.String())
	}
	if got := out.String(); got != wantBanner {
		t.Errorf("stdout = %q, want %q", got, wantBanner)
	}
	if !strings.Contains(errOut.String(), "warning: discarded") {
		t.Errorf("stderr = %q, want WAL repair warning", errOut.String())
	}
	info, err = os.Stat(walPath)
	if err != nil {
		t.Fatalf("Stat(wal.log) after run error = %v", err)
	}
	if info.Size() != validSize {
		t.Errorf("wal.log size after run = %d, want %d", info.Size(), validSize)
	}

	s, err = store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("reopen store.Open() error = %v", err)
	}
	defer s.Close()
	if got, ok := s.Get("alpha"); !ok || got != "one" {
		t.Errorf("Get(alpha) after run = (%q, %v), want (one, true)", got, ok)
	}
}

func TestRunFlagErrors(t *testing.T) {
	tests := []struct {
		name     string
		args     func(dir string) []string
		wantCode int
		wantErr  string
	}{
		{
			name:     "invalid fsync policy",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--fsync", "sometimes"} },
			wantCode: 2,
			wantErr:  "unknown fsync policy",
		},
		{
			name:     "unknown flag",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--nope"} },
			wantCode: 2,
			wantErr:  "flag provided but not defined",
		},
		{
			name:     "unexpected argument",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "extra"} },
			wantCode: 2,
			wantErr:  "unexpected arguments",
		},
		{
			name:     "cannot create data directory",
			args:     func(dir string) []string { return []string{"--data-dir", filepath.Join(dir, "blocker", "sub")} },
			wantCode: 1,
			wantErr:  "store:",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.wantCode == 1 {
				if err := os.WriteFile(filepath.Join(dir, "blocker"), []byte("file"), 0o644); err != nil {
					t.Fatalf("WriteFile(blocker) error = %v", err)
				}
			}

			var out, errOut bytes.Buffer
			code := run(tc.args(dir), &out, &errOut)
			if code != tc.wantCode {
				t.Errorf("run() exit code = %d, want %d; stderr = %q", code, tc.wantCode, errOut.String())
			}
			if !strings.Contains(errOut.String(), tc.wantErr) {
				t.Errorf("stderr = %q, want substring %q", errOut.String(), tc.wantErr)
			}
			if out.Len() != 0 {
				t.Errorf("stdout = %q, want empty on error", out.String())
			}
		})
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestRunReturnsNonZeroOnWriteError(t *testing.T) {
	var errOut bytes.Buffer
	if code := run([]string{"--data-dir", t.TempDir()}, failingWriter{}, &errOut); code == 0 {
		t.Fatal("run() exit code = 0, want nonzero")
	}
}
