package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distkv/internal/store"
	"distkv/internal/wal"
)

func TestRunServesHTTPAndShutsDown(t *testing.T) {
	dir := t.TempDir()
	addr, cancel, done, out, errOut := startRun(t, serverArgs(dir))

	client := &http.Client{Timeout: 5 * time.Second}
	ctx, reqCancel := context.WithTimeout(context.Background(), 5*time.Second)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://"+addr+"/kv/alpha", strings.NewReader("one"))
	if err != nil {
		reqCancel()
		cancel()
		t.Fatalf("NewRequest() error = %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		reqCancel()
		cancel()
		t.Fatalf("PUT error = %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	reqCancel()
	if resp.StatusCode != http.StatusNoContent {
		cancel()
		t.Fatalf("PUT status = %d, want 204", resp.StatusCode)
	}

	cancel()
	if code := waitRun(t, done); code != 0 {
		t.Fatalf("run() exit code = %d, want 0; stderr = %q", code, errOut.String())
	}
	if got := out.String(); !strings.Contains(got, "distkv: listening on "+addr) {
		t.Errorf("stdout = %q, want listening line with %s", got, addr)
	}
	if got := errOut.String(); got != "" {
		t.Errorf("stderr = %q, want empty", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal.log")); err != nil {
		t.Errorf("wal.log after run error = %v", err)
	}

	s, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("reopen store.Open() error = %v", err)
	}
	defer s.Close()
	if got, ok := s.Get("alpha"); !ok || got != "one" {
		t.Errorf("Get(alpha) after shutdown = (%q, %v), want (one, true)", got, ok)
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

	addr, cancel, done, out, errOut := startRun(t, serverArgs(dir))
	client := &http.Client{Timeout: 5 * time.Second}
	ctx, reqCancel := context.WithTimeout(context.Background(), 5*time.Second)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/kv/alpha", nil)
	if err != nil {
		reqCancel()
		cancel()
		t.Fatalf("NewRequest() error = %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		reqCancel()
		cancel()
		t.Fatalf("GET error = %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	reqCancel()
	if err != nil {
		cancel()
		t.Fatalf("ReadAll() error = %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "one" {
		cancel()
		t.Fatalf("GET = (%d, %q), want (200, %q)", resp.StatusCode, body, "one")
	}

	cancel()
	if code := waitRun(t, done); code != 0 {
		t.Fatalf("run() exit code = %d, want 0; stderr = %q", code, errOut.String())
	}
	if got := out.String(); !strings.Contains(got, "distkv: listening on "+addr) {
		t.Errorf("stdout = %q, want listening line", got)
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
			name:     "invalid max value bytes",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--max-value-bytes", "0"} },
			wantCode: 2,
			wantErr:  "max-value-bytes must be positive",
		},
		{
			name:     "unknown flag",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--nope"} },
			wantCode: 2,
			wantErr:  "flag provided but not defined",
		},
		{
			name:     "peers without id",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--peers", "n2=127.0.0.1:8082"} },
			wantCode: 2,
			wantErr:  "--id is required in cluster mode",
		},
		{
			name:     "invalid peers entry",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--id", "n1", "--peers", "bad-peer"} },
			wantCode: 2,
			wantErr:  "invalid peer",
		},
		{
			name:     "n exceeds cluster node count",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--id", "n1", "--n", "3"} },
			wantCode: 2,
			wantErr:  "exceeds cluster node count",
		},
		{
			name:     "w exceeds n",
			args:     func(dir string) []string { return []string{"--data-dir", dir, "--n", "3", "--w", "4"} },
			wantCode: 2,
			wantErr:  "invalid quorum parameters",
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
			code := run(context.Background(), tc.args(dir), &out, &errOut)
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

func TestRunListenFailureClosesStore(t *testing.T) {
	dir := t.TempDir()
	var out, errOut bytes.Buffer
	listenErr := errors.New("bind failed")
	code := runWith(context.Background(), serverArgs(dir), &out, &errOut, func(network, address string) (net.Listener, error) {
		return nil, listenErr
	})

	if code != 1 {
		t.Fatalf("runWith() exit code = %d, want 1", code)
	}
	if !strings.Contains(errOut.String(), "bind failed") {
		t.Errorf("stderr = %q, want bind failure", errOut.String())
	}
	if out.Len() != 0 {
		t.Errorf("stdout = %q, want empty on listen failure", out.String())
	}
	s, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("store.Open() after listen failure error = %v", err)
	}
	_ = s.Close()
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestRunServeFailure(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var out, errOut bytes.Buffer
	lnCh := make(chan net.Listener, 1)
	done := make(chan int, 1)
	listen := func(network, address string) (net.Listener, error) {
		ln, err := net.Listen(network, address)
		if err == nil {
			lnCh <- ln
		}
		return ln, err
	}
	go func() {
		done <- runWith(ctx, serverArgs(dir), &out, &errOut, listen)
	}()

	var ln net.Listener
	select {
	case ln = <-lnCh:
	case code := <-done:
		t.Fatalf("runWith() exited before listening with code %d; stderr = %q", code, errOut.String())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for listener")
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + ln.Addr().String() + "/health")
	if err != nil {
		t.Fatalf("GET /health error = %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", resp.StatusCode)
	}

	if err := ln.Close(); err != nil {
		t.Fatalf("listener Close() error = %v", err)
	}
	if code := waitRun(t, done); code != 1 {
		t.Fatalf("runWith() exit code = %d, want 1; stderr = %q", code, errOut.String())
	}
	if !strings.Contains(errOut.String(), "serve:") {
		t.Errorf("stderr = %q, want serve error", errOut.String())
	}
}

type closeFunc func() error

func (f closeFunc) Close() error {
	return f()
}

func TestCloseWithTimeout(t *testing.T) {
	block := make(chan struct{})
	err := closeWithTimeout("store", closeFunc(func() error {
		<-block
		return nil
	}), 20*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("closeWithTimeout() error = %v, want timeout", err)
	}
	close(block)

	closeErr := errors.New("close failed")
	err = closeWithTimeout("store", closeFunc(func() error { return closeErr }), time.Second)
	if !errors.Is(err, closeErr) {
		t.Errorf("closeWithTimeout() error = %v, want error wrapping %v", err, closeErr)
	}
}

func TestIsLoopbackAddr(t *testing.T) {
	if !isLoopbackAddr(&net.TCPAddr{IP: net.ParseIP("127.0.0.1")}) {
		t.Error("127.0.0.1 reported as non-loopback")
	}
	if isLoopbackAddr(&net.TCPAddr{IP: net.IPv4zero}) {
		t.Error("0.0.0.0 reported as loopback")
	}
}

func TestRunReturnsNonZeroOnWriteError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	defer ln.Close()

	var errOut bytes.Buffer
	code := runWith(context.Background(), serverArgs(t.TempDir()), failingWriter{}, &errOut, func(network, address string) (net.Listener, error) {
		return ln, nil
	})
	if code == 0 {
		t.Fatal("runWith() exit code = 0, want nonzero")
	}
	if !strings.Contains(errOut.String(), "write listening banner") {
		t.Errorf("stderr = %q, want banner write error", errOut.String())
	}
}

func serverArgs(dir string) []string {
	return []string{"--addr", "127.0.0.1:0", "--data-dir", dir}
}

func startRun(t *testing.T, args []string) (addr string, cancel context.CancelFunc, done <-chan int, out, errOut *bytes.Buffer) {
	t.Helper()
	addrCh := make(chan string, 1)
	listen := func(network, address string) (net.Listener, error) {
		ln, err := net.Listen(network, address)
		if err != nil {
			return nil, err
		}
		addrCh <- ln.Addr().String()
		return ln, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	out = &bytes.Buffer{}
	errOut = &bytes.Buffer{}
	doneCh := make(chan int, 1)
	go func() {
		doneCh <- runWith(ctx, args, out, errOut, listen)
	}()

	select {
	case addr = <-addrCh:
	case code := <-doneCh:
		cancel()
		t.Fatalf("runWith() exited before listening with code %d; stderr = %q", code, errOut.String())
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for listener")
	}
	return addr, cancel, doneCh, out, errOut
}

func waitRun(t *testing.T, done <-chan int) int {
	t.Helper()
	select {
	case code := <-done:
		return code
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runWith() to exit")
		return 0
	}
}
