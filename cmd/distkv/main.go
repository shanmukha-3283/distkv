// Command distkv is a single-node key-value store with a durable WAL and
// snapshot and an HTTP API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"distkv/internal/api"
	"distkv/internal/store"
	"distkv/internal/wal"
)

const defaultAddr = "127.0.0.1:8080"

var shutdownTimeout = 5 * time.Second

type listenFunc func(network, address string) (net.Listener, error)

func main() {
	ctx, stop := signalContext()
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// signalContext cancels on the first SIGINT/SIGTERM. Once a signal arrives it
// restores default handling so a second signal can terminate a stuck process.
func signalContext() (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	var once sync.Once
	stop := func() {
		once.Do(func() {
			close(done)
			signal.Stop(sigCh)
			cancel()
		})
	}
	go func() {
		select {
		case <-sigCh:
			signal.Stop(sigCh)
			cancel()
		case <-done:
		}
	}()
	return ctx, stop
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runWith(ctx, args, stdout, stderr, net.Listen)
}

func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, listen listenFunc) int {
	flags := flag.NewFlagSet("distkv", flag.ContinueOnError)
	flags.SetOutput(stderr)
	addr := flags.String("addr", defaultAddr, "HTTP listen address")
	dataDir := flags.String("data-dir", "data", "directory for the WAL and snapshot")
	fsync := flags.String("fsync", "always", "fsync policy: always or never")
	maxValueBytes := flags.Int64("max-value-bytes", api.DefaultMaxValueBytes, "maximum PUT request body size in bytes")

	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "distkv: unexpected arguments: %v\n", flags.Args())
		return 2
	}
	if *maxValueBytes <= 0 {
		fmt.Fprintln(stderr, "distkv: max-value-bytes must be positive")
		return 2
	}

	policy, err := wal.ParseSyncPolicy(*fsync)
	if err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		return 2
	}

	s, err := store.Open(*dataDir, store.Options{SyncPolicy: policy})
	if err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		return 1
	}
	replay := s.ReplayResult()
	if replay.WALCorruptAt >= 0 {
		fmt.Fprintf(stderr, "distkv: warning: discarded %d byte(s) of corrupt WAL tail at offset %d\n", replay.WALDiscardedBytes, replay.WALCorruptAt)
	}

	ln, err := listen("tcp", *addr)
	if err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		if closeErr := s.Close(); closeErr != nil {
			fmt.Fprintln(stderr, "distkv:", closeErr)
		}
		return 1
	}
	if _, err := fmt.Fprintf(stdout, "distkv: listening on %s\n", ln.Addr()); err != nil {
		if closeErr := ln.Close(); closeErr != nil {
			fmt.Fprintln(stderr, "distkv: close listener:", closeErr)
		}
		fmt.Fprintln(stderr, "distkv: write listening banner:", err)
		if closeErr := s.Close(); closeErr != nil {
			fmt.Fprintln(stderr, "distkv:", closeErr)
		}
		return 1
	}
	if !isLoopbackAddr(ln.Addr()) {
		fmt.Fprintf(stderr, "distkv: warning: listening on non-loopback address %s\n", ln.Addr())
	}

	srv := &http.Server{
		Handler:           api.NewWithOptions(s, api.Options{MaxValueBytes: *maxValueBytes}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	var runErr error
	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve: %w", err)
		}
		if closeErr := srv.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
			runErr = errors.Join(runErr, fmt.Errorf("close server: %w", closeErr))
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		err := srv.Shutdown(shutdownCtx)
		cancel()
		if err != nil {
			runErr = fmt.Errorf("shutdown: %w", err)
			if closeErr := srv.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
				runErr = errors.Join(runErr, fmt.Errorf("force close server: %w", closeErr))
			}
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = errors.Join(runErr, fmt.Errorf("serve: %w", err))
		}
	}

	if closeErr := closeWithTimeout(s, shutdownTimeout); closeErr != nil {
		runErr = errors.Join(runErr, closeErr)
	}
	if runErr != nil {
		fmt.Fprintln(stderr, "distkv:", runErr)
		return 1
	}
	return 0
}

type closer interface {
	Close() error
}

// closeWithTimeout bounds cleanup of the store. A handler stuck in a slow WAL
// sync can hold the store's writer mutex, so this prevents shutdown from
// hanging forever even if the HTTP drain already timed out.
func closeWithTimeout(c closer, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		done <- c.Close()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("close store: %w", err)
		}
		return nil
	case <-timer.C:
		return fmt.Errorf("close store: timed out after %s", timeout)
	}
}

func isLoopbackAddr(addr net.Addr) bool {
	tcpAddr, ok := addr.(*net.TCPAddr)
	return ok && tcpAddr.IP.IsLoopback()
}
