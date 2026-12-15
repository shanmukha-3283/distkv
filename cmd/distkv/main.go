// Command distkv is the distkv node binary.
//
// At milestone M2 it parses flags, opens and replays the durable store, and
// exits. The HTTP API and serving loop arrive in M3.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"distkv/internal/store"
	"distkv/internal/wal"
)

const banner = "distkv: storage opened (M2), node not implemented yet"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("distkv", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dataDir := flags.String("data-dir", "data", "directory for the WAL and snapshot")
	fsync := flags.String("fsync", "always", "fsync policy: always or never")

	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "distkv: unexpected arguments: %v\n", flags.Args())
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
	if err := s.Close(); err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		return 1
	}

	if _, err := fmt.Fprintln(stdout, banner); err != nil {
		return 1
	}
	return 0
}
