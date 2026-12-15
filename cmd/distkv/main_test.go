package main

import (
	"bytes"
	"errors"
	"testing"
)

const wantBanner = "distkv: scaffold (M0), node not implemented yet\n"

func TestRunPrintsScaffoldBanner(t *testing.T) {
	var out bytes.Buffer

	if code := run(&out); code != 0 {
		t.Fatalf("run() exit code = %d, want 0", code)
	}

	if got := out.String(); got != wantBanner {
		t.Fatalf("run() output = %q, want %q", got, wantBanner)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestRunReturnsNonZeroOnWriteError(t *testing.T) {
	if code := run(failingWriter{}); code == 0 {
		t.Fatal("run() exit code = 0, want nonzero")
	}
}
