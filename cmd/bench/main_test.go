package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distkv/internal/api"
	"distkv/internal/store"
)

func TestPercentileAndStats(t *testing.T) {
	if got := computeStats(nil); got.Count != 0 {
		t.Fatalf("computeStats(nil).Count = %d, want 0", got.Count)
	}
	if got := percentile(nil, 0.5); got != 0 {
		t.Fatalf("percentile(nil) = %v, want 0", got)
	}

	// Unsorted 1..100 ms.
	samples := make([]time.Duration, 100)
	for i := 0; i < 100; i++ {
		samples[i] = time.Duration(100-i) * time.Millisecond
	}
	st := computeStats(samples)
	if st.Count != 100 {
		t.Fatalf("Count = %d, want 100", st.Count)
	}
	if st.Min != time.Millisecond || st.Max != 100*time.Millisecond {
		t.Fatalf("Min/Max = (%v, %v), want (1ms, 100ms)", st.Min, st.Max)
	}
	if st.P50 != 50*time.Millisecond || st.P95 != 95*time.Millisecond || st.P99 != 99*time.Millisecond {
		t.Fatalf("percentiles = (p50=%v p95=%v p99=%v), want (50ms, 95ms, 99ms)", st.P50, st.P95, st.P99)
	}
	if st.Mean != 50500*time.Microsecond {
		t.Fatalf("Mean = %v, want 50.5ms", st.Mean)
	}
}

func TestParseFlagsValidation(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "unexpected arg", args: []string{"extra"}},
		{name: "negative nodes", args: []string{"--nodes", "-1"}},
		{name: "urls and nodes together", args: []string{"--nodes", "3", "--urls", "http://127.0.0.1:8080"}},
		{name: "zero requests", args: []string{"--requests", "0"}},
		{name: "zero concurrency", args: []string{"--concurrency", "0"}},
		{name: "invalid read ratio", args: []string{"--read-ratio", "1.5"}},
		{name: "invalid fsync", args: []string{"--fsync", "bad"}},
		{name: "n exceeds nodes", args: []string{"--nodes", "2", "--n", "3"}},
		{name: "recovery needs 3 nodes", args: []string{"--nodes", "1", "--measure-recovery"}},
		{name: "empty url", args: []string{"--urls", "http://127.0.0.1:8080,"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var errOut bytes.Buffer
			if _, code := parseFlags(tc.args, &errOut); code != 2 {
				t.Fatalf("parseFlags(%v) code = %d, want 2; stderr=%q", tc.args, code, errOut.String())
			}
		})
	}
}

func TestRunAgainstTestServer(t *testing.T) {
	srv := httptest.NewServer(api.New(store.New()))
	defer srv.Close()

	var out, errOut bytes.Buffer
	code := run(context.Background(), []string{
		"--urls", srv.URL,
		"--requests", "40",
		"--concurrency", "4",
		"--keys", "10",
		"--read-ratio", "0.5",
		"--value-bytes", "64",
	}, &out, &errOut)

	if code != 0 {
		t.Fatalf("run() exit code = %d, want 0; stderr=%q", code, errOut.String())
	}
	got := out.String()
	for _, want := range []string{"distkv bench:", "succeeded:  40 / 40 (failed=0)", "throughput:", "p50=", "p95=", "p99=", "put ", "get "} {
		if !strings.Contains(got, want) {
			t.Errorf("output missing %q:\n%s", want, got)
		}
	}

	// Verify failed requests return nonzero exit code.
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer badSrv.Close()
	out.Reset()
	errOut.Reset()
	if code := run(context.Background(), []string{"--urls", badSrv.URL, "--requests", "5", "--concurrency", "1", "--read-ratio", "0"}, &out, &errOut); code != 1 {
		t.Fatalf("run() against 503 server code = %d, want 1", code)
	}
}
