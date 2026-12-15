package api_test

import (
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"distkv/internal/api"
	"distkv/internal/store"
)

func TestMetricsFormat(t *testing.T) {
	h := api.New(store.New())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("Content-Type = %q, want metrics text content type", got)
	}
	want := strings.Join([]string{
		"# HELP distkv_http_requests_total Total HTTP requests served.",
		"# TYPE distkv_http_requests_total counter",
		"distkv_http_requests_total 1",
		"# HELP distkv_http_5xx_total Total HTTP 500 responses returned.",
		"# TYPE distkv_http_5xx_total counter",
		"distkv_http_5xx_total 0",
		"# HELP distkv_kv_bad_requests_total Total key-value requests rejected with 400 or 413.",
		"# TYPE distkv_kv_bad_requests_total counter",
		"distkv_kv_bad_requests_total 0",
		"# HELP distkv_kv_store_errors_total Total key-value requests that failed in the store.",
		"# TYPE distkv_kv_store_errors_total counter",
		"distkv_kv_store_errors_total 0",
		"# HELP distkv_kv_put_ok_total Total successful PUT /kv/{key} requests.",
		"# TYPE distkv_kv_put_ok_total counter",
		"distkv_kv_put_ok_total 0",
		"# HELP distkv_kv_get_hits_total Total GET /kv/{key} requests that found a key.",
		"# TYPE distkv_kv_get_hits_total counter",
		"distkv_kv_get_hits_total 0",
		"# HELP distkv_kv_get_misses_total Total GET /kv/{key} requests that missed.",
		"# TYPE distkv_kv_get_misses_total counter",
		"distkv_kv_get_misses_total 0",
		"# HELP distkv_kv_delete_ok_total Total successful DELETE /kv/{key} requests.",
		"# TYPE distkv_kv_delete_ok_total counter",
		"distkv_kv_delete_ok_total 0",
		"# HELP distkv_kv_delete_misses_total Total DELETE /kv/{key} requests for missing keys.",
		"# TYPE distkv_kv_delete_misses_total counter",
		"distkv_kv_delete_misses_total 0",
		"",
	}, "\n")
	if got := rec.Body.String(); got != want {
		t.Errorf("metrics body mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestMetricsCounters(t *testing.T) {
	h := api.New(store.New())
	request := func(method, target, body string) {
		t.Helper()
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
	}

	request(http.MethodPut, "/kv/alpha", "one")
	request(http.MethodGet, "/kv/alpha", "")
	request(http.MethodGet, "/kv/missing", "")
	request(http.MethodDelete, "/kv/alpha", "")
	request(http.MethodDelete, "/kv/alpha", "")
	request(http.MethodPut, "/kv/", "bad")
	request(http.MethodPost, "/kv/alpha", "")
	request(http.MethodGet, "/nope", "")

	got := scrape(t, h)
	want := map[string]uint64{
		"distkv_http_requests_total":    9,
		"distkv_http_5xx_total":         0,
		"distkv_kv_bad_requests_total":  1,
		"distkv_kv_store_errors_total":  0,
		"distkv_kv_put_ok_total":        1,
		"distkv_kv_get_hits_total":      1,
		"distkv_kv_get_misses_total":    1,
		"distkv_kv_delete_ok_total":     1,
		"distkv_kv_delete_misses_total": 1,
	}
	assertCounters(t, got, want)
}

func TestMetricsStoreErrorCounters(t *testing.T) {
	tests := []struct {
		name      string
		store     api.Store
		method    string
		wantPutOK uint64
	}{
		{
			name:   "put error",
			store:  &fakeStore{putErr: errors.New("disk failure")},
			method: http.MethodPut,
		},
		{
			name:   "delete error",
			store:  &fakeStore{deleteErr: errors.New("disk failure")},
			method: http.MethodDelete,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := api.NewWithOptions(tc.store, api.Options{Logger: log.New(io.Discard, "", 0)})
			req := httptest.NewRequest(tc.method, "/kv/alpha", strings.NewReader("value"))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", rec.Code)
			}

			got := scrape(t, h)
			want := map[string]uint64{
				"distkv_http_requests_total":    2,
				"distkv_http_5xx_total":         1,
				"distkv_kv_bad_requests_total":  0,
				"distkv_kv_store_errors_total":  1,
				"distkv_kv_put_ok_total":        tc.wantPutOK,
				"distkv_kv_get_hits_total":      0,
				"distkv_kv_get_misses_total":    0,
				"distkv_kv_delete_ok_total":     0,
				"distkv_kv_delete_misses_total": 0,
			}
			assertCounters(t, got, want)
		})
	}
}

func scrape(t *testing.T, h http.Handler) map[string]uint64 {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("scrape status = %d, want 200", rec.Code)
	}
	return parseMetrics(t, rec.Body.String())
}

func parseMetrics(t *testing.T, body string) map[string]uint64 {
	t.Helper()
	values := make(map[string]uint64)
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("malformed metric line %q", line)
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			t.Fatalf("metric %q value %q is not uint64: %v", fields[0], fields[1], err)
		}
		values[fields[0]] = value
	}
	return values
}

func assertCounters(t *testing.T, got, want map[string]uint64) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("got %d metrics, want %d: %v", len(got), len(want), got)
	}
	for name, wantValue := range want {
		if gotValue, ok := got[name]; !ok {
			t.Errorf("missing metric %s", name)
		} else if gotValue != wantValue {
			t.Errorf("%s = %d, want %d", name, gotValue, wantValue)
		}
	}
}
