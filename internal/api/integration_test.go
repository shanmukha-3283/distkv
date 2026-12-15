package api_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"distkv/internal/api"
	"distkv/internal/store"
	"distkv/internal/wal"
)

func TestHTTPClientRawValues(t *testing.T) {
	ts := httptest.NewServer(api.New(store.New()))
	defer ts.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	do := func(method, target string, body io.Reader) (*http.Response, []byte) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, method, target, body)
		if err != nil {
			t.Fatalf("NewRequest(%s %s) error = %v", method, target, err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s error = %v", method, target, err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll(%s %s) error = %v", method, target, err)
		}
		return resp, data
	}

	resp, body := do(http.MethodPut, ts.URL+"/kv/empty", nil)
	if resp.StatusCode != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("PUT empty = (%d, %q), want (204, empty)", resp.StatusCode, body)
	}
	resp, body = do(http.MethodGet, ts.URL+"/kv/empty", nil)
	if resp.StatusCode != http.StatusOK || len(body) != 0 {
		t.Fatalf("GET empty = (%d, %q), want (200, empty)", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("GET Content-Type = %q, want application/octet-stream", got)
	}

	raw := []byte{0x00, 0xff, 0xfe, 'a', '\n'}
	resp, _ = do(http.MethodPut, ts.URL+"/kv/raw", strings.NewReader(string(raw)))
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT raw status = %d, want 204", resp.StatusCode)
	}
	resp, body = do(http.MethodGet, ts.URL+"/kv/raw", nil)
	if resp.StatusCode != http.StatusOK || string(body) != string(raw) {
		t.Fatalf("GET raw = (%d, %q), want (200, %q)", resp.StatusCode, body, raw)
	}

	resp, _ = do(http.MethodDelete, ts.URL+"/kv/raw", nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE raw status = %d, want 204", resp.StatusCode)
	}
	resp, _ = do(http.MethodGet, ts.URL+"/kv/raw", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET deleted status = %d, want 404", resp.StatusCode)
	}
}

func TestHTTPWritePersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := store.Open(dir, store.Options{SyncPolicy: wal.SyncAlways})
	if err != nil {
		t.Fatalf("store.Open() error = %v", err)
	}
	defer s.Close()
	ts := httptest.NewServer(api.New(s))
	defer ts.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, ts.URL+"/kv/persisted", strings.NewReader("value"))
	if err != nil {
		cancel()
		t.Fatalf("NewRequest() error = %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("PUT error = %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	cancel()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT status = %d, want 204", resp.StatusCode)
	}

	ts.Close()
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("reopen store.Open() error = %v", err)
	}
	defer reopened.Close()
	if got, ok := reopened.Get("persisted"); !ok || got != "value" {
		t.Errorf("Get(persisted) after reopen = (%q, %v), want (value, true)", got, ok)
	}
}

func TestConcurrentHTTPRequestsAndScrapes(t *testing.T) {
	ts := httptest.NewServer(api.New(store.New()))
	defer ts.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	const (
		workers    = 4
		iterations = 15
		scrapes    = 20
	)

	request := func(method, target string, body io.Reader) (int, []byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, method, target, body)
		if err != nil {
			return 0, nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		return resp.StatusCode, data, err
	}

	start := make(chan struct{})
	errCh := make(chan error, workers+1)
	var wg sync.WaitGroup

	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("key-%d-%d", g, i)
				value := fmt.Sprintf("value-%d-%d", g, i)
				status, _, err := request(http.MethodPut, ts.URL+"/kv/"+key, strings.NewReader(value))
				if err != nil || status != http.StatusNoContent {
					errCh <- fmt.Errorf("PUT %s = (%d, %v)", key, status, err)
					return
				}
				status, body, err := request(http.MethodGet, ts.URL+"/kv/"+key, nil)
				if err != nil || status != http.StatusOK || string(body) != value {
					errCh <- fmt.Errorf("GET %s = (%d, %q, %v)", key, status, body, err)
					return
				}
				status, _, err = request(http.MethodDelete, ts.URL+"/kv/"+key, nil)
				if err != nil || status != http.StatusNoContent {
					errCh <- fmt.Errorf("DELETE %s = (%d, %v)", key, status, err)
					return
				}
				status, _, err = request(http.MethodGet, ts.URL+"/kv/"+key, nil)
				if err != nil || status != http.StatusNotFound {
					errCh <- fmt.Errorf("GET deleted %s = (%d, %v)", key, status, err)
					return
				}
			}
		}(g)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < scrapes; i++ {
			status, body, err := request(http.MethodGet, ts.URL+"/metrics", nil)
			if err != nil || status != http.StatusOK || !strings.Contains(string(body), "distkv_http_requests_total") {
				errCh <- fmt.Errorf("scrape %d = (%d, %v)", i, status, err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}

	status, body, err := request(http.MethodGet, ts.URL+"/metrics", nil)
	if err != nil || status != http.StatusOK {
		t.Fatalf("final scrape = (%d, %v)", status, err)
	}
	counters := parseMetrics(t, string(body))
	want := map[string]uint64{
		"distkv_http_requests_total":    workers*iterations*4 + scrapes + 1,
		"distkv_http_5xx_total":         0,
		"distkv_kv_bad_requests_total":  0,
		"distkv_kv_store_errors_total":  0,
		"distkv_kv_put_ok_total":        workers * iterations,
		"distkv_kv_get_hits_total":      workers * iterations,
		"distkv_kv_get_misses_total":    workers * iterations,
		"distkv_kv_delete_ok_total":     workers * iterations,
		"distkv_kv_delete_misses_total": 0,
	}
	assertCounters(t, counters, want)
}
