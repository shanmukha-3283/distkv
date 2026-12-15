package api_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"distkv/internal/api"
	"distkv/internal/store"
)

func TestRoutesAndMethodHandling(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantType   string
		wantAllow  string
		wantError  string
	}{
		{
			name:       "health",
			method:     http.MethodGet,
			path:       "/health",
			wantStatus: http.StatusOK,
			wantType:   "application/json",
		},
		{
			name:       "health wrong method",
			method:     http.MethodPost,
			path:       "/health",
			wantStatus: http.StatusMethodNotAllowed,
			wantType:   "application/json",
			wantAllow:  "GET",
			wantError:  "method not allowed",
		},
		{
			name:       "health head rejected",
			method:     http.MethodHead,
			path:       "/health",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET",
		},
		{
			name:       "metrics",
			method:     http.MethodGet,
			path:       "/metrics",
			wantStatus: http.StatusOK,
			wantType:   "text/plain; version=0.0.4; charset=utf-8",
		},
		{
			name:       "metrics wrong method",
			method:     http.MethodDelete,
			path:       "/metrics",
			wantStatus: http.StatusMethodNotAllowed,
			wantType:   "application/json",
			wantAllow:  "GET",
			wantError:  "method not allowed",
		},
		{
			name:       "metrics head rejected",
			method:     http.MethodHead,
			path:       "/metrics",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET",
		},
		{
			name:       "empty key",
			method:     http.MethodPut,
			path:       "/kv/",
			wantStatus: http.StatusBadRequest,
			wantType:   "application/json",
			wantError:  "key must not be empty",
		},
		{
			name:       "empty key get",
			method:     http.MethodGet,
			path:       "/kv/",
			wantStatus: http.StatusBadRequest,
			wantType:   "application/json",
			wantError:  "key must not be empty",
		},
		{
			name:       "empty key wrong method",
			method:     http.MethodPost,
			path:       "/kv/",
			wantStatus: http.StatusMethodNotAllowed,
			wantType:   "application/json",
			wantAllow:  "GET, PUT, DELETE",
			wantError:  "method not allowed",
		},
		{
			name:       "empty key head rejected",
			method:     http.MethodHead,
			path:       "/kv/",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET, PUT, DELETE",
		},
		{
			name:       "kv wrong method",
			method:     http.MethodPost,
			path:       "/kv/alpha",
			wantStatus: http.StatusMethodNotAllowed,
			wantType:   "application/json",
			wantAllow:  "GET, PUT, DELETE",
			wantError:  "method not allowed",
		},
		{
			name:       "kv head rejected",
			method:     http.MethodHead,
			path:       "/kv/alpha",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET, PUT, DELETE",
		},
		{
			name:       "missing get",
			method:     http.MethodGet,
			path:       "/kv/missing",
			wantStatus: http.StatusNotFound,
			wantType:   "application/json",
			wantError:  "key not found",
		},
		{
			name:       "missing delete",
			method:     http.MethodDelete,
			path:       "/kv/missing",
			wantStatus: http.StatusNotFound,
			wantType:   "application/json",
			wantError:  "key not found",
		},
		{
			name:       "unknown path",
			method:     http.MethodGet,
			path:       "/nope",
			wantStatus: http.StatusNotFound,
			wantType:   "application/json",
			wantError:  "not found",
		},
		{
			name:       "kv without key",
			method:     http.MethodGet,
			path:       "/kv",
			wantStatus: http.StatusNotFound,
			wantType:   "application/json",
			wantError:  "not found",
		},
		{
			name:       "kv extra segment",
			method:     http.MethodGet,
			path:       "/kv/a/b",
			wantStatus: http.StatusNotFound,
			wantType:   "application/json",
			wantError:  "not found",
		},
		{
			name:       "health trailing slash",
			method:     http.MethodGet,
			path:       "/health/",
			wantStatus: http.StatusNotFound,
			wantType:   "application/json",
			wantError:  "not found",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := api.New(store.New())
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Errorf("status = %d, want %d; body = %q", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantType != "" {
				if got := rec.Header().Get("Content-Type"); got != tc.wantType {
					t.Errorf("Content-Type = %q, want %q", got, tc.wantType)
				}
			}
			if got := rec.Header().Get("Allow"); got != tc.wantAllow {
				t.Errorf("Allow = %q, want %q", got, tc.wantAllow)
			}
			if tc.wantError != "" && tc.method != http.MethodHead {
				assertErrorBody(t, rec.Body.Bytes(), tc.wantError)
			}
		})
	}
}

func TestHealthBody(t *testing.T) {
	h := api.New(store.New())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Body.String(); got != "{\"status\":\"ok\"}\n" {
		t.Errorf("body = %q, want health JSON", got)
	}
}

func TestKVOperations(t *testing.T) {
	s := store.New()
	h := api.New(s)

	do := func(method, target string, body io.Reader) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, target, body)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	rec := do(http.MethodGet, "/kv/alpha", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET missing status = %d, want 404", rec.Code)
	}
	assertErrorBody(t, rec.Body.Bytes(), "key not found")

	rec = do(http.MethodPut, "/kv/alpha", strings.NewReader("one"))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("PUT status = %d, want 204; body = %q", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Errorf("PUT body = %q, want empty", rec.Body.String())
	}

	rec = do(http.MethodGet, "/kv/alpha", nil)
	if rec.Code != http.StatusOK || rec.Body.String() != "one" {
		t.Fatalf("GET = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "one")
	}
	if got := rec.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("GET Content-Type = %q, want application/octet-stream", got)
	}

	if rec := do(http.MethodPut, "/kv/alpha", strings.NewReader("two")); rec.Code != http.StatusNoContent {
		t.Fatalf("overwrite PUT status = %d, want 204", rec.Code)
	}
	if rec := do(http.MethodGet, "/kv/alpha", nil); rec.Body.String() != "two" {
		t.Fatalf("GET after overwrite = %q, want %q", rec.Body.String(), "two")
	}

	if rec := do(http.MethodPut, "/kv/empty", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT empty value status = %d, want 204", rec.Code)
	}
	rec = do(http.MethodGet, "/kv/empty", nil)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("GET empty value = (%d, %q), want (200, empty)", rec.Code, rec.Body.String())
	}

	binaryValue := "\x00\xffbinary\nvalue"
	rec = do(http.MethodPut, "/kv/binary", strings.NewReader(binaryValue))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("PUT binary status = %d, want 204", rec.Code)
	}
	rec = do(http.MethodGet, "/kv/binary", nil)
	if rec.Code != http.StatusOK || rec.Body.String() != binaryValue {
		t.Fatalf("GET binary = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), binaryValue)
	}

	if rec := do(http.MethodPut, "/kv/"+url.PathEscape("key with space"), strings.NewReader("spaced")); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT escaped key status = %d, want 204", rec.Code)
	}
	if rec := do(http.MethodGet, "/kv/"+url.PathEscape("key with space"), nil); rec.Code != http.StatusOK || rec.Body.String() != "spaced" {
		t.Fatalf("GET escaped key = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "spaced")
	}
	if got, ok := s.Get("key with space"); !ok || got != "spaced" {
		t.Errorf("store Get(decoded key) = (%q, %v), want (spaced, true)", got, ok)
	}

	if rec := do(http.MethodPut, "/kv/"+url.PathEscape("a/b"), strings.NewReader("nested")); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT escaped slash key status = %d, want 204", rec.Code)
	}
	if got, ok := s.Get("a/b"); !ok || got != "nested" {
		t.Errorf("store Get(a/b) = (%q, %v), want (nested, true)", got, ok)
	}
	// A key that is exactly "/" cannot be represented as /kv/{key}: /kv/%2F
	// is treated as the empty-key route. This pins the documented limitation.
	if rec := do(http.MethodGet, "/kv/%2F", nil); rec.Code != http.StatusBadRequest {
		t.Errorf("GET /kv/%%2F status = %d, want 400", rec.Code)
	}

	if rec := do(http.MethodGet, "/kv/alpha?ignored=1", nil); rec.Code != http.StatusOK || rec.Body.String() != "two" {
		t.Fatalf("GET with query = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "two")
	}

	if rec := do(http.MethodDelete, "/kv/alpha", nil); rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("DELETE = (%d, %q), want (204, empty)", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/kv/alpha", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("GET after DELETE status = %d, want 404", rec.Code)
	}
	if rec := do(http.MethodDelete, "/kv/alpha", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("second DELETE status = %d, want 404", rec.Code)
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) {
	return 0, errors.New("read failed")
}

func TestPutBodyReadError(t *testing.T) {
	s := store.New()
	h := api.New(s)
	req := httptest.NewRequest(http.MethodPut, "/kv/alpha", errorReader{})
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body = %q", rec.Code, rec.Body.String())
	}
	assertErrorBody(t, rec.Body.Bytes(), "failed to read request body")
	if _, ok := s.Get("alpha"); ok {
		t.Error("failed PUT stored a value")
	}
	got := scrape(t, h)
	if got["distkv_kv_bad_requests_total"] != 1 {
		t.Errorf("kv_bad_requests_total = %d, want 1", got["distkv_kv_bad_requests_total"])
	}
	if got["distkv_http_requests_total"] != 2 {
		t.Errorf("http_requests_total = %d, want 2", got["distkv_http_requests_total"])
	}
}

func TestPutBodyLimit(t *testing.T) {
	s := store.New()
	discard := log.New(io.Discard, "", 0)
	h := api.NewWithOptions(s, api.Options{MaxValueBytes: 4, Logger: discard})

	do := func(target, body string) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, target, strings.NewReader(body)))
		return rec
	}

	if rec := do("/kv/alpha", "four"); rec.Code != http.StatusNoContent {
		t.Fatalf("PUT at limit status = %d, want 204", rec.Code)
	}
	rec := do("/kv/alpha", "large")
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("PUT over limit status = %d, want 413", rec.Code)
	}
	assertErrorBody(t, rec.Body.Bytes(), "request body too large")
	if got, ok := s.Get("alpha"); !ok || got != "four" {
		t.Errorf("Get(alpha) after rejected PUT = (%q, %v), want (four, true)", got, ok)
	}
	got := scrape(t, h)
	if got["distkv_kv_bad_requests_total"] != 1 {
		t.Errorf("kv_bad_requests_total = %d, want 1", got["distkv_kv_bad_requests_total"])
	}
	if got["distkv_kv_put_ok_total"] != 1 {
		t.Errorf("kv_put_ok_total = %d, want 1", got["distkv_kv_put_ok_total"])
	}
}

type fakeStore struct {
	putErr    error
	deleteErr error
}

func (f *fakeStore) Put(key, value string) error {
	return f.putErr
}

func (f *fakeStore) Get(key string) (string, bool) {
	return "", false
}

func (f *fakeStore) Delete(key string) (bool, error) {
	return false, f.deleteErr
}

func TestStoreErrorsReturnGeneric500(t *testing.T) {
	tests := []struct {
		name   string
		store  api.Store
		method string
		path   string
	}{
		{
			name:   "put error",
			store:  &fakeStore{putErr: errors.New("secret WAL failure")},
			method: http.MethodPut,
			path:   "/kv/alpha",
		},
		{
			name:   "delete error",
			store:  &fakeStore{deleteErr: errors.New("secret WAL failure")},
			method: http.MethodDelete,
			path:   "/kv/alpha",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			h := api.NewWithOptions(tc.store, api.Options{Logger: log.New(&logs, "", 0)})
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("value"))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", rec.Code)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			assertErrorBody(t, rec.Body.Bytes(), "internal error")
			if strings.Contains(rec.Body.String(), "secret") {
				t.Errorf("response leaked store error: %q", rec.Body.String())
			}
			if !strings.Contains(logs.String(), "secret WAL failure") || !strings.Contains(logs.String(), `key "alpha"`) {
				t.Errorf("server log = %q, want operation key and store error", logs.String())
			}
			if strings.Contains(logs.String(), "value") {
				t.Errorf("server log leaked request value: %q", logs.String())
			}
		})
	}
}

func assertErrorBody(t *testing.T, body []byte, want string) {
	t.Helper()
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("error body %q is not JSON: %v", body, err)
	}
	if resp.Error != want {
		t.Errorf("error = %q, want %q", resp.Error, want)
	}
}
