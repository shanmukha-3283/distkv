// Package api implements the single-node HTTP API over the key-value store.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
)

// DefaultMaxValueBytes is the default maximum PUT body size (1 MiB).
const DefaultMaxValueBytes int64 = 1 << 20

// Store is the subset of the key-value store used by the HTTP handlers.
type Store interface {
	Put(key, value string) error
	Get(key string) (value string, ok bool)
	Delete(key string) (existed bool, err error)
}

// Options configures a Handler. Zero values use defaults.
type Options struct {
	// MaxValueBytes bounds a PUT request body; values <= 0 use
	// DefaultMaxValueBytes.
	MaxValueBytes int64
	// Logger receives server-side error details; nil uses log.Default().
	Logger *log.Logger
}

// Handler serves the distkv HTTP API.
type Handler struct {
	store         Store
	metrics       *metrics
	mux           *http.ServeMux
	logger        *log.Logger
	maxValueBytes int64
}

type statusResponse struct {
	Status string `json:"status"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// statusRecorder records the final response status so ServeHTTP can update the
// 5xx counter for any handler path.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (r *statusRecorder) WriteHeader(status int) {
	if !r.wrote {
		r.status = status
		r.wrote = true
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if !r.wrote {
		r.status = http.StatusOK
		r.wrote = true
	}
	return r.ResponseWriter.Write(p)
}

// New returns a Handler backed by st with default options. The returned
// Handler is safe for concurrent use by multiple goroutines provided st is
// safe for concurrent use and non-nil.
func New(st Store) *Handler {
	return NewWithOptions(st, Options{})
}

// NewWithOptions returns a Handler backed by st with opts applied.
func NewWithOptions(st Store, opts Options) *Handler {
	maxValueBytes := opts.MaxValueBytes
	if maxValueBytes <= 0 {
		maxValueBytes = DefaultMaxValueBytes
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}

	h := &Handler{
		store:         st,
		metrics:       newMetrics(),
		logger:        logger,
		maxValueBytes: maxValueBytes,
	}
	mux := http.NewServeMux()

	mux.HandleFunc("PUT /kv/{key}", h.handlePut)
	mux.HandleFunc("GET /kv/{key}", h.handleGet)
	mux.HandleFunc("DELETE /kv/{key}", h.handleDelete)
	mux.HandleFunc("/kv/{key}", h.handleKVMethodNotAllowed)
	mux.HandleFunc("PUT /kv/{$}", h.handleEmptyKey)
	mux.HandleFunc("GET /kv/{$}", h.handleEmptyKey)
	mux.HandleFunc("DELETE /kv/{$}", h.handleEmptyKey)
	mux.HandleFunc("/kv/{$}", h.handleKVMethodNotAllowed)
	mux.HandleFunc("/kv", h.handleNotFound)

	mux.HandleFunc("GET /health", h.handleHealth)
	mux.HandleFunc("/health", h.handleHealthMethodNotAllowed)
	mux.HandleFunc("GET /metrics", h.handleMetrics)
	mux.HandleFunc("/metrics", h.handleMetricsMethodNotAllowed)
	mux.HandleFunc("/", h.handleNotFound)

	h.mux = mux
	return h
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.metrics.requests.Add(1)
	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	h.mux.ServeHTTP(rec, r)
	if rec.status >= 500 {
		h.metrics.serverErrors.Add(1)
	}
}

func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request) {
	var body []byte
	if r.Body != nil {
		reader := http.MaxBytesReader(w, r.Body, h.maxValueBytes)
		defer reader.Close()
		var err error
		body, err = io.ReadAll(reader)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				h.payloadTooLarge(w)
				return
			}
			h.badRequest(w, "failed to read request body")
			return
		}
	}
	key := r.PathValue("key")
	if err := h.store.Put(key, string(body)); err != nil {
		h.storeError(w, "put", key, err)
		return
	}
	h.metrics.putOK.Add(1)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET, PUT, DELETE")
		return
	}
	value, ok := h.store.Get(r.PathValue("key"))
	if !ok {
		h.metrics.getMisses.Add(1)
		writeError(w, http.StatusNotFound, "key not found")
		return
	}
	h.metrics.getHits.Add(1)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	if value != "" {
		_, _ = io.WriteString(w, value)
	}
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	existed, err := h.store.Delete(key)
	if err != nil {
		h.storeError(w, "delete", key, err)
		return
	}
	if !existed {
		h.metrics.deleteMisses.Add(1)
		writeError(w, http.StatusNotFound, "key not found")
		return
	}
	h.metrics.deleteOK.Add(1)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleKVMethodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	h.methodNotAllowed(w, "GET, PUT, DELETE")
}

func (h *Handler) handleEmptyKey(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPut && r.Method != http.MethodDelete {
		h.methodNotAllowed(w, "GET, PUT, DELETE")
		return
	}
	h.badRequest(w, "key must not be empty")
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET")
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{Status: "ok"})
}

func (h *Handler) handleHealthMethodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	h.methodNotAllowed(w, "GET")
}

func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, h.metrics.render())
}

func (h *Handler) handleMetricsMethodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	h.methodNotAllowed(w, "GET")
}

func (h *Handler) handleNotFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "not found")
}

func (h *Handler) methodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func (h *Handler) badRequest(w http.ResponseWriter, message string) {
	h.metrics.kvBadRequests.Add(1)
	writeError(w, http.StatusBadRequest, message)
}

func (h *Handler) payloadTooLarge(w http.ResponseWriter) {
	h.metrics.kvBadRequests.Add(1)
	writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
}

func (h *Handler) storeError(w http.ResponseWriter, op, key string, err error) {
	h.metrics.kvStoreErrors.Add(1)
	h.logger.Printf("kv %s key %q failed: %v", op, key, err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
