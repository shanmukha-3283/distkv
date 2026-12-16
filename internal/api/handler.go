// Package api implements the HTTP API for distkv, supporting both single-node
// store mode and replicated cluster mode with internal replica endpoints and
// ring inspection.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"

	"distkv/internal/failure"
	"distkv/internal/merkle"
	"distkv/internal/replication"
	"distkv/internal/ring"
	"distkv/internal/store"
)

// DefaultMaxValueBytes is the default maximum PUT body size (1 MiB).
const DefaultMaxValueBytes int64 = 1 << 20

// Store is the subset of the key-value store used by single-node HTTP handlers.
type Store interface {
	Put(key, value string) error
	Get(key string) (value string, ok bool)
	Delete(key string) (existed bool, err error)
}

// VersionedStore is the subset of the key-value store used by internal
// replica-to-replica HTTP handlers.
type VersionedStore interface {
	PutVersioned(key string, entry store.Entry) (applied bool, err error)
	GetVersioned(key string) (entry store.Entry, ok bool)
	SnapshotEntries() map[string]store.Entry
}

// Coordinator routes client KV operations across replicated nodes.
type Coordinator interface {
	Put(ctx context.Context, key, value string) error
	Get(ctx context.Context, key string) (value string, ok bool, err error)
	Delete(ctx context.Context, key string) error
	PendingHints() int
}

// ClusterInfo supplies membership, quorum, and health state for GET /ring.
type ClusterInfo struct {
	NodeID   string
	N        int
	W        int
	R        int
	Ring     *ring.Ring
	Peers    map[string]string
	Detector *failure.Detector
}

// Options configures a Handler. Zero values use defaults.
type Options struct {
	// MaxValueBytes bounds a PUT request body; values <= 0 use
	// DefaultMaxValueBytes.
	MaxValueBytes int64
	// Logger receives server-side error details; nil uses log.Default().
	Logger *log.Logger
	// Coordinator, when non-nil, routes client PUT/GET/DELETE /kv/{key}
	// requests through replicated quorum coordination instead of Store.
	Coordinator Coordinator
	// VersionedStore, when non-nil, enables /internal/kv/{key} replica RPCs.
	VersionedStore VersionedStore
	// Cluster, when non-nil, enables GET /ring membership inspection.
	Cluster *ClusterInfo
}

// Handler serves the distkv HTTP API.
type Handler struct {
	store          Store
	coordinator    Coordinator
	versionedStore VersionedStore
	cluster        *ClusterInfo
	metrics        *metrics
	mux            *http.ServeMux
	logger         *log.Logger
	maxValueBytes  int64
}

type statusResponse struct {
	Status string `json:"status"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type ringNodeResponse struct {
	ID    string `json:"id"`
	Addr  string `json:"addr,omitempty"`
	State string `json:"state"`
	Self  bool   `json:"self,omitempty"`
}

type ringResponse struct {
	NodeID       string             `json:"node_id"`
	N            int                `json:"n"`
	W            int                `json:"w"`
	R            int                `json:"r"`
	PendingHints int                `json:"pending_hints"`
	Nodes        []ringNodeResponse `json:"nodes"`
	Key          string             `json:"key,omitempty"`
	Replicas     []string           `json:"replicas,omitempty"`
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

// NewWithOptions returns a Handler backed by st (or opts.Coordinator in cluster
// mode) with opts applied.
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
		store:          st,
		coordinator:    opts.Coordinator,
		versionedStore: opts.VersionedStore,
		cluster:        opts.Cluster,
		metrics:        newMetrics(),
		logger:         logger,
		maxValueBytes:  maxValueBytes,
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

	if h.versionedStore != nil {
		mux.HandleFunc("PUT /internal/kv/{key}", h.handleInternalPut)
		mux.HandleFunc("GET /internal/kv/{key}", h.handleInternalGet)
		mux.HandleFunc("/internal/kv/{key}", h.handleInternalMethodNotAllowed)
		mux.HandleFunc("PUT /internal/kv/{$}", h.handleInternalEmptyKey)
		mux.HandleFunc("GET /internal/kv/{$}", h.handleInternalEmptyKey)
		mux.HandleFunc("/internal/kv/{$}", h.handleInternalMethodNotAllowed)
		mux.HandleFunc("/internal/kv", h.handleNotFound)

		mux.HandleFunc("GET /internal/merkle", h.handleInternalMerkleTree)
		mux.HandleFunc("/internal/merkle", h.handleGetOnlyMethodNotAllowed)
		mux.HandleFunc("GET /internal/merkle/bucket/{bucket}", h.handleInternalMerkleBucket)
		mux.HandleFunc("/internal/merkle/bucket/{bucket}", h.handleGetOnlyMethodNotAllowed)
	}

	if h.cluster != nil && h.cluster.Ring != nil {
		mux.HandleFunc("GET /ring", h.handleRing)
		mux.HandleFunc("/ring", h.handleGetOnlyMethodNotAllowed)
	}

	mux.HandleFunc("GET /health", h.handleHealth)
	mux.HandleFunc("/health", h.handleGetOnlyMethodNotAllowed)
	mux.HandleFunc("GET /metrics", h.handleMetrics)
	mux.HandleFunc("/metrics", h.handleGetOnlyMethodNotAllowed)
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
	body, ok := h.readBoundedBody(w, r, h.maxValueBytes)
	if !ok {
		return
	}
	key := r.PathValue("key")
	if h.coordinator != nil {
		if err := h.coordinator.Put(r.Context(), key, string(body)); err != nil {
			h.coordinatorError(w, "put", key, err)
			return
		}
		h.metrics.putOK.Add(1)
		w.WriteHeader(http.StatusNoContent)
		return
	}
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
	key := r.PathValue("key")
	var (
		value string
		ok    bool
		err   error
	)
	if h.coordinator != nil {
		value, ok, err = h.coordinator.Get(r.Context(), key)
		if err != nil {
			h.coordinatorError(w, "get", key, err)
			return
		}
	} else {
		value, ok = h.store.Get(key)
	}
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
	if h.coordinator != nil {
		if err := h.coordinator.Delete(r.Context(), key); err != nil {
			h.coordinatorError(w, "delete", key, err)
			return
		}
		h.metrics.deleteOK.Add(1)
		w.WriteHeader(http.StatusNoContent)
		return
	}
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

func (h *Handler) handleInternalPut(w http.ResponseWriter, r *http.Request) {
	// Base64 JSON adds ~33% over raw value bytes plus metadata fields.
	maxBody := h.maxValueBytes*2 + 4096
	body, ok := h.readBoundedBody(w, r, maxBody)
	if !ok {
		return
	}
	var req ReplicaPutRequest
	if err := json.Unmarshal(body, &req); err != nil {
		h.badRequest(w, "invalid json payload")
		return
	}
	key := r.PathValue("key")
	entry := store.Entry{
		Value:     string(req.Value),
		Version:   store.Version{Timestamp: req.Timestamp, NodeID: req.NodeID},
		Tombstone: req.Tombstone,
	}
	applied, err := h.versionedStore.PutVersioned(key, entry)
	if err != nil {
		if errors.Is(err, store.ErrInvalidVersion) {
			h.badRequest(w, "invalid version")
			return
		}
		h.storeError(w, "internal put", key, err)
		return
	}
	writeJSON(w, http.StatusOK, ReplicaPutResponse{Applied: applied})
}

func (h *Handler) handleInternalGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET, PUT")
		return
	}
	key := r.PathValue("key")
	entry, ok := h.versionedStore.GetVersioned(key)
	if !ok {
		writeJSON(w, http.StatusOK, ReplicaGetResponse{Found: false})
		return
	}
	writeJSON(w, http.StatusOK, ReplicaGetResponse{
		Found:     true,
		Value:     []byte(entry.Value),
		Timestamp: entry.Version.Timestamp,
		NodeID:    entry.Version.NodeID,
		Tombstone: entry.Tombstone,
	})
}

func (h *Handler) handleInternalMerkleTree(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET")
		return
	}
	entries := h.scopedMerkleEntries(r.URL.Query().Get("peer"))
	tree, err := merkle.BuildTree(merkle.DefaultBuckets, entries)
	if err != nil {
		h.storeError(w, "internal merkle tree", "", err)
		return
	}
	rawNodes := tree.Nodes()
	encoded := make([][]byte, len(rawNodes))
	for i := range rawNodes {
		b := make([]byte, 32)
		copy(b, rawNodes[i][:])
		encoded[i] = b
	}
	writeJSON(w, http.StatusOK, MerkleTreeResponse{
		Buckets: tree.Buckets(),
		Nodes:   encoded,
	})
}

func (h *Handler) handleInternalMerkleBucket(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET")
		return
	}
	bucket, err := strconv.Atoi(r.PathValue("bucket"))
	if err != nil || bucket < 0 || bucket >= merkle.DefaultBuckets {
		h.badRequest(w, "invalid bucket index")
		return
	}
	entries := h.scopedMerkleEntries(r.URL.Query().Get("peer"))
	bucketMap := merkle.BucketEntries(entries, merkle.DefaultBuckets, bucket)
	keys := make([]string, 0, len(bucketMap))
	for k := range bucketMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	items := make([]MerkleBucketEntry, 0, len(keys))
	for _, k := range keys {
		e := bucketMap[k]
		items = append(items, MerkleBucketEntry{
			Key:       k,
			Value:     []byte(e.Value),
			Timestamp: e.Version.Timestamp,
			NodeID:    e.Version.NodeID,
			Tombstone: e.Tombstone,
		})
	}
	writeJSON(w, http.StatusOK, MerkleBucketResponse{
		Bucket:  bucket,
		Entries: items,
	})
}

func (h *Handler) scopedMerkleEntries(peerID string) map[string]store.Entry {
	all := h.versionedStore.SnapshotEntries()
	if peerID == "" || h.cluster == nil || h.cluster.Ring == nil {
		return all
	}
	filter := SharedKeyFilter(h.cluster.Ring, h.cluster.N, h.cluster.NodeID, peerID)
	if filter == nil {
		return all
	}
	scoped := make(map[string]store.Entry)
	for k, v := range all {
		if filter(k) {
			scoped[k] = v
		}
	}
	return scoped
}

func (h *Handler) handleRing(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET")
		return
	}
	nodeIDs := h.cluster.Ring.Nodes()
	sort.Strings(nodeIDs)

	nodes := make([]ringNodeResponse, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		state := failure.Alive.String()
		if id != h.cluster.NodeID && h.cluster.Detector != nil {
			if st, ok := h.cluster.Detector.State(id); ok {
				state = st.String()
			}
		}
		nodes = append(nodes, ringNodeResponse{
			ID:    id,
			Addr:  h.cluster.Peers[id],
			State: state,
			Self:  id == h.cluster.NodeID,
		})
	}

	resp := ringResponse{
		NodeID: h.cluster.NodeID,
		N:      h.cluster.N,
		W:      h.cluster.W,
		R:      h.cluster.R,
		Nodes:  nodes,
	}
	if h.coordinator != nil {
		resp.PendingHints = h.coordinator.PendingHints()
	}
	if key := r.URL.Query().Get("key"); key != "" {
		replicas, err := h.cluster.Ring.Lookup(key, h.cluster.N)
		if err != nil {
			h.storeError(w, "ring lookup", key, err)
			return
		}
		resp.Key = key
		resp.Replicas = replicas
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) readBoundedBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, bool) {
	if r.Body == nil {
		return nil, true
	}
	reader := http.MaxBytesReader(w, r.Body, maxBytes)
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			h.payloadTooLarge(w)
			return nil, false
		}
		h.badRequest(w, "failed to read request body")
		return nil, false
	}
	return body, true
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

func (h *Handler) handleInternalMethodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	h.methodNotAllowed(w, "GET, PUT")
}

func (h *Handler) handleInternalEmptyKey(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPut {
		h.methodNotAllowed(w, "GET, PUT")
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

func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.methodNotAllowed(w, "GET")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, h.metrics.render())
}

func (h *Handler) handleGetOnlyMethodNotAllowed(w http.ResponseWriter, _ *http.Request) {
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

func (h *Handler) coordinatorError(w http.ResponseWriter, op, key string, err error) {
	h.metrics.kvStoreErrors.Add(1)
	h.logger.Printf("kv %s key %q failed: %v", op, key, err)
	if errors.Is(err, replication.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		writeError(w, http.StatusServiceUnavailable, "quorum unavailable")
		return
	}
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
