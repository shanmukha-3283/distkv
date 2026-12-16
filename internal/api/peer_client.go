package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"distkv/internal/store"
)

const defaultPeerHTTPTimeout = 5 * time.Second

// ReplicaPutRequest is the JSON payload sent to PUT /internal/kv/{key}.
type ReplicaPutRequest struct {
	Value     []byte `json:"value"`
	Timestamp int64  `json:"ts"`
	NodeID    string `json:"node"`
	Tombstone bool   `json:"tombstone,omitempty"`
}

// ReplicaPutResponse is the JSON payload returned by PUT /internal/kv/{key}.
type ReplicaPutResponse struct {
	Applied bool `json:"applied"`
}

// ReplicaGetResponse is the JSON payload returned by GET /internal/kv/{key}.
type ReplicaGetResponse struct {
	Found     bool   `json:"found"`
	Value     []byte `json:"value,omitempty"`
	Timestamp int64  `json:"ts,omitempty"`
	NodeID    string `json:"node,omitempty"`
	Tombstone bool   `json:"tombstone,omitempty"`
}

// LocalReplica adapts a local VersionedStore to replication.Replica without
// loopback HTTP overhead.
type LocalReplica struct {
	store VersionedStore
}

// NewLocalReplica returns a LocalReplica backed by st.
func NewLocalReplica(st VersionedStore) (*LocalReplica, error) {
	if st == nil {
		return nil, errors.New("api: nil versioned store")
	}
	return &LocalReplica{store: st}, nil
}

// PutVersioned checks ctx and writes entry directly to the local store.
func (l *LocalReplica) PutVersioned(ctx context.Context, key string, entry store.Entry) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return l.store.PutVersioned(key, entry)
}

// GetVersioned checks ctx and reads entry directly from the local store.
func (l *LocalReplica) GetVersioned(ctx context.Context, key string) (store.Entry, bool, error) {
	if err := ctx.Err(); err != nil {
		return store.Entry{}, false, err
	}
	entry, ok := l.store.GetVersioned(key)
	return entry, ok, nil
}

// PeerReplica implements replication.Replica over HTTP + JSON against a
// remote node's /internal/kv/{key} endpoints.
type PeerReplica struct {
	baseURL      string
	client       *http.Client
	maxRespBytes int64
}

// NewPeerReplica constructs an HTTP replica client targeting baseURL. If client
// is nil, a default pooled http.Client with a bounded timeout is created.
func NewPeerReplica(baseURL string, client *http.Client) (*PeerReplica, error) {
	trimmed := strings.TrimRight(baseURL, "/")
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("api: invalid peer url %q", baseURL)
	}
	if client == nil {
		client = &http.Client{Timeout: defaultPeerHTTPTimeout}
	}
	return &PeerReplica{
		baseURL:      trimmed,
		client:       client,
		maxRespBytes: DefaultMaxValueBytes*2 + 64*1024,
	}, nil
}

// PutVersioned sends an internal versioned put/tombstone request to the peer.
func (p *PeerReplica) PutVersioned(ctx context.Context, key string, entry store.Entry) (bool, error) {
	payload, err := json.Marshal(ReplicaPutRequest{
		Value:     []byte(entry.Value),
		Timestamp: entry.Version.Timestamp,
		NodeID:    entry.Version.NodeID,
		Tombstone: entry.Tombstone,
	})
	if err != nil {
		return false, fmt.Errorf("api: encode replica put: %w", err)
	}

	target := p.baseURL + "/internal/kv/" + url.PathEscape(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(payload))
	if err != nil {
		return false, fmt.Errorf("api: build replica put request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxRespBytes))
	if err != nil {
		return false, fmt.Errorf("api: read replica put response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("api: replica put status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var out ReplicaPutResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return false, fmt.Errorf("api: decode replica put response: %w", err)
	}
	return out.Applied, nil
}

// GetVersioned fetches the stored entry (including tombstones) from the peer.
func (p *PeerReplica) GetVersioned(ctx context.Context, key string) (store.Entry, bool, error) {
	target := p.baseURL + "/internal/kv/" + url.PathEscape(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return store.Entry{}, false, fmt.Errorf("api: build replica get request: %w", err)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return store.Entry{}, false, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxRespBytes))
	if err != nil {
		return store.Entry{}, false, fmt.Errorf("api: read replica get response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return store.Entry{}, false, fmt.Errorf("api: replica get status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var out ReplicaGetResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return store.Entry{}, false, fmt.Errorf("api: decode replica get response: %w", err)
	}
	if !out.Found {
		return store.Entry{}, false, nil
	}
	return store.Entry{
		Value: string(out.Value),
		Version: store.Version{
			Timestamp: out.Timestamp,
			NodeID:    out.NodeID,
		},
		Tombstone: out.Tombstone,
	}, true, nil
}

// PeerProber implements failure.Prober by calling GET /health on each peer.
type PeerProber struct {
	peers  map[string]string
	client *http.Client
}

// NewPeerProber creates a Prober targeting peers (nodeID -> base URL).
func NewPeerProber(peers map[string]string, client *http.Client) (*PeerProber, error) {
	if client == nil {
		client = &http.Client{Timeout: defaultPeerHTTPTimeout}
	}
	copied := make(map[string]string, len(peers))
	for id, raw := range peers {
		trimmed := strings.TrimRight(raw, "/")
		u, err := url.Parse(trimmed)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("api: invalid peer url for %q: %q", id, raw)
		}
		copied[id] = trimmed
	}
	return &PeerProber{peers: copied, client: client}, nil
}

// Probe sends GET /health to nodeID and returns nil only on HTTP 200.
func (p *PeerProber) Probe(ctx context.Context, nodeID string) error {
	baseURL, ok := p.peers[nodeID]
	if !ok {
		return fmt.Errorf("api: unknown peer %q", nodeID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("api: health probe %q returned status %d", nodeID, resp.StatusCode)
	}
	return nil
}
