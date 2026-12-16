package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"distkv/internal/merkle"
	"distkv/internal/ring"
	"distkv/internal/store"
)

// MerkleTreeResponse is the JSON payload returned by GET /internal/merkle.
type MerkleTreeResponse struct {
	Buckets int      `json:"buckets"`
	Nodes   [][]byte `json:"nodes"`
}

// MerkleBucketEntry is one key-entry pair inside MerkleBucketResponse.
type MerkleBucketEntry struct {
	Key       string `json:"key"`
	Value     []byte `json:"value,omitempty"`
	Timestamp int64  `json:"ts"`
	NodeID    string `json:"node"`
	Tombstone bool   `json:"tombstone,omitempty"`
}

// MerkleBucketResponse is the JSON payload returned by
// GET /internal/merkle/bucket/{bucket}.
type MerkleBucketResponse struct {
	Bucket  int                 `json:"bucket"`
	Entries []MerkleBucketEntry `json:"entries"`
}

// PeerMerkleClient implements merkle.Peer over HTTP + JSON against a remote
// node's /internal/merkle and /internal/kv endpoints.
type PeerMerkleClient struct {
	*PeerReplica
	localID string
}

// NewPeerMerkleClient constructs a merkle.Peer targeting baseURL on behalf of
// localID.
func NewPeerMerkleClient(localID, baseURL string, client *http.Client) (*PeerMerkleClient, error) {
	rep, err := NewPeerReplica(baseURL, client)
	if err != nil {
		return nil, err
	}
	return &PeerMerkleClient{PeerReplica: rep, localID: localID}, nil
}

// GetMerkleTree fetches the remote peer's Merkle tree scoped to keys shared
// with localID.
func (c *PeerMerkleClient) GetMerkleTree(ctx context.Context) (*merkle.Tree, error) {
	target := c.baseURL + "/internal/merkle"
	if c.localID != "" {
		target += "?peer=" + url.QueryEscape(c.localID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxRespBytes))
	if err != nil {
		return nil, fmt.Errorf("api: read merkle tree response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("api: merkle tree status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var out MerkleTreeResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("api: decode merkle tree: %w", err)
	}
	nodes := make([][32]byte, len(out.Nodes))
	for i, raw := range out.Nodes {
		if len(raw) != 32 {
			return nil, fmt.Errorf("api: merkle node %d has length %d, want 32", i, len(raw))
		}
		copy(nodes[i][:], raw)
	}
	return merkle.TreeFromNodes(out.Buckets, nodes)
}

// GetBucketEntries fetches all entries in bucket shared with localID from the
// remote peer.
func (c *PeerMerkleClient) GetBucketEntries(ctx context.Context, bucket int) (map[string]store.Entry, error) {
	target := fmt.Sprintf("%s/internal/merkle/bucket/%d", c.baseURL, bucket)
	if c.localID != "" {
		target += "?peer=" + url.QueryEscape(c.localID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxRespBytes))
	if err != nil {
		return nil, fmt.Errorf("api: read merkle bucket response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("api: merkle bucket status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var out MerkleBucketResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("api: decode merkle bucket: %w", err)
	}
	entries := make(map[string]store.Entry, len(out.Entries))
	for _, item := range out.Entries {
		entries[item.Key] = store.Entry{
			Value: string(item.Value),
			Version: store.Version{
				Timestamp: item.Timestamp,
				NodeID:    item.NodeID,
			},
			Tombstone: item.Tombstone,
		}
	}
	return entries, nil
}

// SharedKeyFilter returns a predicate reporting whether both nodeA and nodeB
// belong to the N-replica preference list of a key on r.
func SharedKeyFilter(r *ring.Ring, n int, nodeA, nodeB string) func(string) bool {
	if r == nil || n <= 0 || nodeA == "" || nodeB == "" {
		return nil
	}
	return func(key string) bool {
		replicas, err := r.Lookup(key, n)
		if err != nil {
			return false
		}
		var hasA, hasB bool
		for _, id := range replicas {
			if id == nodeA {
				hasA = true
			}
			if id == nodeB {
				hasB = true
			}
		}
		return hasA && hasB
	}
}
