package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distkv/internal/api"
	"distkv/internal/failure"
	"distkv/internal/merkle"
	"distkv/internal/replication"
	"distkv/internal/ring"
	"distkv/internal/store"
)

func TestInternalKVEndpointsAndPeerClient(t *testing.T) {
	st := store.New()
	h := api.NewWithOptions(st, api.Options{
		MaxValueBytes:  64,
		Logger:         log.New(io.Discard, "", 0),
		VersionedStore: st,
	})
	srv := httptest.NewServer(h)
	defer srv.Close()

	peer, err := api.NewPeerReplica(srv.URL, srv.Client())
	if err != nil {
		t.Fatalf("NewPeerReplica() error = %v", err)
	}

	ctx := context.Background()
	// Missing key returns found=false, no error.
	if _, found, err := peer.GetVersioned(ctx, "alpha"); err != nil || found {
		t.Fatalf("GetVersioned(missing) = (_, %v, %v), want (_, false, nil)", found, err)
	}

	// Write binary bytes including NUL and non-UTF8.
	raw := "val\x00\xff\xfe"
	e2 := store.Entry{Value: raw, Version: store.Version{Timestamp: 200, NodeID: "n1"}}
	applied, err := peer.PutVersioned(ctx, "a/b", e2)
	if err != nil || !applied {
		t.Fatalf("PutVersioned(v2) = (%v, %v), want (true, nil)", applied, err)
	}

	got, found, err := peer.GetVersioned(ctx, "a/b")
	if err != nil || !found || got != e2 {
		t.Fatalf("GetVersioned(a/b) = (%+v, %v, %v), want (%+v, true, nil)", got, found, err, e2)
	}

	// Stale write returns applied=false, err=nil.
	e1 := store.Entry{Value: "old", Version: store.Version{Timestamp: 100, NodeID: "n1"}}
	applied, err = peer.PutVersioned(ctx, "a/b", e1)
	if err != nil || applied {
		t.Fatalf("PutVersioned(stale) = (%v, %v), want (false, nil)", applied, err)
	}

	// Tombstone round-trips cleanly.
	tomb := store.Entry{Version: store.Version{Timestamp: 300, NodeID: "n1"}, Tombstone: true}
	applied, err = peer.PutVersioned(ctx, "a/b", tomb)
	if err != nil || !applied {
		t.Fatalf("PutVersioned(tombstone) = (%v, %v), want (true, nil)", applied, err)
	}
	got, found, err = peer.GetVersioned(ctx, "a/b")
	if err != nil || !found || got != tomb {
		t.Fatalf("GetVersioned(tombstone) = (%+v, %v, %v), want (%+v, true, nil)", got, found, err, tomb)
	}

	// Validation & error routes on /internal/kv.
	cases := []struct {
		method string
		path   string
		body   string
		want   int
	}{
		{http.MethodPut, "/internal/kv/", `{}`, http.StatusBadRequest},
		{http.MethodGet, "/internal/kv/", "", http.StatusBadRequest},
		{http.MethodDelete, "/internal/kv/k", "", http.StatusMethodNotAllowed},
		{http.MethodHead, "/internal/kv/k", "", http.StatusMethodNotAllowed},
		{http.MethodPut, "/internal/kv/k", `{bad`, http.StatusBadRequest},
		{http.MethodPut, "/internal/kv/k", `{"value":"YQ==","ts":0,"node":""}`, http.StatusBadRequest},
		{http.MethodPut, "/internal/kv/k", strings.Repeat("a", 5000), http.StatusRequestEntityTooLarge},
	}
	for _, tc := range cases {
		req, _ := http.NewRequest(tc.method, srv.URL+tc.path, strings.NewReader(tc.body))
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("%s %s error = %v", tc.method, tc.path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s %s status = %d, want %d", tc.method, tc.path, resp.StatusCode, tc.want)
		}
	}
}

func TestLocalReplicaAndPeerProber(t *testing.T) {
	st := store.New()
	local, err := api.NewLocalReplica(st)
	if err != nil {
		t.Fatalf("NewLocalReplica() error = %v", err)
	}
	if _, err := api.NewLocalReplica(nil); err == nil {
		t.Fatal("NewLocalReplica(nil) error = nil, want error")
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := local.PutVersioned(canceled, "k", store.Entry{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("LocalReplica.PutVersioned(canceled) = %v, want Canceled", err)
	}
	if _, _, err := local.GetVersioned(canceled, "k"); !errors.Is(err, context.Canceled) {
		t.Fatalf("LocalReplica.GetVersioned(canceled) = %v, want Canceled", err)
	}

	srv := httptest.NewServer(api.New(store.New()))
	defer srv.Close()

	if _, err := api.NewPeerReplica("://bad", nil); err == nil {
		t.Fatal("NewPeerReplica(bad) error = nil")
	}
	if _, err := api.NewPeerProber(map[string]string{"n1": "://bad"}, nil); err == nil {
		t.Fatal("NewPeerProber(bad) error = nil")
	}

	prober, err := api.NewPeerProber(map[string]string{"n1": srv.URL}, srv.Client())
	if err != nil {
		t.Fatalf("NewPeerProber() error = %v", err)
	}
	if err := prober.Probe(context.Background(), "n1"); err != nil {
		t.Fatalf("Probe(n1) error = %v", err)
	}
	if err := prober.Probe(context.Background(), "missing"); err == nil {
		t.Fatal("Probe(missing) error = nil, want error")
	}

	srv.Close()
	if err := prober.Probe(context.Background(), "n1"); err == nil {
		t.Fatal("Probe(closed server) error = nil, want error")
	}
}

func TestClusterHandlerRingAndQuorumRouting(t *testing.T) {
	nodes := []string{"n1", "n2", "n3"}
	r, err := ring.New(50, nodes...)
	if err != nil {
		t.Fatalf("ring.New() error = %v", err)
	}

	stores := make(map[string]*store.Store, 3)
	servers := make(map[string]*httptest.Server, 3)
	peers := make(map[string]string, 3)

	// Start n2 and n3 first as replica HTTP servers.
	for _, id := range []string{"n2", "n3"} {
		st := store.New()
		stores[id] = st
		srv := httptest.NewServer(api.NewWithOptions(st, api.Options{
			Logger:         log.New(io.Discard, "", 0),
			VersionedStore: st,
		}))
		defer srv.Close()
		servers[id] = srv
		peers[id] = srv.URL
	}

	stores["n1"] = store.New()
	prober, err := api.NewPeerProber(map[string]string{"n2": peers["n2"], "n3": peers["n3"]}, nil)
	if err != nil {
		t.Fatalf("NewPeerProber() error = %v", err)
	}
	detector, err := failure.New(failure.Config{
		Interval:       50 * time.Millisecond,
		ProbeTimeout:   200 * time.Millisecond,
		SuspectTimeout: 100 * time.Millisecond,
		DownTimeout:    250 * time.Millisecond,
	}, prober, "n2", "n3")
	if err != nil {
		t.Fatalf("failure.New() error = %v", err)
	}

	localRep, _ := api.NewLocalReplica(stores["n1"])
	rep2, _ := api.NewPeerReplica(peers["n2"], nil)
	rep3, _ := api.NewPeerReplica(peers["n3"], nil)
	coord, err := replication.NewWithOptions(
		replication.Config{N: 3, W: 2, R: 2, Timeout: time.Second},
		r,
		"n1",
		map[string]replication.Replica{"n1": localRep, "n2": rep2, "n3": rep3},
		replication.Options{Detector: detector},
	)
	if err != nil {
		t.Fatalf("replication.NewWithOptions() error = %v", err)
	}
	defer coord.Close()

	peers["n1"] = "http://127.0.0.1:0"
	h1 := api.NewWithOptions(stores["n1"], api.Options{
		Logger:         log.New(io.Discard, "", 0),
		Coordinator:    coord,
		VersionedStore: stores["n1"],
		Cluster: &api.ClusterInfo{
			NodeID:   "n1",
			N:        3,
			W:        2,
			R:        2,
			Ring:     r,
			Peers:    peers,
			Detector: detector,
		},
	})
	srv1 := httptest.NewServer(h1)
	defer srv1.Close()

	// PUT, GET, DELETE through n1 coordinator over HTTP.
	req, _ := http.NewRequest(http.MethodPut, srv1.URL+"/kv/user%3A1", bytes.NewBufferString("alice"))
	resp, err := srv1.Client().Do(req)
	if err != nil {
		t.Fatalf("PUT /kv/user:1 error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT status = %d, want 204", resp.StatusCode)
	}

	resp, err = srv1.Client().Get(srv1.URL + "/kv/user%3A1")
	if err != nil {
		t.Fatalf("GET /kv/user:1 error = %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "alice" {
		t.Fatalf("GET = (%d, %q), want (200, alice)", resp.StatusCode, body)
	}

	// GET /ring and /ring?key=user:1
	resp, err = srv1.Client().Get(srv1.URL + "/ring?key=user%3A1")
	if err != nil {
		t.Fatalf("GET /ring error = %v", err)
	}
	var ringOut struct {
		NodeID   string   `json:"node_id"`
		N        int      `json:"n"`
		W        int      `json:"w"`
		R        int      `json:"r"`
		Key      string   `json:"key"`
		Replicas []string `json:"replicas"`
		Nodes    []struct {
			ID    string `json:"id"`
			State string `json:"state"`
		} `json:"nodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ringOut); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decode /ring error = %v", err)
	}
	_ = resp.Body.Close()
	if ringOut.NodeID != "n1" || ringOut.N != 3 || len(ringOut.Nodes) != 3 || len(ringOut.Replicas) != 3 {
		t.Fatalf("unexpected /ring response: %+v", ringOut)
	}

	// DELETE via coordinator -> 204, subsequent GET -> 404.
	delReq, _ := http.NewRequest(http.MethodDelete, srv1.URL+"/kv/user%3A1", nil)
	resp, err = srv1.Client().Do(delReq)
	if err != nil {
		t.Fatalf("DELETE error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE status = %d, want 204", resp.StatusCode)
	}
	resp, err = srv1.Client().Get(srv1.URL + "/kv/user%3A1")
	if err != nil {
		t.Fatalf("GET after DELETE error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after DELETE status = %d, want 404", resp.StatusCode)
	}

	// Stop BOTH n2 and n3 -> quorum unavailable -> 503.
	servers["n2"].Close()
	servers["n3"].Close()
	req, _ = http.NewRequest(http.MethodPut, srv1.URL+"/kv/k2", strings.NewReader("v"))
	resp, err = srv1.Client().Do(req)
	if err != nil {
		t.Fatalf("PUT without quorum error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("PUT without quorum status = %d, want 503", resp.StatusCode)
	}
}

func TestInternalMerkleSyncOverHTTP(t *testing.T) {
	r, err := ring.New(50, "n1", "n2")
	if err != nil {
		t.Fatalf("ring.New() error = %v", err)
	}
	st1 := store.New()
	st2 := store.New()

	_, _ = st1.PutVersioned("k1", store.Entry{Value: "new", Version: store.Version{Timestamp: 200, NodeID: "n1"}})
	_, _ = st2.PutVersioned("k1", store.Entry{Value: "old", Version: store.Version{Timestamp: 100, NodeID: "n2"}})
	_, _ = st2.PutVersioned("k2", store.Entry{Value: "only-n2", Version: store.Version{Timestamp: 150, NodeID: "n2"}})

	srv2 := httptest.NewServer(api.NewWithOptions(st2, api.Options{
		Logger:         log.New(io.Discard, "", 0),
		VersionedStore: st2,
		Cluster: &api.ClusterInfo{
			NodeID: "n2",
			N:      2,
			W:      1,
			R:      1,
			Ring:   r,
			Peers:  map[string]string{"n1": "http://127.0.0.1:0", "n2": "http://127.0.0.1:0"},
		},
	}))
	defer srv2.Close()

	// Invalid bucket index -> 400; wrong method -> 405.
	resp, err := srv2.Client().Get(srv2.URL + "/internal/merkle/bucket/999")
	if err != nil {
		t.Fatalf("GET invalid bucket error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET invalid bucket status = %d, want 400", resp.StatusCode)
	}
	postReq, _ := http.NewRequest(http.MethodPost, srv2.URL+"/internal/merkle", nil)
	resp, err = srv2.Client().Do(postReq)
	if err != nil {
		t.Fatalf("POST /internal/merkle error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /internal/merkle status = %d, want 405", resp.StatusCode)
	}

	client, err := api.NewPeerMerkleClient("n1", srv2.URL, srv2.Client())
	if err != nil {
		t.Fatalf("NewPeerMerkleClient() error = %v", err)
	}
	stats, err := merkle.SyncPeer(context.Background(), st1, api.SharedKeyFilter(r, 2, "n1", "n2"), merkle.DefaultBuckets, client)
	if err != nil {
		t.Fatalf("SyncPeer() error = %v", err)
	}
	if stats.PulledKeys != 1 || stats.PushedKeys != 1 {
		t.Fatalf("SyncPeer() stats = %+v, want PulledKeys=1 PushedKeys=1", stats)
	}
	if got, ok := st1.GetVersioned("k2"); !ok || got.Value != "only-n2" {
		t.Fatalf("st1[k2] = (%+v, %v), want only-n2", got, ok)
	}
	if got, ok := st2.GetVersioned("k1"); !ok || got.Value != "new" {
		t.Fatalf("st2[k1] = (%+v, %v), want new", got, ok)
	}
}
