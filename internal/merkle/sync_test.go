package merkle

import (
	"context"
	"errors"
	"testing"

	"distkv/internal/store"
)

type fakePeer struct {
	st      *store.Store
	buckets int
	filter  func(string) bool
	treeErr error
}

func (p *fakePeer) GetMerkleTree(context.Context) (*Tree, error) {
	if p.treeErr != nil {
		return nil, p.treeErr
	}
	return BuildTree(p.buckets, filterEntries(p.st.SnapshotEntries(), p.filter))
}

func (p *fakePeer) GetBucketEntries(_ context.Context, bucket int) (map[string]store.Entry, error) {
	return BucketEntries(filterEntries(p.st.SnapshotEntries(), p.filter), p.buckets, bucket), nil
}

func (p *fakePeer) PutVersioned(_ context.Context, key string, entry store.Entry) (bool, error) {
	return p.st.PutVersioned(key, entry)
}

func TestSyncPeerBidirectionalConvergence(t *testing.T) {
	local := store.New()
	remote := store.New()
	ctx := context.Background()

	// Shared identical key.
	same := store.Entry{Value: "same", Version: store.Version{Timestamp: 10, NodeID: "n1"}}
	_, _ = local.PutVersioned("shared", same)
	_, _ = remote.PutVersioned("shared", same)

	// Local has newer value for k1 and owns cold-local-only (missing on remote).
	_, _ = local.PutVersioned("k1", store.Entry{Value: "new", Version: store.Version{Timestamp: 200, NodeID: "n1"}})
	_, _ = remote.PutVersioned("k1", store.Entry{Value: "old", Version: store.Version{Timestamp: 100, NodeID: "n2"}})
	_, _ = local.PutVersioned("cold-local", store.Entry{Value: "only-local", Version: store.Version{Timestamp: 50, NodeID: "n1"}})

	// Remote has tombstone for k2 and cold-remote-only (missing on local).
	_, _ = local.PutVersioned("k2", store.Entry{Value: "zombie", Version: store.Version{Timestamp: 100, NodeID: "n1"}})
	_, _ = remote.DeleteVersioned("k2", store.Version{Timestamp: 300, NodeID: "n2"})
	_, _ = remote.PutVersioned("cold-remote", store.Entry{Value: "only-remote", Version: store.Version{Timestamp: 60, NodeID: "n2"}})

	// Unowned key ignored by filter.
	_, _ = local.PutVersioned("skip-me", store.Entry{Value: "local-only", Version: store.Version{Timestamp: 1, NodeID: "n1"}})
	_, _ = remote.PutVersioned("skip-other", store.Entry{Value: "remote-only", Version: store.Version{Timestamp: 1, NodeID: "n2"}})

	filter := func(k string) bool {
		return k != "skip-me" && k != "skip-other"
	}

	peer := &fakePeer{st: remote, buckets: 16, filter: filter}
	stats, err := SyncPeer(ctx, local, filter, 16, peer)
	if err != nil {
		t.Fatalf("SyncPeer() error = %v", err)
	}
	if stats.DifferingBuckets == 0 || stats.PulledKeys != 2 || stats.PushedKeys != 2 {
		t.Fatalf("SyncPeer() stats = %+v, want PulledKeys=2 PushedKeys=2", stats)
	}

	// Second sync sees identical roots and transfers zero keys.
	stats2, err := SyncPeer(ctx, local, filter, 16, peer)
	if err != nil {
		t.Fatalf("second SyncPeer() error = %v", err)
	}
	if stats2 != (SyncStats{}) {
		t.Fatalf("second SyncPeer() stats = %+v, want zero", stats2)
	}

	// Verify filtered snapshots on both stores match exactly.
	localSnap := filterEntries(local.SnapshotEntries(), filter)
	remoteSnap := filterEntries(remote.SnapshotEntries(), filter)
	if len(localSnap) != len(remoteSnap) {
		t.Fatalf("snapshot sizes differ: local=%d remote=%d", len(localSnap), len(remoteSnap))
	}
	for k, want := range localSnap {
		if got, ok := remoteSnap[k]; !ok || got != want {
			t.Fatalf("mismatch at %q: remote=(%+v, %v), local=%+v", k, got, ok, want)
		}
	}
	if _, ok := remote.GetVersioned("skip-me"); ok {
		t.Fatal("filter did not prevent pushing skip-me")
	}
	if _, ok := local.GetVersioned("skip-other"); ok {
		t.Fatal("filter did not prevent pulling skip-other")
	}
}

func TestSyncPeerErrors(t *testing.T) {
	if _, err := SyncPeer(context.Background(), nil, nil, 8, &fakePeer{}); err == nil {
		t.Fatal("expected error for nil local store")
	}
	if _, err := SyncPeer(context.Background(), store.New(), nil, 8, nil); err == nil {
		t.Fatal("expected error for nil peer")
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := SyncPeer(canceled, store.New(), nil, 8, &fakePeer{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Canceled, got %v", err)
	}
	wantErr := errors.New("boom")
	if _, err := SyncPeer(context.Background(), store.New(), nil, 8, &fakePeer{treeErr: wantErr}); !errors.Is(err, wantErr) {
		t.Fatalf("expected wrapped boom, got %v", err)
	}
}
