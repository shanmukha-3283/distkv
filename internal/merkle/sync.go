package merkle

import (
	"context"
	"errors"
	"fmt"

	"distkv/internal/store"
)

// LocalStore is the subset of store.Store needed for anti-entropy sync.
type LocalStore interface {
	SnapshotEntries() map[string]store.Entry
	PutVersioned(key string, entry store.Entry) (applied bool, err error)
}

// Peer is the remote replica interface used by SyncPeer.
type Peer interface {
	GetMerkleTree(ctx context.Context) (*Tree, error)
	GetBucketEntries(ctx context.Context, bucket int) (map[string]store.Entry, error)
	PutVersioned(ctx context.Context, key string, entry store.Entry) (applied bool, err error)
}

// SyncStats reports work done during one SyncPeer pass.
type SyncStats struct {
	DifferingBuckets int
	PulledKeys       int
	PushedKeys       int
}

// SyncPeer compares the local Merkle tree (optionally filtered by filter) with
// peer and reconciles differing buckets bidirectionally using LWW ordering.
func SyncPeer(ctx context.Context, local LocalStore, filter func(key string) bool, buckets int, peer Peer) (SyncStats, error) {
	if local == nil {
		return SyncStats{}, errors.New("merkle: nil local store")
	}
	if peer == nil {
		return SyncStats{}, errors.New("merkle: nil peer")
	}
	if err := ctx.Err(); err != nil {
		return SyncStats{}, err
	}
	if buckets == 0 {
		buckets = DefaultBuckets
	}

	allLocal := local.SnapshotEntries()
	scopedLocal := filterEntries(allLocal, filter)

	localTree, err := BuildTree(buckets, scopedLocal)
	if err != nil {
		return SyncStats{}, err
	}
	remoteTree, err := peer.GetMerkleTree(ctx)
	if err != nil {
		return SyncStats{}, fmt.Errorf("merkle: fetch remote tree: %w", err)
	}

	diffBuckets, err := localTree.Diff(remoteTree)
	if err != nil {
		return SyncStats{}, err
	}
	if len(diffBuckets) == 0 {
		return SyncStats{}, nil
	}

	stats := SyncStats{DifferingBuckets: len(diffBuckets)}
	for _, b := range diffBuckets {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		remoteEntries, err := peer.GetBucketEntries(ctx, b)
		if err != nil {
			return stats, fmt.Errorf("merkle: fetch bucket %d: %w", b, err)
		}
		localBucket := BucketEntries(scopedLocal, buckets, b)

		// Pull newer or missing keys from peer into local store.
		for k, remoteEntry := range remoteEntries {
			if filter != nil && !filter(k) {
				continue
			}
			localEntry, ok := localBucket[k]
			if !ok || remoteEntry.Compare(localEntry) > 0 {
				applied, err := local.PutVersioned(k, remoteEntry)
				if err != nil {
					return stats, fmt.Errorf("merkle: apply pulled key %q: %w", k, err)
				}
				if applied {
					stats.PulledKeys++
				}
			}
		}

		// Push newer or missing keys from local store to peer.
		for k, localEntry := range localBucket {
			remoteEntry, ok := remoteEntries[k]
			if !ok || localEntry.Compare(remoteEntry) > 0 {
				applied, err := peer.PutVersioned(ctx, k, localEntry)
				if err != nil {
					return stats, fmt.Errorf("merkle: push key %q: %w", k, err)
				}
				if applied {
					stats.PushedKeys++
				}
			}
		}
	}
	return stats, nil
}

func filterEntries(entries map[string]store.Entry, filter func(string) bool) map[string]store.Entry {
	if filter == nil {
		return entries
	}
	out := make(map[string]store.Entry)
	for k, v := range entries {
		if filter(k) {
			out[k] = v
		}
	}
	return out
}
