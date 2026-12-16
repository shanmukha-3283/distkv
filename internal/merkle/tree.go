// Package merkle implements a fixed-bucket binary Merkle tree and
// anti-entropy synchronizer over versioned store entries.
package merkle

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"distkv/internal/store"
)

// DefaultBuckets is the default number of leaf buckets in a Merkle tree.
const DefaultBuckets = 64

var (
	// ErrInvalidBuckets is returned when the bucket count is not a positive power of 2.
	ErrInvalidBuckets = errors.New("merkle: bucket count must be a positive power of 2")
	// ErrMismatchedTrees is returned when diffing trees with different bucket counts or nil trees.
	ErrMismatchedTrees = errors.New("merkle: cannot diff mismatched trees")
)

var emptyBucketHash = sha256.Sum256([]byte("distkv-empty-bucket"))

// Tree is a heap-indexed binary Merkle tree over a fixed number of key-hash
// buckets. Index 1 is the root, indices [1, buckets-1] are internal nodes, and
// indices [buckets, 2*buckets-1] are the leaf bucket hashes.
type Tree struct {
	buckets int
	nodes   [][32]byte
}

// BucketIndex deterministically maps key to a bucket in [0, buckets).
func BucketIndex(key string, buckets int) int {
	sum := sha256.Sum256([]byte(key))
	h := binary.BigEndian.Uint64(sum[:8])
	return int(h % uint64(buckets))
}

// BuildTree constructs a Merkle tree over entries using buckets leaves.
func BuildTree(buckets int, entries map[string]store.Entry) (*Tree, error) {
	if !isPowerOfTwo(buckets) {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidBuckets, buckets)
	}

	grouped := make([][]string, buckets)
	for key := range entries {
		b := BucketIndex(key, buckets)
		grouped[b] = append(grouped[b], key)
	}

	nodes := make([][32]byte, 2*buckets)
	for b := 0; b < buckets; b++ {
		keys := grouped[b]
		if len(keys) == 0 {
			nodes[buckets+b] = emptyBucketHash
			continue
		}
		sort.Strings(keys)
		nodes[buckets+b] = hashBucket(keys, entries)
	}

	for i := buckets - 1; i >= 1; i-- {
		nodes[i] = hashPair(nodes[2*i], nodes[2*i+1])
	}

	return &Tree{buckets: buckets, nodes: nodes}, nil
}

// TreeFromNodes reconstructs a Tree from serialized heap-indexed node hashes.
func TreeFromNodes(buckets int, nodes [][32]byte) (*Tree, error) {
	if !isPowerOfTwo(buckets) {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidBuckets, buckets)
	}
	if len(nodes) != 2*buckets {
		return nil, fmt.Errorf("%w: expected %d nodes, got %d", ErrMismatchedTrees, 2*buckets, len(nodes))
	}
	copied := make([][32]byte, len(nodes))
	copy(copied, nodes)
	return &Tree{buckets: buckets, nodes: copied}, nil
}

// Buckets returns the number of leaf buckets in the tree.
func (t *Tree) Buckets() int {
	return t.buckets
}

// Root returns the Merkle root hash.
func (t *Tree) Root() [32]byte {
	if len(t.nodes) <= 1 {
		return [32]byte{}
	}
	return t.nodes[1]
}

// Nodes returns a copy of the internal+leaf hash array (length 2*Buckets).
func (t *Tree) Nodes() [][32]byte {
	out := make([][32]byte, len(t.nodes))
	copy(out, t.nodes)
	return out
}

// Diff returns the sorted leaf bucket indices where t and other differ. When
// roots match, Diff returns nil immediately without scanning leaves.
func (t *Tree) Diff(other *Tree) ([]int, error) {
	if t == nil || other == nil || t.buckets != other.buckets || len(t.nodes) != len(other.nodes) {
		return nil, ErrMismatchedTrees
	}
	if t.nodes[1] == other.nodes[1] {
		return nil, nil
	}

	var diff []int
	var walk func(idx int)
	walk = func(idx int) {
		if idx >= t.buckets {
			diff = append(diff, idx-t.buckets)
			return
		}
		left := 2 * idx
		right := left + 1
		if t.nodes[left] != other.nodes[left] {
			walk(left)
		}
		if t.nodes[right] != other.nodes[right] {
			walk(right)
		}
	}
	walk(1)
	return diff, nil
}

// BucketEntries filters entries to those hashing to bucket.
func BucketEntries(entries map[string]store.Entry, buckets, bucket int) map[string]store.Entry {
	out := make(map[string]store.Entry)
	for k, v := range entries {
		if BucketIndex(k, buckets) == bucket {
			out[k] = v
		}
	}
	return out
}

func hashBucket(sortedKeys []string, entries map[string]store.Entry) [32]byte {
	h := sha256.New()
	var buf [8]byte
	for _, k := range sortedKeys {
		e := entries[k]
		val := e.Value
		if e.Tombstone {
			val = ""
		}

		writeLenString(h, &buf, k)
		writeLenString(h, &buf, val)
		binary.BigEndian.PutUint64(buf[:8], uint64(e.Version.Timestamp))
		_, _ = h.Write(buf[:8])
		writeLenString(h, &buf, e.Version.NodeID)
		if e.Tombstone {
			buf[0] = 1
		} else {
			buf[0] = 0
		}
		_, _ = h.Write(buf[:1])
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func writeLenString(w interface{ Write([]byte) (int, error) }, scratch *[8]byte, s string) {
	binary.BigEndian.PutUint32(scratch[:4], uint32(len(s)))
	_, _ = w.Write(scratch[:4])
	_, _ = w.Write([]byte(s))
}

func hashPair(left, right [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write(left[:])
	_, _ = h.Write(right[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func isPowerOfTwo(n int) bool {
	return n > 0 && (n&(n-1)) == 0
}
