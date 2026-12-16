// Package ring implements a consistent hash ring with virtual nodes.
//
// A Ring maps a key to an ordered preference list of physical nodes. Each
// physical node owns a fixed number of virtual nodes (vnodes) whose positions
// are derived from SHA-1 hashes. Lookups walk clockwise from the key's hash and
// return the first n distinct physical nodes. Adding or removing a node only
// moves keys that belonged to the changed node's arcs.
package ring

import (
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
)

// DefaultVnodes is the number of virtual nodes created per physical node when
// New receives a non-positive vnode count or when methods operate on the zero
// value.
const DefaultVnodes = 100

var (
	// ErrEmptyRing is returned by Lookup when the ring has no nodes.
	ErrEmptyRing = errors.New("ring: empty ring")
	// ErrInvalidCount is returned by Lookup when n is not positive.
	ErrInvalidCount = errors.New("ring: invalid replica count")
	// ErrNotEnoughNodes is returned by Lookup when n exceeds the number of
	// physical nodes.
	ErrNotEnoughNodes = errors.New("ring: not enough distinct nodes")
	// ErrInvalidNode is returned for an empty node ID.
	ErrInvalidNode = errors.New("ring: invalid node id")
	// ErrDuplicateNode is returned when adding a node that already exists.
	ErrDuplicateNode = errors.New("ring: duplicate node")
	// ErrUnknownNode is returned when removing a node that does not exist.
	ErrUnknownNode = errors.New("ring: unknown node")
)

// entry is one virtual node position on the ring. Entries are sorted by hash,
// then node ID, then vnode index so equal hashes are ordered deterministically.
type entry struct {
	hash  uint64
	node  string
	vnode int
}

// Ring is a consistent hash ring safe for concurrent use by multiple
// goroutines. A Ring must not be copied after first use. The zero value is an
// empty ring that uses DefaultVnodes per node.
type Ring struct {
	mu      sync.RWMutex
	vnodes  int
	nodes   map[string]struct{}
	entries []entry // sorted by (hash, node, vnode); rebuilt on membership change
}

// New returns a ring with the given number of virtual nodes per physical node.
// A non-positive vnode count selects DefaultVnodes. Node IDs must be non-empty
// and unique; an empty node list creates an empty ring. Node order does not
// affect lookups.
func New(vnodes int, nodes ...string) (*Ring, error) {
	r := &Ring{vnodes: vnodes}
	r.initLocked()
	for _, node := range nodes {
		if err := validateNodeID(node); err != nil {
			return nil, err
		}
		if _, ok := r.nodes[node]; ok {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateNode, node)
		}
		r.nodes[node] = struct{}{}
	}
	r.entries = buildEntries(r.nodes, r.vnodes)
	return r, nil
}

// AddNode adds a physical node. It returns ErrInvalidNode for an empty ID and
// ErrDuplicateNode if the node already exists. The ring is unchanged on error.
func (r *Ring) AddNode(id string) error {
	if err := validateNodeID(id); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.initLocked()
	if _, ok := r.nodes[id]; ok {
		return fmt.Errorf("%w: %q", ErrDuplicateNode, id)
	}
	r.nodes[id] = struct{}{}
	r.entries = buildEntries(r.nodes, r.vnodes)
	return nil
}

// RemoveNode removes a physical node and all of its virtual nodes. It returns
// ErrInvalidNode for an empty ID and ErrUnknownNode if the node does not
// exist. The ring is unchanged on error.
func (r *Ring) RemoveNode(id string) error {
	if err := validateNodeID(id); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.initLocked()
	if _, ok := r.nodes[id]; !ok {
		return fmt.Errorf("%w: %q", ErrUnknownNode, id)
	}
	delete(r.nodes, id)
	r.entries = buildEntries(r.nodes, r.vnodes)
	return nil
}

// Lookup returns the n distinct physical nodes responsible for key, in
// clockwise preference order starting at the key's hash. It returns
// ErrInvalidCount if n is not positive, ErrEmptyRing if the ring has no nodes,
// and ErrNotEnoughNodes if n exceeds the number of nodes. The returned slice is
// a copy owned by the caller.
func (r *Ring) Lookup(key string, n int) ([]string, error) {
	if n <= 0 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidCount, n)
	}
	h := hashString(key)

	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.nodes) == 0 {
		return nil, ErrEmptyRing
	}
	if n > len(r.nodes) {
		return nil, fmt.Errorf("%w: want %d, have %d", ErrNotEnoughNodes, n, len(r.nodes))
	}
	return lookup(r.entries, h, n), nil
}

// Nodes returns the physical node IDs in sorted order. The returned slice is a
// copy owned by the caller.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]string, 0, len(r.nodes))
	for node := range r.nodes {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	return nodes
}

// initLocked fills in defaults for the zero value. The caller must hold r.mu
// for writing, or hold no lock if the ring is not shared yet.
func (r *Ring) initLocked() {
	if r.vnodes <= 0 {
		r.vnodes = DefaultVnodes
	}
	if r.nodes == nil {
		r.nodes = make(map[string]struct{})
	}
}

func validateNodeID(id string) error {
	if id == "" {
		return fmt.Errorf("%w: empty id", ErrInvalidNode)
	}
	return nil
}

// buildEntries creates and sorts one entry per vnode of every node.
func buildEntries(nodes map[string]struct{}, vnodes int) []entry {
	entries := make([]entry, 0, len(nodes)*vnodes)
	for node := range nodes {
		for i := 0; i < vnodes; i++ {
			entries = append(entries, entry{
				hash:  hashString(node + "#" + strconv.Itoa(i)),
				node:  node,
				vnode: i,
			})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].hash != entries[j].hash {
			return entries[i].hash < entries[j].hash
		}
		if entries[i].node != entries[j].node {
			return entries[i].node < entries[j].node
		}
		return entries[i].vnode < entries[j].vnode
	})
	return entries
}

// lookup walks the ring clockwise from hash h and returns up to n distinct
// nodes. entries must be sorted by (hash, node, vnode); an empty entries slice
// produces an empty result.
func lookup(entries []entry, h uint64, n int) []string {
	start := sort.Search(len(entries), func(i int) bool {
		return entries[i].hash >= h
	})
	if start == len(entries) {
		start = 0 // wrap around the end of the ring
	}

	replicas := make([]string, 0, n)
	seen := make(map[string]struct{}, n)
	for i := 0; i < len(entries) && len(replicas) < n; i++ {
		e := entries[(start+i)%len(entries)]
		if _, ok := seen[e.node]; ok {
			continue
		}
		seen[e.node] = struct{}{}
		replicas = append(replicas, e.node)
	}
	return replicas
}

// hashString maps a string to a ring position. SHA-1 is used as a
// non-cryptographic hash for its good avalanche behaviour; the first 8 bytes
// give a 64-bit position.
func hashString(s string) uint64 {
	sum := sha1.Sum([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
