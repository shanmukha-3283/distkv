package replication

import (
	"sort"
	"sync"

	"distkv/internal/store"
)

// DefaultMaxHintsPerNode is the default limit on queued hints per target node
// when Options.MaxHintsPerNode is zero.
const DefaultMaxHintsPerNode = 10000

type hintItem struct {
	key   string
	entry store.Entry
}

// hintStore buffers missed writes per target replica until that replica
// recovers. For each (node, key) pair, only the newest entry by Entry.Compare
// is retained so overwrites and deletes coalesce naturally.
type hintStore struct {
	maxPerNode int

	mu         sync.Mutex
	byNode     map[string]map[string]store.Entry
	replayLock map[string]*sync.Mutex
}

func newHintStore(maxPerNode int) *hintStore {
	if maxPerNode <= 0 {
		maxPerNode = DefaultMaxHintsPerNode
	}
	return &hintStore{
		maxPerNode: maxPerNode,
		byNode:     make(map[string]map[string]store.Entry),
		replayLock: make(map[string]*sync.Mutex),
	}
}

// add records entry for (node, key), keeping whichever entry is newer if a
// hint already exists for that pair. It reports whether the hint is stored
// (true if added, updated, or superseded by an already-queued newer hint;
// false if dropped because the per-node capacity was reached).
func (h *hintStore) add(node, key string, entry store.Entry) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	nodeHints := h.byNode[node]
	if nodeHints == nil {
		nodeHints = make(map[string]store.Entry)
		h.byNode[node] = nodeHints
	}

	if existing, ok := nodeHints[key]; ok {
		if entry.Compare(existing) > 0 {
			nodeHints[key] = entry
		}
		return true
	}

	if len(nodeHints) >= h.maxPerNode {
		return false
	}
	nodeHints[key] = entry
	return true
}

func (h *hintStore) targets() []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]string, 0, len(h.byNode))
	for node, m := range h.byNode {
		if len(m) > 0 {
			out = append(out, node)
		}
	}
	sort.Strings(out)
	return out
}

func (h *hintStore) snapshotNode(node string) []hintItem {
	h.mu.Lock()
	defer h.mu.Unlock()

	m := h.byNode[node]
	if len(m) == 0 {
		return nil
	}
	items := make([]hintItem, 0, len(m))
	for key, entry := range m {
		items = append(items, hintItem{key: key, entry: entry})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].key < items[j].key
	})
	return items
}

// removeIfMatch deletes the queued hint for (node, key) only if it is still
// identical to expected, so a newer concurrent write is never lost during
// replay.
func (h *hintStore) removeIfMatch(node, key string, expected store.Entry) {
	h.mu.Lock()
	defer h.mu.Unlock()

	m := h.byNode[node]
	if m == nil {
		return
	}
	cur, ok := m[key]
	if !ok || cur != expected {
		return
	}
	delete(m, key)
	if len(m) == 0 {
		delete(h.byNode, node)
	}
}

func (h *hintStore) countTotal() int {
	h.mu.Lock()
	defer h.mu.Unlock()

	total := 0
	for _, m := range h.byNode {
		total += len(m)
	}
	return total
}

func (h *hintStore) countFor(node string) int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return len(h.byNode[node])
}

func (h *hintStore) nodeReplayMutex(node string) *sync.Mutex {
	h.mu.Lock()
	defer h.mu.Unlock()

	m := h.replayLock[node]
	if m == nil {
		m = &sync.Mutex{}
		h.replayLock[node] = m
	}
	return m
}
