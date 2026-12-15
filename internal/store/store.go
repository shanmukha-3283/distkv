// Package store provides a mutex-safe in-memory key-value store.
package store

import "sync"

// Store is an in-memory key-value store safe for concurrent use by multiple
// goroutines. A Store must not be copied after first use.
//
// Keys and values are opaque strings; empty keys and values are allowed. The
// zero value is ready for use.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

// New returns an empty Store.
func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Put stores value under key, replacing any existing value.
func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.data == nil {
		s.data = make(map[string]string)
	}
	s.data[key] = value
}

// Get returns the value stored under key and whether it exists.
func (s *Store) Get(key string) (value string, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, ok = s.data[key]
	return value, ok
}

// Delete removes key and reports whether it was present. Deleting a missing
// key is an idempotent no-op that returns false.
func (s *Store) Delete(key string) (existed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, existed = s.data[key]
	delete(s.data, key)
	return existed
}
