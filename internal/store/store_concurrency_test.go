package store_test

import (
	"fmt"
	"sync"
	"testing"

	"distkv/internal/store"
)

func TestConcurrentDisjointKeys(t *testing.T) {
	const (
		goroutines = 8
		iterations = 100
	)

	constructors := []struct {
		name string
		new  func() *store.Store
	}{
		{name: "New", new: store.New},
		{name: "zero value", new: func() *store.Store { return new(store.Store) }},
	}

	for _, tc := range constructors {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.new()
			start := make(chan struct{})
			var wg sync.WaitGroup

			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					<-start
					for i := 0; i < iterations; i++ {
						key := fmt.Sprintf("g%d-i%d", g, i)
						value := fmt.Sprintf("v%d-%d", g, i)
						if err := s.Put(key, value); err != nil {
							t.Errorf("Put(%q, %q) error = %v", key, value, err)
							return
						}
						if got, ok := s.Get(key); !ok || got != value {
							t.Errorf("Get(%q) = (%q, %v), want (%q, true)", key, got, ok, value)
							return
						}
					}
				}(g)
			}

			close(start)
			wg.Wait()

			for g := 0; g < goroutines; g++ {
				for i := 0; i < iterations; i++ {
					key := fmt.Sprintf("g%d-i%d", g, i)
					want := fmt.Sprintf("v%d-%d", g, i)
					assertGet(t, s, key, want, true)
				}
			}
		})
	}
}

func TestConcurrentContendedKey(t *testing.T) {
	const (
		goroutines = 16
		iterations = 100
		key        = "hot"
	)

	allowed := make(map[string]struct{}, goroutines*iterations)
	for g := 0; g < goroutines; g++ {
		for i := 0; i < iterations; i++ {
			allowed[fmt.Sprintf("v%d-%d", g, i)] = struct{}{}
		}
	}

	s := store.New()
	start := make(chan struct{})
	var wg sync.WaitGroup

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				value := fmt.Sprintf("v%d-%d", g, i)
				if err := s.Put(key, value); err != nil {
					t.Errorf("Put(%q, %q) error = %v", key, value, err)
					return
				}
				got, ok := s.Get(key)
				if !ok {
					t.Errorf("Get(%q) = (_, false), want a written value", key)
					return
				}
				if _, valid := allowed[got]; !valid {
					t.Errorf("Get(%q) = %q, want one of the written values", key, got)
					return
				}
			}
		}(g)
	}

	close(start)
	wg.Wait()

	got, ok := s.Get(key)
	if !ok {
		t.Fatalf("Get(%q) = (_, false), want a written value", key)
	}
	if _, valid := allowed[got]; !valid {
		t.Fatalf("Get(%q) = %q, want one of the written values", key, got)
	}
}

func TestConcurrentMixedOperations(t *testing.T) {
	const (
		lanes       = 4
		keysPerLane = 5
		iterations  = 40
	)

	if iterations < keysPerLane {
		t.Fatalf("iterations (%d) must be >= keysPerLane (%d)", iterations, keysPerLane)
	}

	// Each lane owns a disjoint key prefix so every final state is deterministic.
	s := store.New()
	for r := 0; r < lanes; r++ {
		for k := 0; k < keysPerLane; k++ {
			mustPut(t, s, fmt.Sprintf("read-%d-%d", r, k), fmt.Sprintf("read-value-%d-%d", r, k))
		}
	}

	start := make(chan struct{})
	var wg sync.WaitGroup

	for r := 0; r < lanes; r++ {
		wg.Add(3)

		go func(r int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations*keysPerLane; i++ {
				k := i % keysPerLane
				key := fmt.Sprintf("read-%d-%d", r, k)
				want := fmt.Sprintf("read-value-%d-%d", r, k)
				if got, ok := s.Get(key); !ok || got != want {
					t.Errorf("Get(%q) = (%q, %v), want (%q, true)", key, got, ok, want)
					return
				}
			}
		}(r)

		go func(r int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				k := i % keysPerLane
				key := fmt.Sprintf("write-%d-%d", r, k)
				value := fmt.Sprintf("write-value-%d-%d-%d", r, k, i)
				if err := s.Put(key, value); err != nil {
					t.Errorf("Put(%q, %q) error = %v", key, value, err)
					return
				}
				if got, ok := s.Get(key); !ok || got != value {
					t.Errorf("Get(%q) = (%q, %v), want (%q, true)", key, got, ok, value)
					return
				}
			}
		}(r)

		go func(r int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				k := i % keysPerLane
				key := fmt.Sprintf("delete-%d-%d", r, k)
				value := fmt.Sprintf("delete-value-%d-%d-%d", r, k, i)
				if err := s.Put(key, value); err != nil {
					t.Errorf("Put(%q, %q) error = %v", key, value, err)
					return
				}
				existed, err := s.Delete(key)
				if err != nil {
					t.Errorf("Delete(%q) error = %v", key, err)
					return
				}
				if !existed {
					t.Errorf("first Delete(%q) = false, want true", key)
					return
				}
				existed, err = s.Delete(key)
				if err != nil {
					t.Errorf("second Delete(%q) error = %v", key, err)
					return
				}
				if existed {
					t.Errorf("second Delete(%q) = true, want false", key)
					return
				}
				if got, ok := s.Get(key); ok {
					t.Errorf("Get(%q) = (%q, true) after delete, want absent", key, got)
					return
				}
			}
		}(r)
	}

	close(start)
	wg.Wait()

	for r := 0; r < lanes; r++ {
		for k := 0; k < keysPerLane; k++ {
			readKey := fmt.Sprintf("read-%d-%d", r, k)
			wantRead := fmt.Sprintf("read-value-%d-%d", r, k)
			assertGet(t, s, readKey, wantRead, true)

			writeKey := fmt.Sprintf("write-%d-%d", r, k)
			last := 0
			for i := k; i < iterations; i += keysPerLane {
				last = i
			}
			wantWrite := fmt.Sprintf("write-value-%d-%d-%d", r, k, last)
			assertGet(t, s, writeKey, wantWrite, true)

			deleteKey := fmt.Sprintf("delete-%d-%d", r, k)
			assertGet(t, s, deleteKey, "", false)
		}
	}
}

func TestConcurrentSharedKeyPutDeleteGet(t *testing.T) {
	const (
		goroutines = 8
		iterations = 100
		key        = "shared"
	)

	allowed := make(map[string]struct{}, goroutines*iterations)
	for g := 0; g < goroutines; g++ {
		for i := 0; i < iterations; i++ {
			allowed[fmt.Sprintf("v%d-%d", g, i)] = struct{}{}
		}
	}

	s := store.New()
	start := make(chan struct{})
	var wg sync.WaitGroup

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				value := fmt.Sprintf("v%d-%d", g, i)
				if err := s.Put(key, value); err != nil {
					t.Errorf("Put(%q, %q) error = %v", key, value, err)
					return
				}
				if got, ok := s.Get(key); ok {
					if _, valid := allowed[got]; !valid {
						t.Errorf("Get(%q) = %q, want one of the written values", key, got)
						return
					}
				}
				if _, err := s.Delete(key); err != nil {
					t.Errorf("Delete(%q) error = %v", key, err)
					return
				}
			}
			if _, err := s.Delete(key); err != nil {
				t.Errorf("final Delete(%q) error = %v", key, err)
			}
		}(g)
	}

	close(start)
	wg.Wait()

	if got, ok := s.Get(key); ok {
		t.Fatalf("Get(%q) = (%q, true) after all goroutines deleted, want absent", key, got)
	}
}
