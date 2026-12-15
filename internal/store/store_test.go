package store_test

import (
	"errors"
	"testing"

	"distkv/internal/store"
)

func TestStoreSemantics(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T, s *store.Store)
	}{
		{
			name: "missing key",
			run: func(t *testing.T, s *store.Store) {
				assertGet(t, s, "missing", "", false)
			},
		},
		{
			name: "put and get",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				assertGet(t, s, "alpha", "one", true)
			},
		},
		{
			name: "overwrite",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				mustPut(t, s, "alpha", "two")
				assertGet(t, s, "alpha", "two", true)
			},
		},
		{
			name: "empty value",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "blank", "")
				assertGet(t, s, "blank", "", true)
			},
		},
		{
			name: "overwrite with empty value",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				mustPut(t, s, "alpha", "")
				assertGet(t, s, "alpha", "", true)
			},
		},
		{
			name: "empty key",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "", "value")
				assertGet(t, s, "", "value", true)
			},
		},
		{
			name: "opaque strings",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, " key ", " value\nwith bytes ")
				assertGet(t, s, " key ", " value\nwith bytes ", true)
				assertGet(t, s, "key", "", false)
			},
		},
		{
			name: "delete existing key",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				mustDelete(t, s, "alpha", true)
				assertGet(t, s, "alpha", "", false)
			},
		},
		{
			name: "delete missing key",
			run: func(t *testing.T, s *store.Store) {
				mustDelete(t, s, "missing", false)
			},
		},
		{
			name: "delete is idempotent",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				mustDelete(t, s, "alpha", true)
				mustDelete(t, s, "alpha", false)
				assertGet(t, s, "alpha", "", false)
			},
		},
		{
			name: "put after delete",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				mustDelete(t, s, "alpha", true)
				mustPut(t, s, "alpha", "two")
				assertGet(t, s, "alpha", "two", true)
			},
		},
		{
			name: "keys are isolated",
			run: func(t *testing.T, s *store.Store) {
				mustPut(t, s, "alpha", "one")
				mustPut(t, s, "beta", "two")
				mustDelete(t, s, "alpha", true)
				assertGet(t, s, "alpha", "", false)
				assertGet(t, s, "beta", "two", true)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, store.New())
		})
	}
}

func TestZeroValueStore(t *testing.T) {
	var s store.Store

	assertGet(t, &s, "alpha", "", false)
	mustDelete(t, &s, "missing", false)
	mustPut(t, &s, "alpha", "one")
	assertGet(t, &s, "alpha", "one", true)
	mustDelete(t, &s, "alpha", true)
	assertGet(t, &s, "alpha", "", false)
}

func TestStoresAreIndependent(t *testing.T) {
	a := store.New()
	b := store.New()

	mustPut(t, a, "alpha", "one")
	assertGet(t, b, "alpha", "", false)

	mustPut(t, b, "alpha", "two")
	assertGet(t, a, "alpha", "one", true)
	assertGet(t, b, "alpha", "two", true)
}

func TestInMemoryStoreLifecycle(t *testing.T) {
	s := store.New()
	mustPut(t, s, "alpha", "one")

	if err := s.Compact(); !errors.Is(err, store.ErrNotDurable) {
		t.Fatalf("Compact() on in-memory store error = %v, want ErrNotDurable", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if err := s.Put("beta", "two"); !errors.Is(err, store.ErrClosed) {
		t.Errorf("Put() after Close error = %v, want ErrClosed", err)
	}
	if _, err := s.Delete("alpha"); !errors.Is(err, store.ErrClosed) {
		t.Errorf("Delete() after Close error = %v, want ErrClosed", err)
	}
	if err := s.Compact(); !errors.Is(err, store.ErrClosed) {
		t.Errorf("Compact() after Close error = %v, want ErrClosed", err)
	}
	assertGet(t, s, "alpha", "one", true)
}

func assertGet(t *testing.T, s *store.Store, key, wantValue string, wantOK bool) {
	t.Helper()

	gotValue, gotOK := s.Get(key)
	if gotValue != wantValue || gotOK != wantOK {
		t.Errorf("Get(%q) = (%q, %v), want (%q, %v)", key, gotValue, gotOK, wantValue, wantOK)
	}
}

func mustPut(t *testing.T, s *store.Store, key, value string) {
	t.Helper()
	if err := s.Put(key, value); err != nil {
		t.Fatalf("Put(%q, %q) error = %v", key, value, err)
	}
}

func mustDelete(t *testing.T, s *store.Store, key string, wantExisted bool) {
	t.Helper()
	existed, err := s.Delete(key)
	if err != nil {
		t.Fatalf("Delete(%q) error = %v", key, err)
	}
	if existed != wantExisted {
		t.Fatalf("Delete(%q) existed = %v, want %v", key, existed, wantExisted)
	}
}

func mustCompact(t *testing.T, s *store.Store) {
	t.Helper()
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact() error = %v", err)
	}
}

func mustClose(t *testing.T, s *store.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}
