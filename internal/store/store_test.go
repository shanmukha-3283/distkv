package store_test

import (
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
				s.Put("alpha", "one")
				assertGet(t, s, "alpha", "one", true)
			},
		},
		{
			name: "overwrite",
			run: func(t *testing.T, s *store.Store) {
				s.Put("alpha", "one")
				s.Put("alpha", "two")
				assertGet(t, s, "alpha", "two", true)
			},
		},
		{
			name: "empty value",
			run: func(t *testing.T, s *store.Store) {
				s.Put("blank", "")
				assertGet(t, s, "blank", "", true)
			},
		},
		{
			name: "overwrite with empty value",
			run: func(t *testing.T, s *store.Store) {
				s.Put("alpha", "one")
				s.Put("alpha", "")
				assertGet(t, s, "alpha", "", true)
			},
		},
		{
			name: "empty key",
			run: func(t *testing.T, s *store.Store) {
				s.Put("", "value")
				assertGet(t, s, "", "value", true)
			},
		},
		{
			name: "opaque strings",
			run: func(t *testing.T, s *store.Store) {
				s.Put(" key ", " value\nwith bytes ")
				assertGet(t, s, " key ", " value\nwith bytes ", true)
				assertGet(t, s, "key", "", false)
			},
		},
		{
			name: "delete existing key",
			run: func(t *testing.T, s *store.Store) {
				s.Put("alpha", "one")
				if !s.Delete("alpha") {
					t.Fatal(`Delete("alpha") = false, want true`)
				}
				assertGet(t, s, "alpha", "", false)
			},
		},
		{
			name: "delete missing key",
			run: func(t *testing.T, s *store.Store) {
				if s.Delete("missing") {
					t.Fatal(`Delete("missing") = true, want false`)
				}
			},
		},
		{
			name: "delete is idempotent",
			run: func(t *testing.T, s *store.Store) {
				s.Put("alpha", "one")
				if !s.Delete("alpha") {
					t.Fatal("first Delete = false, want true")
				}
				if s.Delete("alpha") {
					t.Fatal("second Delete = true, want false")
				}
				assertGet(t, s, "alpha", "", false)
			},
		},
		{
			name: "put after delete",
			run: func(t *testing.T, s *store.Store) {
				s.Put("alpha", "one")
				if !s.Delete("alpha") {
					t.Fatal("Delete = false, want true")
				}
				s.Put("alpha", "two")
				assertGet(t, s, "alpha", "two", true)
			},
		},
		{
			name: "keys are isolated",
			run: func(t *testing.T, s *store.Store) {
				s.Put("alpha", "one")
				s.Put("beta", "two")
				if !s.Delete("alpha") {
					t.Fatal(`Delete("alpha") = false, want true`)
				}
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
	if s.Delete("missing") {
		t.Fatal(`Delete("missing") on zero value = true, want false`)
	}
	s.Put("alpha", "one")
	assertGet(t, &s, "alpha", "one", true)
	if !s.Delete("alpha") {
		t.Fatal(`Delete("alpha") = false, want true`)
	}
	assertGet(t, &s, "alpha", "", false)
}

func TestStoresAreIndependent(t *testing.T) {
	a := store.New()
	b := store.New()

	a.Put("alpha", "one")
	assertGet(t, b, "alpha", "", false)

	b.Put("alpha", "two")
	assertGet(t, a, "alpha", "one", true)
	assertGet(t, b, "alpha", "two", true)
}

func assertGet(t *testing.T, s *store.Store, key, wantValue string, wantOK bool) {
	t.Helper()

	gotValue, gotOK := s.Get(key)
	if gotValue != wantValue || gotOK != wantOK {
		t.Errorf("Get(%q) = (%q, %v), want (%q, %v)", key, gotValue, gotOK, wantValue, wantOK)
	}
}
