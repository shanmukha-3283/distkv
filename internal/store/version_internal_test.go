package store

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"reflect"
	"strings"
	"testing"

	"distkv/internal/wal"
)

func TestFailedVersionedWALAppendLeavesMapUnchanged(t *testing.T) {
	s, err := Open(t.TempDir(), Options{SyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	v1 := Version{Timestamp: 100, NodeID: "a"}
	if applied, err := s.PutVersioned("alpha", Entry{Value: "one", Version: v1}); err != nil || !applied {
		t.Fatalf("PutVersioned(alpha) = (%v, %v), want (true, nil)", applied, err)
	}

	// Close the WAL behind the store's back so the next new append fails.
	if err := s.wal.Close(); err != nil {
		t.Fatalf("wal.Close() error = %v", err)
	}

	v2 := Version{Timestamp: 200, NodeID: "a"}
	if applied, err := s.PutVersioned("beta", Entry{Value: "two", Version: v2}); err == nil || applied {
		t.Fatalf("PutVersioned(beta) = (%v, %v), want (false, non-nil error)", applied, err)
	}
	if _, ok := s.GetVersioned("beta"); ok {
		t.Fatal("beta is present after failed WAL append")
	}

	// A stale versioned write is rejected without touching the WAL.
	if applied, err := s.PutVersioned("alpha", Entry{Value: "old", Version: Version{Timestamp: 50, NodeID: "z"}}); err != nil || applied {
		t.Fatalf("PutVersioned(stale alpha) = (%v, %v), want (false, nil)", applied, err)
	}
	if got, ok := s.GetVersioned("alpha"); !ok || got.Value != "one" || got.Version != v1 {
		t.Fatalf("GetVersioned(alpha) = (%+v, %v), want (one, v1)", got, ok)
	}

	if applied, err := s.DeleteVersioned("gamma", v2); err == nil || applied {
		t.Fatalf("DeleteVersioned(gamma) = (%v, %v), want (false, non-nil error)", applied, err)
	}
	if _, ok := s.GetVersioned("gamma"); ok {
		t.Fatal("gamma tombstone is present after failed WAL append")
	}

	if err := s.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
}

func TestDecodeLegacySnapshot(t *testing.T) {
	payload, err := json.Marshal(snapshotPayload{
		Version: snapshotLegacyVersion,
		Entries: []snapshotEntry{{Key: []byte("alpha"), Value: []byte("one")}},
	})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	data, err := decodeSnapshot(rawSnapshot(payload))
	if err != nil {
		t.Fatalf("decodeSnapshot() error = %v", err)
	}
	want := map[string]Entry{"alpha": {Value: "one"}}
	if !reflect.DeepEqual(data, want) {
		t.Fatalf("decodeSnapshot() = %+v, want %+v", data, want)
	}
}

func TestEncodeDecodeVersionedSnapshot(t *testing.T) {
	want := map[string]Entry{
		"live":    {Value: "v", Version: Version{Timestamp: 10, NodeID: "a"}},
		"deleted": {Version: Version{Timestamp: 20, NodeID: "b"}, Tombstone: true},
		"empty":   {Value: "", Version: Version{Timestamp: 30, NodeID: "c"}},
	}
	raw, err := encodeSnapshot(want)
	if err != nil {
		t.Fatalf("encodeSnapshot() error = %v", err)
	}
	got, err := decodeSnapshot(raw)
	if err != nil {
		t.Fatalf("decodeSnapshot() error = %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decodeSnapshot(encodeSnapshot()) = %+v, want %+v", got, want)
	}
}

func TestDecodeSnapshotRejectsUnknownVersion(t *testing.T) {
	payload, err := json.Marshal(snapshotPayload{Version: 99})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if _, err := decodeSnapshot(rawSnapshot(payload)); err == nil || !strings.Contains(err.Error(), "unsupported snapshot version") {
		t.Fatalf("decodeSnapshot(version 99) error = %v, want unsupported snapshot version", err)
	}
}

func TestApplyLogOpLegacyAndVersioned(t *testing.T) {
	data := map[string]Entry{}
	legacyPut := []byte(`{"v":1,"op":"put","key":"aw==","value":"dg=="}`)
	if err := applyLogOp(legacyPut, data); err != nil {
		t.Fatalf("applyLogOp(legacy put) error = %v", err)
	}
	if got := data["k"]; got.Value != "v" || got.Version != (Version{}) || got.Tombstone {
		t.Fatalf("after legacy put data[k] = %+v, want unversioned value v", got)
	}
	legacyDelete := []byte(`{"v":1,"op":"delete","key":"aw=="}`)
	if err := applyLogOp(legacyDelete, data); err != nil {
		t.Fatalf("applyLogOp(legacy delete) error = %v", err)
	}
	if _, ok := data["k"]; ok {
		t.Fatal("legacy delete left key in map")
	}

	data = map[string]Entry{}
	apply := func(entry Entry) {
		t.Helper()
		payload, err := encodeVersionedLogOp("k", entry)
		if err != nil {
			t.Fatalf("encodeVersionedLogOp(%+v) error = %v", entry, err)
		}
		if err := applyLogOp(payload, data); err != nil {
			t.Fatalf("applyLogOp(%+v) error = %v", entry, err)
		}
	}

	first := Entry{Value: "one", Version: Version{Timestamp: 100, NodeID: "a"}}
	apply(first)
	if got := data["k"]; got != first {
		t.Fatalf("after first put data[k] = %+v, want %+v", got, first)
	}
	apply(Entry{Value: "old", Version: Version{Timestamp: 50, NodeID: "z"}})
	if got := data["k"]; got != first {
		t.Fatalf("after stale put data[k] = %+v, want %+v", got, first)
	}
	apply(Entry{Value: "other", Version: Version{Timestamp: 100, NodeID: "a"}})
	if got := data["k"]; got != first {
		t.Fatalf("after equal put data[k] = %+v, want %+v", got, first)
	}

	tombstone := Entry{Version: Version{Timestamp: 200, NodeID: "a"}, Tombstone: true}
	apply(tombstone)
	if got := data["k"]; got != tombstone {
		t.Fatalf("after delete data[k] = %+v, want %+v", got, tombstone)
	}
	apply(Entry{Value: "resurrect", Version: Version{Timestamp: 150, NodeID: "z"}})
	if got := data["k"]; got != tombstone {
		t.Fatalf("after stale resurrect data[k] = %+v, want tombstone %+v", got, tombstone)
	}
}

func TestVersionedLogOpUsesVersion2(t *testing.T) {
	payload, err := encodeVersionedLogOp("k", Entry{Value: "v", Version: Version{Timestamp: 5, NodeID: "n"}})
	if err != nil {
		t.Fatalf("encodeVersionedLogOp(put) error = %v", err)
	}
	var op logOp
	if err := json.Unmarshal(payload, &op); err != nil {
		t.Fatalf("json.Unmarshal(put) error = %v", err)
	}
	if op.Version != 2 || op.Op != logOpPutVersioned || string(op.Value) != "v" || op.Timestamp != 5 || op.NodeID != "n" {
		t.Fatalf("encoded put op = %+v, want version 2 putv", op)
	}

	payload, err = encodeVersionedLogOp("k", Entry{Version: Version{Timestamp: 6, NodeID: "n"}, Tombstone: true})
	if err != nil {
		t.Fatalf("encodeVersionedLogOp(delete) error = %v", err)
	}
	op = logOp{}
	if err := json.Unmarshal(payload, &op); err != nil {
		t.Fatalf("json.Unmarshal(delete) error = %v", err)
	}
	if op.Version != 2 || op.Op != logOpDeleteVersioned || len(op.Value) != 0 || op.Timestamp != 6 || op.NodeID != "n" {
		t.Fatalf("encoded delete op = %+v, want version 2 deletev without value", op)
	}
}

func TestApplyLogOpRejectsVersionOpMismatch(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr string
	}{
		{name: "versioned op with version 1", payload: `{"v":1,"op":"putv","key":"aw=="}`, wantErr: "requires version 2"},
		{name: "raw op with version 2", payload: `{"v":2,"op":"put","key":"aw=="}`, wantErr: "not supported by version 2"},
		{name: "unknown version", payload: `{"v":99,"op":"put","key":"aw=="}`, wantErr: "unsupported operation version 99"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data := map[string]Entry{}
			err := applyLogOp([]byte(tc.payload), data)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("applyLogOp() error = %v, want containing %q", err, tc.wantErr)
			}
			if len(data) != 0 {
				t.Fatalf("applyLogOp() left data = %+v, want empty", data)
			}
		})
	}
}

func TestSnapshotNormalizesTombstoneValue(t *testing.T) {
	snap := snapshotPayload{
		Version: snapshotVersion,
		Entries: []snapshotEntry{{
			Key:       []byte("k"),
			Value:     []byte("should-not-survive"),
			Timestamp: 7,
			NodeID:    "n",
			Tombstone: true,
		}},
	}
	payload, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	decoded, err := decodeSnapshot(rawSnapshot(payload))
	if err != nil {
		t.Fatalf("decodeSnapshot() error = %v", err)
	}
	want := Entry{Version: Version{Timestamp: 7, NodeID: "n"}, Tombstone: true}
	if got := decoded["k"]; got != want {
		t.Fatalf("decodeSnapshot() tombstone = %+v, want normalized %+v", got, want)
	}

	encoded, err := encodeSnapshot(map[string]Entry{
		"k": {Value: "ignored", Version: Version{Timestamp: 8, NodeID: "n"}, Tombstone: true},
	})
	if err != nil {
		t.Fatalf("encodeSnapshot() error = %v", err)
	}
	roundTrip, err := decodeSnapshot(encoded)
	if err != nil {
		t.Fatalf("decodeSnapshot(round trip) error = %v", err)
	}
	want = Entry{Version: Version{Timestamp: 8, NodeID: "n"}, Tombstone: true}
	if got := roundTrip["k"]; got != want {
		t.Fatalf("snapshot round-trip tombstone = %+v, want normalized %+v", got, want)
	}
}

func rawSnapshot(payload []byte) []byte {
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], crc32.ChecksumIEEE(payload))
	raw := make([]byte, 0, len(snapshotMagic)+len(crc)+len(payload))
	raw = append(raw, snapshotMagic...)
	raw = append(raw, crc[:]...)
	raw = append(raw, payload...)
	return raw
}
