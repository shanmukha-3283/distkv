package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
)

const (
	walFileName      = "wal.log"
	snapshotFileName = "snapshot"
	snapshotTempName = "snapshot.tmp"

	snapshotMagic         = "DKVSNAP1"
	snapshotLegacyVersion = 1
	snapshotVersion       = 2
)

type snapshotEntry struct {
	Key       []byte `json:"key"`
	Value     []byte `json:"value"`
	Timestamp int64  `json:"ts,omitempty"`
	NodeID    string `json:"node,omitempty"`
	Tombstone bool   `json:"tombstone,omitempty"`
}

type snapshotPayload struct {
	Version int             `json:"v"`
	Entries []snapshotEntry `json:"entries"`
}

// encodeSnapshot returns magic || CRC32(payload) || JSON payload.
func encodeSnapshot(data map[string]Entry) ([]byte, error) {
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	entries := make([]snapshotEntry, 0, len(keys))
	for _, key := range keys {
		entry := data[key]
		var value []byte
		if !entry.Tombstone {
			value = []byte(entry.Value)
		}
		entries = append(entries, snapshotEntry{
			Key:       []byte(key),
			Value:     value,
			Timestamp: entry.Version.Timestamp,
			NodeID:    entry.Version.NodeID,
			Tombstone: entry.Tombstone,
		})
	}
	payload, err := json.Marshal(snapshotPayload{Version: snapshotVersion, Entries: entries})
	if err != nil {
		return nil, fmt.Errorf("store: encode snapshot: %w", err)
	}

	out := make([]byte, 0, len(snapshotMagic)+4+len(payload))
	out = append(out, snapshotMagic...)
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], crc32.ChecksumIEEE(payload))
	out = append(out, crc[:]...)
	out = append(out, payload...)
	return out, nil
}

func decodeSnapshot(raw []byte) (map[string]Entry, error) {
	prefixLen := len(snapshotMagic) + 4
	if len(raw) < prefixLen || string(raw[:len(snapshotMagic)]) != snapshotMagic {
		return nil, errors.New("store: corrupt snapshot: bad magic or too short")
	}
	wantCRC := binary.BigEndian.Uint32(raw[len(snapshotMagic):prefixLen])
	payload := raw[prefixLen:]
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return nil, errors.New("store: corrupt snapshot: checksum mismatch")
	}

	var snap snapshotPayload
	if err := json.Unmarshal(payload, &snap); err != nil {
		return nil, fmt.Errorf("store: corrupt snapshot: %w", err)
	}
	if snap.Version != snapshotLegacyVersion && snap.Version != snapshotVersion {
		return nil, fmt.Errorf("store: unsupported snapshot version %d", snap.Version)
	}

	data := make(map[string]Entry, len(snap.Entries))
	for _, entry := range snap.Entries {
		decoded := Entry{Value: string(entry.Value)}
		if snap.Version == snapshotVersion {
			decoded.Version = Version{Timestamp: entry.Timestamp, NodeID: entry.NodeID}
			decoded.Tombstone = entry.Tombstone
			if decoded.Tombstone {
				decoded.Value = ""
			}
		}
		data[string(entry.Key)] = decoded
	}
	return data, nil
}

func readSnapshot(path string) (map[string]Entry, int64, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return make(map[string]Entry), 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("store: read snapshot: %w", err)
	}
	data, err := decodeSnapshot(raw)
	if err != nil {
		return nil, 0, err
	}
	return data, int64(len(raw)), nil
}

// writeSnapshot atomically replaces path with a snapshot of data: it writes a
// temp file, fsyncs it, renames it into place, and fsyncs the directory.
func writeSnapshot(path string, data map[string]Entry) (err error) {
	raw, err := encodeSnapshot(data)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmpPath := filepath.Join(dir, snapshotTempName)

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("store: create snapshot temp file: %w", err)
	}
	removeTemp := true
	defer func() {
		if f != nil {
			_ = f.Close()
		}
		if removeTemp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(raw); err != nil {
		return fmt.Errorf("store: write snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("store: sync snapshot: %w", err)
	}
	closeErr := f.Close()
	f = nil
	if closeErr != nil {
		return fmt.Errorf("store: close snapshot: %w", closeErr)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("store: rename snapshot: %w", err)
	}
	removeTemp = false
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("store: sync data directory: %w", err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open directory %s: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync directory %s: %w", dir, err)
	}
	return nil
}
