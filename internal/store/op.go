package store

import (
	"encoding/json"
	"fmt"
)

const (
	logOpVersionLegacy   = 1
	logOpVersion         = 2
	logOpPut             = "put"
	logOpDelete          = "delete"
	logOpPutVersioned    = "putv"
	logOpDeleteVersioned = "deletev"
)

// logOp is the JSON payload stored in a WAL record. Key and Value are []byte
// so encoding/json base64-encodes arbitrary bytes; using string fields would
// silently replace invalid UTF-8 with U+FFFD. Timestamp and NodeID are only set
// for versioned operations; legacy put/delete records remain unconditional.
type logOp struct {
	Version   int    `json:"v"`
	Op        string `json:"op"`
	Key       []byte `json:"key"`
	Value     []byte `json:"value,omitempty"`
	Timestamp int64  `json:"ts,omitempty"`
	NodeID    string `json:"node,omitempty"`
}

func encodeLogOp(op, key, value string) ([]byte, error) {
	entry := logOp{Version: logOpVersionLegacy, Op: op, Key: []byte(key)}
	if op == logOpPut {
		entry.Value = []byte(value)
	}
	return json.Marshal(entry)
}

func encodeVersionedLogOp(key string, entry Entry) ([]byte, error) {
	op := logOpPutVersioned
	if entry.Tombstone {
		op = logOpDeleteVersioned
	}
	opEntry := logOp{
		Version:   logOpVersion,
		Op:        op,
		Key:       []byte(key),
		Timestamp: entry.Version.Timestamp,
		NodeID:    entry.Version.NodeID,
	}
	if !entry.Tombstone {
		opEntry.Value = []byte(entry.Value)
	}
	return json.Marshal(opEntry)
}

func applyLogOp(payload []byte, data map[string]Entry) error {
	var entry logOp
	if err := json.Unmarshal(payload, &entry); err != nil {
		return fmt.Errorf("decode operation: %w", err)
	}

	switch entry.Version {
	case logOpVersionLegacy:
		if entry.Op != logOpPut && entry.Op != logOpDelete {
			return fmt.Errorf("operation %q requires version %d", entry.Op, logOpVersion)
		}
	case logOpVersion:
		if entry.Op != logOpPutVersioned && entry.Op != logOpDeleteVersioned {
			return fmt.Errorf("operation %q is not supported by version %d", entry.Op, logOpVersion)
		}
	default:
		return fmt.Errorf("unsupported operation version %d", entry.Version)
	}

	key := string(entry.Key)
	switch entry.Op {
	case logOpPut:
		data[key] = Entry{Value: string(entry.Value)}
	case logOpDelete:
		delete(data, key)
	case logOpPutVersioned:
		applyVersioned(data, key, Entry{
			Value:   string(entry.Value),
			Version: Version{Timestamp: entry.Timestamp, NodeID: entry.NodeID},
		})
	case logOpDeleteVersioned:
		applyVersioned(data, key, Entry{
			Version:   Version{Timestamp: entry.Timestamp, NodeID: entry.NodeID},
			Tombstone: true,
		})
	default:
		return fmt.Errorf("unknown operation %q", entry.Op)
	}
	return nil
}

// applyVersioned stores incoming under key only when its version is newer than
// the existing entry. It returns whether the map changed.
func applyVersioned(data map[string]Entry, key string, incoming Entry) bool {
	if incoming.Tombstone {
		incoming.Value = ""
	}
	current, exists := data[key]
	if exists && incoming.Version.Compare(current.Version) <= 0 {
		return false
	}
	data[key] = incoming
	return true
}
