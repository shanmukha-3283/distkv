package store

import (
	"encoding/json"
	"fmt"
)

const (
	logOpVersion = 1
	logOpPut     = "put"
	logOpDelete  = "delete"
)

// logOp is the JSON payload stored in a WAL record. Key and Value are []byte
// so encoding/json base64-encodes arbitrary bytes; using string fields would
// silently replace invalid UTF-8 with U+FFFD.
type logOp struct {
	Version int    `json:"v"`
	Op      string `json:"op"`
	Key     []byte `json:"key"`
	Value   []byte `json:"value,omitempty"`
}

func encodeLogOp(op, key, value string) ([]byte, error) {
	entry := logOp{Version: logOpVersion, Op: op, Key: []byte(key)}
	if op == logOpPut {
		entry.Value = []byte(value)
	}
	return json.Marshal(entry)
}

func applyLogOp(payload []byte, data map[string]string) error {
	var entry logOp
	if err := json.Unmarshal(payload, &entry); err != nil {
		return fmt.Errorf("decode operation: %w", err)
	}
	if entry.Version != logOpVersion {
		return fmt.Errorf("unsupported operation version %d", entry.Version)
	}

	switch entry.Op {
	case logOpPut:
		data[string(entry.Key)] = string(entry.Value)
	case logOpDelete:
		delete(data, string(entry.Key))
	default:
		return fmt.Errorf("unknown operation %q", entry.Op)
	}
	return nil
}
