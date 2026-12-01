package raft

import (
	"fmt"
	"strings"
)

// KVDelta describes a single key-value mutation produced by applying a log entry.
type KVDelta struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Deleted bool   `json:"deleted,omitempty"`
}

// KV is the derived in-memory key-value state machine owned by a Node's tick goroutine.
type KV struct {
	data map[string]string
}

// NewKV creates an empty in-memory KV store.
func NewKV() *KV {
	return &KV{data: make(map[string]string)}
}

// Apply executes a replicated command (currently "SET <key> <value>" or "DEL <key>").
func (k *KV) Apply(command string) (KVDelta, error) {
	parts := strings.SplitN(strings.TrimSpace(command), " ", 3)
	if len(parts) == 0 || parts[0] == "" {
		return KVDelta{}, fmt.Errorf("empty command")
	}
	op := strings.ToUpper(parts[0])
	switch op {
	case "SET":
		if len(parts) < 3 || parts[1] == "" {
			return KVDelta{}, fmt.Errorf("invalid SET command %q: expected SET <key> <value>", command)
		}
		k.data[parts[1]] = parts[2]
		return KVDelta{Key: parts[1], Value: parts[2]}, nil
	case "DEL":
		if len(parts) != 2 || parts[1] == "" {
			return KVDelta{}, fmt.Errorf("invalid DEL command %q: expected DEL <key>", command)
		}
		delete(k.data, parts[1])
		return KVDelta{Key: parts[1], Deleted: true}, nil
	default:
		return KVDelta{}, fmt.Errorf("unknown command %q", command)
	}
}

// Snapshot returns an isolated copy of the current key-value map.
func (k *KV) Snapshot() map[string]string {
	out := make(map[string]string, len(k.data))
	for key, val := range k.data {
		out[key] = val
	}
	return out

}
