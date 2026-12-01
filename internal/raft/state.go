package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// Role represents a Raft node's current state machine role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// PersistentState holds Figure 2 durable state that must be fsynced before
// responding to any RPC that depends on it (Preventing double-votes on restart).
type PersistentState struct {
	CurrentTerm uint64 `json:"current_term"`
	VotedFor    *int   `json:"voted_for"` // nil = none
}

// VolatileState holds Figure 2 volatile state rebuilt from 0 on restart.
type VolatileState struct {
	CommitIndex uint64
	LastApplied uint64
}

// LeaderState holds Figure 2 volatile leader tracking state, reinitialized on election.
type LeaderState struct {
	NextIndex  map[int]uint64
	MatchIndex map[int]uint64
}

// StateStore persists PersistentState atomically to meta.json.
type StateStore struct {
	dir          string
	metaPath     string
	beforeRename func() error // test hook to simulate crash before atomic rename
}

// NewStateStore prepares a StateStore rooted at dir.
func NewStateStore(dir string) (*StateStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create state dir %s: %w", dir, err)
	}
	return &StateStore{
		dir:      dir,
		metaPath: filepath.Join(dir, "meta.json"),
	}, nil
}

// Load reads meta.json from disk, returning zero PersistentState if it does not exist yet.
func (s *StateStore) Load() (PersistentState, error) {
	data, err := os.ReadFile(s.metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return PersistentState{}, nil
		}
		return PersistentState{}, fmt.Errorf("read %s: %w", s.metaPath, err)
	}
	var st PersistentState
	if err := json.Unmarshal(data, &st); err != nil {
		return PersistentState{}, fmt.Errorf("decode %s: %w", s.metaPath, err)
	}
	return st, nil
}

// Save atomically writes and fsyncs meta.json so partial writes never corrupt state.
func (s *StateStore) Save(st PersistentState) error {
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("encode persistent state: %w", err)
	}
	data = append(data, '\n')
	return atomicWriteFile(s.dir, "meta.json", data, s.beforeRename)
}

// atomicWriteFile writes temp -> fsync file -> rename -> fsync directory.
// Rename atomically swaps the directory entry; syncing the directory makes the rename durable.
func atomicWriteFile(dir, filename string, data []byte, beforeRename func() error) error {
	targetPath := filepath.Join(dir, filename)
	tmpPath := targetPath + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open temp file %s: %w", tmpPath, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp file %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("fsync temp file %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp file %s: %w", tmpPath, err)
	}

	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			return err
		}
	}

	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmpPath, targetPath, err)
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	// Windows rejects FlushFileBuffers on directory handles without backup privileges.
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open dir %s for sync: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("fsync dir %s: %w", dir, err)
	}
	return nil
}
