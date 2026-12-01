package raft

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Entry represents a single replicated state machine log entry.
type Entry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command string `json:"command"` // e.g. "SET a 1"
}

// LogStore defines the durable Raft log abstraction.
type LogStore interface {
	Append(entries []Entry) error    // durable append + fsync
	TruncateFrom(index uint64) error // durable truncate (rewrite file)
	Term(index uint64) (uint64, bool)
	LastIndex() uint64
	LastTerm() uint64
	Slice(from, to uint64) []Entry
}

// FileLogStore persists Raft entries as human-inspectable JSONL in log.jsonl.
type FileLogStore struct {
	dir         string
	logPath     string
	entries     []Entry
	beforeFsync func() error // test hook to simulate crash between in-memory append and fsync
}

// NewFileLogStore loads an existing log.jsonl from dir or initializes an empty log.
func NewFileLogStore(dir string) (*FileLogStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create log dir %s: %w", dir, err)
	}
	s := &FileLogStore{
		dir:     dir,
		logPath: filepath.Join(dir, "log.jsonl"),
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *FileLogStore) load() error {
	f, err := os.Open(s.logPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open %s: %w", s.logPath, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var loaded []Entry
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var e Entry
		if err := json.Unmarshal(line, &e); err != nil {
			return fmt.Errorf("decode %s line %d: %w", s.logPath, len(loaded)+1, err)
		}
		expected := uint64(len(loaded) + 1)
		if e.Index != expected {
			return fmt.Errorf("non-contiguous log index in %s: got %d, want %d", s.logPath, e.Index, expected)
		}
		loaded = append(loaded, e)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan %s: %w", s.logPath, err)
	}
	s.entries = loaded
	return nil
}

// Append durably appends contiguous entries to log.jsonl and fsyncs before returning.
func (s *FileLogStore) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}

	nextIdx := s.LastIndex() + 1
	var buf bytes.Buffer
	for i, e := range entries {
		want := nextIdx + uint64(i)
		if e.Index != want {
			return fmt.Errorf("append non-contiguous index: got %d, want %d", e.Index, want)
		}
		b, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("encode log entry %d: %w", e.Index, err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}

	prevLen := len(s.entries)
	s.entries = append(s.entries, entries...)

	// Simulating a crash here must leave the on-disk log at its last durable prefix.
	if s.beforeFsync != nil {
		if err := s.beforeFsync(); err != nil {
			s.entries = s.entries[:prevLen]
			return err
		}
	}

	_, statErr := os.Stat(s.logPath)
	isNewFile := errors.Is(statErr, os.ErrNotExist)

	f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		s.entries = s.entries[:prevLen]
		return fmt.Errorf("open %s for append: %w", s.logPath, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		s.entries = s.entries[:prevLen]
		return fmt.Errorf("stat %s: %w", s.logPath, err)
	}
	prevSize := info.Size()

	rollback := func(cause error) error {
		_ = f.Truncate(prevSize)
		_ = f.Close()
		s.entries = s.entries[:prevLen]
		return cause
	}

	if _, err := f.Write(buf.Bytes()); err != nil {
		return rollback(fmt.Errorf("write %s: %w", s.logPath, err))
	}
	if err := f.Sync(); err != nil {
		return rollback(fmt.Errorf("fsync %s: %w", s.logPath, err))
	}
	if err := f.Close(); err != nil {
		s.entries = s.entries[:prevLen]
		return fmt.Errorf("close %s: %w", s.logPath, err)
	}
	if isNewFile {
		return syncDir(s.dir)
	}
	return nil
}

// TruncateFrom durably removes entries from index (1-based) onward by rewriting log.jsonl atomically.
func (s *FileLogStore) TruncateFrom(index uint64) error {
	if index == 0 {
		return fmt.Errorf("cannot truncate from sentinel index 0")
	}
	if index > s.LastIndex() {
		return nil
	}

	kept := make([]Entry, index-1)
	copy(kept, s.entries[:index-1])

	var buf bytes.Buffer
	for _, e := range kept {
		b, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("encode log entry %d: %w", e.Index, err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}

	if err := atomicWriteFile(s.dir, "log.jsonl", buf.Bytes(), nil); err != nil {
		return err
	}
	s.entries = kept
	return nil
}

// Term returns the term at 1-based index, or (0, false) for index 0 (Raft sentinel) and out-of-range indices.
func (s *FileLogStore) Term(index uint64) (uint64, bool) {
	if index == 0 || index > uint64(len(s.entries)) {
		return 0, false
	}
	return s.entries[index-1].Term, true
}

// LastIndex returns the highest 1-based log index, or 0 if empty.
func (s *FileLogStore) LastIndex() uint64 {
	return uint64(len(s.entries))
}

// LastTerm returns the term of the last log entry, or 0 if empty.
func (s *FileLogStore) LastTerm() uint64 {
	if len(s.entries) == 0 {
		return 0
	}
	return s.entries[len(s.entries)-1].Term
}

// Slice returns a copy of entries in the half-open 1-based range [from, to).
func (s *FileLogStore) Slice(from, to uint64) []Entry {
	if from < 1 {
		from = 1
	}
	maxTo := s.LastIndex() + 1
	if to > maxTo {
		to = maxTo
	}
	if from >= to {
		return nil
	}
	out := make([]Entry, to-from)
	copy(out, s.entries[from-1:to-1])
	return out
}
