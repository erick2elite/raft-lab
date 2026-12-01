package raft

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStateStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()

	store, err := NewStateStore(dir)
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}

	got, err := store.Load()
	if err != nil {
		t.Fatalf("initial Load: %v", err)
	}
	if got.CurrentTerm != 0 || got.VotedFor != nil {
		t.Fatalf("expected zero initial state, got %+v", got)
	}

	candidate := 2
	want := PersistentState{CurrentTerm: 7, VotedFor: &candidate}
	if err := store.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}

	reopened, err := NewStateStore(dir)
	if err != nil {
		t.Fatalf("reopen NewStateStore: %v", err)
	}
	got, err = reopened.Load()
	if err != nil {
		t.Fatalf("Load after Save: %v", err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor == nil || *got.VotedFor != candidate {
		t.Fatalf("got %+v, want term=%d votedFor=%d", got, want.CurrentTerm, candidate)
	}

	// Clearing VotedFor on a new term must persist nil cleanly.
	want2 := PersistentState{CurrentTerm: 8, VotedFor: nil}
	if err := reopened.Save(want2); err != nil {
		t.Fatalf("Save term 8: %v", err)
	}
	got2, err := reopened.Load()
	if err != nil {
		t.Fatalf("Load term 8: %v", err)
	}
	if got2.CurrentTerm != 8 || got2.VotedFor != nil {
		t.Fatalf("got %+v, want term=8 votedFor=nil", got2)
	}
}

func TestStateStoreCrashBeforeRenameKeepsPriorState(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStateStore(dir)
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}

	v1 := 1
	if err := store.Save(PersistentState{CurrentTerm: 3, VotedFor: &v1}); err != nil {
		t.Fatalf("Save initial: %v", err)
	}

	crashErr := errors.New("simulated crash before rename")
	store.beforeRename = func() error { return crashErr }

	v2 := 4
	if err := store.Save(PersistentState{CurrentTerm: 4, VotedFor: &v2}); !errors.Is(err, crashErr) {
		t.Fatalf("expected simulated crash error, got %v", err)
	}

	reopened, err := NewStateStore(dir)
	if err != nil {
		t.Fatalf("reopen NewStateStore: %v", err)
	}
	got, err := reopened.Load()
	if err != nil {
		t.Fatalf("Load after crash: %v", err)
	}
	if got.CurrentTerm != 3 || got.VotedFor == nil || *got.VotedFor != 1 {
		t.Fatalf("expected prior durable state (term=3, votedFor=1), got %+v", got)
	}
}

func TestFileLogStoreSentinelAndRoundTrip(t *testing.T) {
	dir := t.TempDir()
	logStore, err := NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("NewFileLogStore: %v", err)
	}

	// Raft sentinel: index 0 always reports (0, false).
	if term, ok := logStore.Term(0); term != 0 || ok {
		t.Fatalf("Term(0) = (%d, %v), want (0, false)", term, ok)
	}
	if logStore.LastIndex() != 0 || logStore.LastTerm() != 0 {
		t.Fatalf("empty log LastIndex=%d LastTerm=%d, want 0, 0", logStore.LastIndex(), logStore.LastTerm())
	}

	entries := []Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
		{Index: 2, Term: 1, Command: "SET b 2"},
		{Index: 3, Term: 2, Command: "SET c 3"},
	}
	if err := logStore.Append(entries); err != nil {
		t.Fatalf("Append: %v", err)
	}

	if logStore.LastIndex() != 3 || logStore.LastTerm() != 2 {
		t.Fatalf("LastIndex=%d LastTerm=%d, want 3, 2", logStore.LastIndex(), logStore.LastTerm())
	}
	if term, ok := logStore.Term(0); term != 0 || ok {
		t.Fatalf("non-empty Term(0) = (%d, %v), want (0, false)", term, ok)
	}
	if term, ok := logStore.Term(2); !ok || term != 1 {
		t.Fatalf("Term(2) = (%d, %v), want (1, true)", term, ok)
	}
	if term, ok := logStore.Term(99); ok || term != 0 {
		t.Fatalf("Term(99) = (%d, %v), want (0, false)", term, ok)
	}

	// Slice returns [from, to) and must be isolated from caller mutation.
	gotSlice := logStore.Slice(2, 4)
	if len(gotSlice) != 2 || gotSlice[0].Index != 2 || gotSlice[1].Index != 3 {
		t.Fatalf("Slice(2, 4) = %+v, want indices 2,3", gotSlice)
	}
	gotSlice[0].Command = "MUTATED"

	// Reload from disk and verify log.jsonl is human-inspectable JSONL.
	raw, err := os.ReadFile(filepath.Join(dir, "log.jsonl"))
	if err != nil {
		t.Fatalf("ReadFile log.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 JSONL lines, got %d:\n%s", len(lines), string(raw))
	}

	reopened, err := NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("reopen NewFileLogStore: %v", err)
	}
	reloaded := reopened.Slice(1, 4)
	if len(reloaded) != 3 || reloaded[1].Command != "SET b 2" {
		t.Fatalf("unexpected reloaded entries: %+v", reloaded)
	}
}

func TestFileLogStoreTruncateDurable(t *testing.T) {
	dir := t.TempDir()
	logStore, err := NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("NewFileLogStore: %v", err)
	}

	if err := logStore.Append([]Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
		{Index: 2, Term: 1, Command: "SET b 2"},
		{Index: 3, Term: 2, Command: "SET c 3"},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	// Truncating past end is a no-op.
	if err := logStore.TruncateFrom(4); err != nil {
		t.Fatalf("TruncateFrom(4): %v", err)
	}
	if logStore.LastIndex() != 3 {
		t.Fatalf("LastIndex after no-op truncate = %d, want 3", logStore.LastIndex())
	}

	// Truncate from index 2 -> keeps only index 1.
	if err := logStore.TruncateFrom(2); err != nil {
		t.Fatalf("TruncateFrom(2): %v", err)
	}
	if logStore.LastIndex() != 1 || logStore.LastTerm() != 1 {
		t.Fatalf("after TruncateFrom(2): LastIndex=%d LastTerm=%d, want 1, 1", logStore.LastIndex(), logStore.LastTerm())
	}

	reopened, err := NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("reopen NewFileLogStore: %v", err)
	}
	if reopened.LastIndex() != 1 {
		t.Fatalf("reopened LastIndex = %d, want 1", reopened.LastIndex())
	}
}

func TestFileLogStoreCrashBeforeFsyncPreservesDurablePrefix(t *testing.T) {
	dir := t.TempDir()
	logStore, err := NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("NewFileLogStore: %v", err)
	}

	if err := logStore.Append([]Entry{
		{Index: 1, Term: 1, Command: "SET a 1"},
		{Index: 2, Term: 1, Command: "SET b 2"},
	}); err != nil {
		t.Fatalf("Append durable prefix: %v", err)
	}

	crashErr := errors.New("simulated power loss before fsync")
	logStore.beforeFsync = func() error { return crashErr }

	err = logStore.Append([]Entry{
		{Index: 3, Term: 2, Command: "SET c 3"},
	})
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}

	// Restart: new FileLogStore reads log.jsonl from disk.
	restarted, err := NewFileLogStore(dir)
	if err != nil {
		t.Fatalf("restart NewFileLogStore: %v", err)
	}
	if restarted.LastIndex() != 2 || restarted.LastTerm() != 1 {
		t.Fatalf("restarted log LastIndex=%d LastTerm=%d, want 2, 1", restarted.LastIndex(), restarted.LastTerm())
	}
	got := restarted.Slice(1, 3)
	if len(got) != 2 || got[1].Command != "SET b 2" {
		t.Fatalf("restarted entries = %+v, want durable prefix of 2 entries", got)
	}
}
