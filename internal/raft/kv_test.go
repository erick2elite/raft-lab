package raft

import "testing"

func TestKVApplyAndSnapshot(t *testing.T) {
	kv := NewKV()

	delta, err := kv.Apply("SET alpha 1")
	if err != nil {
		t.Fatalf("Apply SET alpha 1: %v", err)
	}
	if delta.Key != "alpha" || delta.Value != "1" {
		t.Fatalf("unexpected delta: %+v", delta)
	}

	delta, err = kv.Apply("SET greeting hello world")
	if err != nil {
		t.Fatalf("Apply SET greeting: %v", err)
	}
	if delta.Key != "greeting" || delta.Value != "hello world" {
		t.Fatalf("unexpected delta: %+v", delta)
	}

	// Overwrite existing key.
	if _, err := kv.Apply("SET alpha 42"); err != nil {
		t.Fatalf("Apply overwrite: %v", err)
	}

	snap := kv.Snapshot()
	if snap["alpha"] != "42" || snap["greeting"] != "hello world" {
		t.Fatalf("unexpected KV snapshot: %+v", snap)
	}

	// Mutating snapshot must not affect internal KV state.
	snap["alpha"] = "mutated"
	if kv.Snapshot()["alpha"] != "42" {
		t.Fatalf("snapshot mutation leaked into KV")
	}

	if _, err := kv.Apply("GET alpha"); err == nil {
		t.Fatalf("expected error for unsupported command")
	}
}
