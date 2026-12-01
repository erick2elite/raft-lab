package events

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBusMonotonicSeqAndRingReplay(t *testing.T) {
	bus := NewBus(3)
	ch, unsub := bus.Subscribe(8)
	defer unsub()

	for i := 0; i < 5; i++ {
		bus.Emit(Event{Node: i, Type: "state_change", Term: uint64(i + 1)})
	}

	tail := bus.Tail(2)
	if len(tail) != 2 || tail[0].Seq != 4 || tail[1].Seq != 5 {
		t.Fatalf("unexpected tail: %+v", tail)
	}

	all := bus.All()
	if len(all) != 3 || all[0].Seq != 3 || all[2].Seq != 5 {
		t.Fatalf("unexpected ring contents: %+v", all)
	}

	for wantSeq := uint64(1); wantSeq <= 5; wantSeq++ {
		ev := <-ch
		if ev.Seq != wantSeq {
			t.Fatalf("subscriber got seq %d, want %d", ev.Seq, wantSeq)
		}
	}
}

func TestEventZeroPeerSerializedInJSON(t *testing.T) {
	rpcEv := Event{Node: 0, Type: "append_entries", Term: 1, From: Peer(0), To: Peer(1)}
	b, err := json.Marshal(rpcEv)
	if err != nil {
		t.Fatalf("Marshal rpcEv: %v", err)
	}
	s := string(b)
	if !strings.Contains(s, `"from":0`) || !strings.Contains(s, `"to":1`) {
		t.Fatalf("expected from:0 and to:1 in JSON, got %s", s)
	}

	nonRPCEv := Event{Node: 0, Type: "state_change", Term: 1}
	b2, err := json.Marshal(nonRPCEv)
	if err != nil {
		t.Fatalf("Marshal nonRPCEv: %v", err)
	}
	s2 := string(b2)
	if strings.Contains(s2, `"from"`) || strings.Contains(s2, `"to"`) {
		t.Fatalf("expected non-RPC event to omit from/to, got %s", s2)
	}
}
