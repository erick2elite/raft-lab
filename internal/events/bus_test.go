package events

import "testing"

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
