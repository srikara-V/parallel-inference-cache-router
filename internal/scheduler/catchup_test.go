package scheduler

import (
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
)

func TestCatchUpKeepsInFlightReservationVisible(t *testing.T) {
	now := time.Unix(0, 0)
	p := &Planner{
		Policy: Policy{BlockSize: 32, ReplicaLimit: 1, Prefill: time.Microsecond, Decode: time.Millisecond, Aging: time.Millisecond, Name: "full"},
		Workers: map[uint32]*Worker{
			1: {ID: 1, Capacity: 4096, Limit: 16},
			2: {ID: 2, Capacity: 4096, Limit: 16},
		},
	}
	holder := MakeRequest(&proto.InferRequest{
		RequestId: "hold", OutputTokens: 1,
		Namespace: &proto.Namespace{ModelRevision: "m"},
		Tokens:    tokens(1024),
	}, 32, now)
	first := p.Next([]*Request{holder}, Group([]*Request{holder}), now)
	if first == nil || first.Worker.ID != 1 {
		t.Fatalf("holder=%+v", first)
	}

	// Catch-up marks resident hints stale but must leave the worker visible
	// so siblings still see the in-flight prefix.
	p.Workers[1].Stale = true
	sibling := MakeRequest(&proto.InferRequest{
		RequestId: "sib", OutputTokens: 1,
		Namespace: &proto.Namespace{ModelRevision: "m"},
		Tokens:    append(tokens(1024), 9, 9),
	}, 32, now)
	choice := p.Next([]*Request{sibling}, Group([]*Request{sibling}), now)
	if choice != nil {
		t.Fatalf("sibling placed on worker %d reason=%s during catch-up, want wait", choice.Worker.ID, choice.Reason)
	}
}
