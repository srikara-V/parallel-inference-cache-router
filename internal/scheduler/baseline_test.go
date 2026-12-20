package scheduler

import (
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
)

func TestBaselinePolicies(t *testing.T) {
	now := time.Unix(0, 0)
	req := MakeRequest(&proto.InferRequest{
		RequestId: "r1", OutputTokens: 1,
		Namespace: &proto.Namespace{ModelRevision: "m"},
		Tokens:    tokens(64),
	}, 32, now)

	t.Run("prefix-only", func(t *testing.T) {
		p := testPlanner("prefix-only")
		p.Tree.InsertPrefix(2, req.Path)
		choice := p.Next([]*Request{req}, nil, now)
		if choice == nil || choice.Worker.ID != 2 || choice.Hit != len(req.Path) {
			t.Fatalf("got %+v", choice)
		}
	})
	t.Run("least-loaded", func(t *testing.T) {
		p := testPlanner("least-loaded")
		p.Workers[1].count = 3
		choice := p.Next([]*Request{req}, nil, now)
		if choice == nil || choice.Worker.ID != 2 {
			t.Fatalf("got %+v", choice)
		}
	})
	t.Run("round-robin", func(t *testing.T) {
		p := testPlanner("round-robin")
		first := p.Next([]*Request{req}, nil, now)
		secondReq := MakeRequest(&proto.InferRequest{
			RequestId: "r2", OutputTokens: 1,
			Namespace: &proto.Namespace{ModelRevision: "m"},
			Tokens:    tokens(64),
		}, 32, now)
		second := p.Next([]*Request{secondReq}, nil, now)
		if first == nil || second == nil || first.Worker.ID != 1 || second.Worker.ID != 2 {
			t.Fatalf("first=%+v second=%+v", first, second)
		}
	})
}

func TestNormalizePolicy(t *testing.T) {
	got, err := NormalizePolicy("")
	if err != nil || got != "full" {
		t.Fatalf("empty=%q err=%v", got, err)
	}
	if _, err := NormalizePolicy("random"); err == nil {
		t.Fatal("expected unknown policy error")
	}
	for _, name := range []string{"full-no-replication", "full-no-packing"} {
		got, err := NormalizePolicy(name)
		if err != nil || got != name {
			t.Fatalf("%s=%q err=%v", name, got, err)
		}
		if !UsesFullPlanner(name) {
			t.Fatalf("%s should use the full planner", name)
		}
	}
}

func testPlanner(name string) *Planner {
	return &Planner{
		Policy: Policy{BlockSize: 32, ReplicaLimit: 2, Prefill: time.Microsecond, Decode: time.Millisecond, Aging: time.Millisecond, Name: name},
		Workers: map[uint32]*Worker{
			1: {ID: 1, Capacity: 128, Limit: 8},
			2: {ID: 2, Capacity: 128, Limit: 8},
		},
	}
}

func tokens(n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(i + 1)
	}
	return out
}
