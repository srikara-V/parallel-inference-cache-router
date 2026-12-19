package scheduler

import (
	"fmt"
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
)

func TestColdBurstOnePrefill(t *testing.T) {
	now := time.Unix(0, 0)
	p := &Planner{
		Policy: Policy{BlockSize: 32, ReplicaLimit: 1, Prefill: time.Microsecond, Decode: time.Millisecond, Aging: 100 * time.Millisecond, Name: "full"},
		Workers: map[uint32]*Worker{
			1: {ID: 1, Capacity: 4096, Limit: 16},
			2: {ID: 2, Capacity: 4096, Limit: 16},
		},
	}
	prefix := make([]uint32, 1024)
	for i := range prefix {
		prefix[i] = uint32(i + 1)
	}
	var batch []*Request
	for i := 0; i < 8; i++ {
		toks := append(append([]uint32{}, prefix...), uint32(1000+i), uint32(2000+i))
		batch = append(batch, MakeRequest(&proto.InferRequest{
			RequestId: fmt.Sprintf("r%d", i), OutputTokens: 1,
			Namespace: &proto.Namespace{ModelRevision: "m"}, Tokens: toks,
		}, 32, now))
	}

	t.Run("same-batch", func(t *testing.T) {
		placed := placeAll(t, p, cloneBatch(batch), now)
		assertOneCompute(t, placed)
	})
}

func TestColdBurstSeparateWindows(t *testing.T) {
	now := time.Unix(0, 0)
	p := &Planner{
		Policy: Policy{BlockSize: 32, ReplicaLimit: 1, Prefill: time.Microsecond, Decode: time.Millisecond, Aging: 100 * time.Millisecond, Name: "full"},
		Workers: map[uint32]*Worker{
			1: {ID: 1, Capacity: 4096, Limit: 16},
			2: {ID: 2, Capacity: 4096, Limit: 16},
		},
	}
	prefix := make([]uint32, 1024)
	for i := range prefix {
		prefix[i] = uint32(i + 1)
	}
	var placed []*Placement
	for i := 0; i < 8; i++ {
		toks := append(append([]uint32{}, prefix...), uint32(1000+i), uint32(2000+i))
		req := MakeRequest(&proto.InferRequest{
			RequestId: fmt.Sprintf("r%d", i), OutputTokens: 1,
			Namespace: &proto.Namespace{ModelRevision: "m"}, Tokens: toks,
		}, 32, now)
		choice := p.Next([]*Request{req}, Group([]*Request{req}), now)
		if choice == nil {
			placed = append(placed, &Placement{Request: req, Reason: "wait"})
			continue
		}
		placed = append(placed, choice)
	}
	assertOneCompute(t, placed)
}

func placeAll(t *testing.T, p *Planner, batch []*Request, now time.Time) []*Placement {
	t.Helper()
	demand := Group(batch)
	var placed []*Placement
	left := append([]*Request{}, batch...)
	for len(left) > 0 {
		choice := p.Next(left, demand, now)
		if choice == nil {
			for _, r := range left {
				placed = append(placed, &Placement{Request: r, Reason: "wait"})
			}
			break
		}
		placed = append(placed, choice)
		next := left[:0]
		for _, r := range left {
			if r != choice.Request {
				next = append(next, r)
			}
		}
		left = next
	}
	return placed
}

func cloneBatch(batch []*Request) []*Request {
	out := make([]*Request, len(batch))
	for i, r := range batch {
		cp := *r
		cp.Shared = 0
		cp.WaitingFor = 0
		out[i] = &cp
	}
	return out
}

func assertOneCompute(t *testing.T, placed []*Placement) {
	t.Helper()
	compute := 0
	for _, choice := range placed {
		t.Logf("%s worker=%v reason=%s hit=%d shared=%d", choice.Request.Input.RequestId, workerID(choice), choice.Reason, choice.Hit, choice.Shared)
		if choice.Reason == "compute" || choice.Reason == "replicate" {
			compute++
		}
	}
	if compute != 1 {
		t.Fatalf("cold prefills=%d, want 1", compute)
	}
}

func workerID(choice *Placement) uint32 {
	if choice.Worker == nil {
		return 0
	}
	return choice.Worker.ID
}
