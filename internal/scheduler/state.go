// Package scheduler plans a batch under the router lock. It never does I/O.
package scheduler

import (
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"cs426.yale.edu/kv/internal/index"
)

type Policy struct {
	BlockSize, ReplicaLimit int
	Prefill, Decode, Aging  time.Duration
	Name                    string
}

type Planner struct {
	Policy
	Tree       index.Tree
	LookupTime time.Duration
	Workers    map[uint32]*Worker
	rr         int
}

type Worker struct {
	ID                        uint32
	Capacity, Limit           int
	Load                      *proto.Load
	used, count               int
	refs                      map[cache.BlockID]int
	busyUntil, remainingUntil time.Time
	Stale                     bool
}

type Request struct {
	Input      *proto.InferRequest
	Path       []cache.BlockID
	Arrived    time.Time
	Shared     int
	WaitingFor int
}

func MakeRequest(input *proto.InferRequest, size int, now time.Time) *Request {
	records := cache.Blocks(input, size)
	path := make([]cache.BlockID, len(records))
	for i, r := range records {
		path[i] = r.ID
	}
	return &Request{Input: input, Path: path, Arrived: now}
}

func (p *Planner) Required(r *Request) int {
	return (len(r.Input.Tokens) + int(r.Input.OutputTokens) + p.BlockSize - 1) / p.BlockSize
}

type Placement struct {
	Request     *Request
	Worker      *Worker
	Hit, Shared int
	Reason      string
	Cost, Queue time.Duration
	Replica     bool
}

// The chained ID uniquely names a node in the pending prefix tree.
// Counting visits avoids allocating a second set of child maps.
func Group(batch []*Request) map[cache.BlockID]int {
	demand := make(map[cache.BlockID]int)
	for _, r := range batch {
		for _, id := range r.Path {
			demand[id]++
		}
	}
	for _, r := range batch {
		for i := len(r.Path) - 1; i >= 0; i-- {
			if demand[r.Path[i]] > 1 {
				r.Shared = max(r.Shared, i+1)
				break
			}
		}
	}
	return demand
}

func (p *Planner) reserve(choice *Placement, now time.Time) {
	r, w := choice.Request, choice.Worker
	if w.refs == nil {
		w.refs = make(map[cache.BlockID]int)
	}
	w.count++
	w.used += p.Required(r) - len(r.Path)
	for _, id := range r.Path {
		if w.refs[id] == 0 {
			w.used++
		}
		w.refs[id]++
	}
	w.busyUntil = now.Add(choice.Cost)
	p.Tree.Reserve(w.ID, r.Path, 1)
}

func (p *Planner) Release(choice *Placement, now time.Time) {
	r, w := choice.Request, choice.Worker
	w.count--
	if w.count == 0 {
		w.busyUntil = now
	}
	w.used -= p.Required(r) - len(r.Path)
	for _, id := range r.Path {
		w.refs[id]--
		if w.refs[id] == 0 {
			delete(w.refs, id)
			w.used--
		}
	}
	p.Tree.Reserve(w.ID, r.Path, -1)
}

// Observe converts remaining work to a deadline so it decays between reports.
func (w *Worker) Observe(load *proto.Load, now time.Time) {
	w.Load = load
	w.remainingUntil = now.Add(time.Duration(load.GetRemainingNs()))
}

func (w *Worker) fits(r *Request, total int) bool {
	if w.count >= w.Limit {
		return false
	}
	shared := 0
	for _, id := range r.Path {
		if w.refs[id] == 0 {
			break
		}
		shared++
	}
	available := w.Capacity - w.used
	if w.Load != nil {
		// The local and reported reservations overlap. Use the tighter bound
		// instead of charging in-flight memory twice.
		available = min(available, int(w.Load.FreeBlocks)+int(w.Load.Reclaimable))
		if int(w.Load.QueueDepth)+int(w.Load.Active) >= w.Limit {
			return false
		}
	}
	return total-shared <= available
}
