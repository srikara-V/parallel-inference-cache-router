package scheduler

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"cs426.yale.edu/kv/internal/index"
)

// NormalizePolicy maps the router switch onto a supported placement policy.
func NormalizePolicy(name string) (string, error) {
	switch name {
	case "", "full":
		return "full", nil
	case "full-no-replication", "full-no-packing", "prefix-only", "least-loaded", "round-robin":
		return name, nil
	default:
		return "", fmt.Errorf("unknown policy %q", name)
	}
}

// UsesFullPlanner reports policies that keep reservations and the packing
// scheduler. Ablations change only replication or the collection window.
func UsesFullPlanner(name string) bool {
	switch name {
	case "", "full", "full-no-replication", "full-no-packing":
		return true
	default:
		return false
	}
}

func (p *Planner) nextBaseline(batch []*Request, now time.Time) *Placement {
	r := oldest(batch)
	if r == nil {
		return nil
	}
	workers := slices.Sorted(maps.Keys(p.Workers))
	start := time.Now()
	matches := p.Tree.FindMatches(r.Path, workers)
	p.LookupTime += time.Since(start)
	total := p.Required(r)
	var choice *Placement
	switch p.Name {
	case "prefix-only":
		choice = p.pickPrefix(r, workers, matches, total, now)
	case "least-loaded":
		choice = p.pickLeastLoaded(r, workers, matches, total, now)
	case "round-robin":
		choice = p.pickRoundRobin(r, workers, matches, total, now)
	}
	if choice == nil {
		return nil
	}
	p.reserve(choice, now)
	return choice
}

func oldest(batch []*Request) *Request {
	var best *Request
	for _, r := range batch {
		if best == nil || r.Arrived.Before(best.Arrived) ||
			r.Arrived.Equal(best.Arrived) && r.Input.RequestId < best.Input.RequestId {
			best = r
		}
	}
	return best
}

func (p *Planner) place(r *Request, id uint32, hit int, now time.Time) *Placement {
	w := p.Workers[id]
	queue := max(0, w.busyUntil.Sub(now), w.remainingUntil.Sub(now))
	cost := queue + time.Duration(len(r.Input.Tokens)-hit*p.BlockSize)*p.Prefill +
		time.Duration(r.Input.OutputTokens)*p.Decode
	reason := "compute"
	if hit > 0 {
		reason = "reuse"
	}
	return &Placement{Request: r, Worker: w, Queue: queue, Cost: cost, Hit: hit, Reason: reason}
}

func (p *Planner) pickPrefix(r *Request, workers []uint32, matches map[uint32]index.Match, total int, now time.Time) *Placement {
	bestHit := -1
	var choice *Placement
	for _, id := range workers {
		w := p.Workers[id]
		if w.Stale || w.Capacity < total || !w.fits(r, total) {
			continue
		}
		hit := matches[id].Resident
		if choice == nil || hit > bestHit {
			choice = p.place(r, id, hit, now)
			bestHit = hit
		}
	}
	return choice
}

func (p *Planner) pickLeastLoaded(r *Request, workers []uint32, matches map[uint32]index.Match, total int, now time.Time) *Placement {
	bestLoad := 0
	var choice *Placement
	for _, id := range workers {
		w := p.Workers[id]
		if w.Stale || w.Capacity < total || !w.fits(r, total) {
			continue
		}
		if choice == nil || w.count < bestLoad {
			choice = p.place(r, id, matches[id].Resident, now)
			bestLoad = w.count
		}
	}
	return choice
}

func (p *Planner) pickRoundRobin(r *Request, workers []uint32, matches map[uint32]index.Match, total int, now time.Time) *Placement {
	if len(workers) == 0 {
		return nil
	}
	start := p.rr % len(workers)
	for i := 0; i < len(workers); i++ {
		id := workers[(start+i)%len(workers)]
		w := p.Workers[id]
		if w.Stale || w.Capacity < total || !w.fits(r, total) {
			continue
		}
		p.rr = (start + i + 1) % len(workers)
		return p.place(r, id, matches[id].Resident, now)
	}
	return nil
}
