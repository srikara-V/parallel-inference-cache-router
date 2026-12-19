package scheduler

import (
	"slices"
	"time"
)

// projectedLast spreads pending continuations evenly. A worker pays its
// outstanding backlog once, even if that includes an in-flight prefill.
func projectedLast(copies []*Placement, n int, continuation time.Duration) time.Duration {
	share := (n + len(copies) - 1) / len(copies)
	var last time.Duration
	for _, copy := range copies {
		last = max(last, copy.Queue+time.Duration(share)*continuation)
	}
	return last
}

func (p *Planner) candidates(r *Request, workers []uint32, demand int, now time.Time) []*Placement {
	start := time.Now()
	matches := p.Tree.FindMatches(r.Path, workers)
	p.LookupTime += time.Since(start)
	total := p.Required(r)
	shared := r.Shared
	// A branch can join a shorter ancestor started by a different group.
	var ancestor int
	for id, m := range matches {
		w := p.Workers[id]
		if w == nil || w.Capacity < total {
			continue
		}
		resident := m.Resident
		if w.Stale {
			resident = 0
		}
		ancestor = max(ancestor, m.InFlight, resident)
	}
	if shared == 0 || ancestor > 0 && ancestor < shared {
		shared = ancestor
	}

	var copies, alternatives, available []*Placement
	waiting := false
	for _, id := range workers {
		w, m := p.Workers[id], matches[id]
		if w.Capacity < total {
			continue
		}
		resident := m.Resident
		if w.Stale {
			resident = 0
		}
		queue := max(0, w.busyUntil.Sub(now), w.remainingUntil.Sub(now))
		cost := queue + time.Duration(len(r.Input.Tokens)-resident*p.BlockSize)*p.Prefill +
			time.Duration(r.Input.OutputTokens)*p.Decode
		choice := &Placement{Request: r, Worker: w, Queue: queue, Cost: cost, Shared: shared, Hit: resident, Reason: "compute"}
		if resident > 0 {
			choice.Reason = "reuse"
		}
		fits := !w.Stale && w.fits(r, total)
		if shared > 0 && max(resident, m.InFlight) >= shared {
			copies = append(copies, choice)
			if m.InFlight > resident {
				waiting = true
			} else if fits {
				available = append(available, choice)
			}
		} else if fits {
			alternatives = append(alternatives, choice)
		}
	}
	if len(copies) == 0 {
		return alternatives
	}
	if len(copies) < p.ReplicaLimit {
		// Retain slower alternatives for singleton regret. They cannot win
		// while an available warm copy has an equal or lower cost.
		if demand == 1 && len(available) > 0 {
			for _, alt := range alternatives {
				alt.Replica = true
				alt.Reason = "replicate"
			}
			return append(available, alternatives...)
		}
		replicas := p.replicas(r, shared, max(1, demand), copies, alternatives)
		if len(replicas) > 0 {
			return replicas
		}
	}
	if waiting && len(available) == 0 {
		r.WaitingFor = shared
	}
	return available
}

func (p *Planner) replicas(r *Request, shared, n int, copies, alternatives []*Placement) []*Placement {
	continuation := time.Duration(len(r.Input.Tokens)-shared*p.BlockSize)*p.Prefill +
		time.Duration(r.Input.OutputTokens)*p.Decode
	baseline := projectedLast(copies, n, continuation)
	// A lone continuation can leave the busy worker entirely.
	if n == 1 {
		best := copies[0].Queue
		for _, copy := range copies {
			best = min(best, copy.Queue)
		}
		baseline = best + continuation
	}
	return slices.DeleteFunc(alternatives, func(alt *Placement) bool {
		estimate := *alt
		estimate.Queue += time.Duration((shared-alt.Hit)*p.BlockSize) * p.Prefill
		last := estimate.Queue + continuation
		if n > 1 {
			last = projectedLast(append(copies, &estimate), n, continuation)
		}
		if last >= baseline {
			return true
		}
		alt.Replica = true
		alt.Reason = "replicate"
		return false
	})
}
