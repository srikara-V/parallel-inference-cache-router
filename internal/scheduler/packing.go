package scheduler

import (
	"maps"
	"slices"
	"time"

	"cs426.yale.edu/kv/internal/cache"
)

type rank struct {
	choice  *Placement
	age     int64
	only    bool
	penalty time.Duration
}

func (a rank) better(b rank) bool {
	if b.choice == nil {
		return true
	}
	if a.age != b.age {
		return a.age > b.age
	}
	if a.only != b.only {
		return a.only
	}
	if a.penalty != b.penalty {
		return a.penalty > b.penalty
	}
	x, y := a.choice.Request, b.choice.Request
	if !x.Arrived.Equal(y.Arrived) {
		return x.Arrived.Before(y.Arrived)
	}
	return x.Input.RequestId < y.Input.RequestId
}

// Next recomputes regret after each commit. Worker IDs are sorted so
// equal completion estimates always prefer the same worker.
func (p *Planner) Next(batch []*Request, demand map[cache.BlockID]int, now time.Time) *Placement {
	if p.Name != "" && p.Name != "full" {
		return p.nextBaseline(batch, now)
	}
	return p.nextFull(batch, demand, now)
}

func (p *Planner) nextFull(batch []*Request, demand map[cache.BlockID]int, now time.Time) *Placement {
	workers := slices.Sorted(maps.Keys(p.Workers))
	var best rank
	for _, r := range batch {
		n := 1
		if r.Shared > 0 {
			n = demand[r.Path[r.Shared-1]]
		}
		options := p.candidates(r, workers, n, now)
		if len(options) == 0 {
			continue
		}
		slices.SortStableFunc(options, func(a, b *Placement) int {
			if a.Cost < b.Cost {
				return -1
			}
			if a.Cost > b.Cost {
				return 1
			}
			return 0
		})
		score := rank{choice: options[0], only: len(options) == 1, age: int64(now.Sub(r.Arrived) / p.Aging)}
		if !score.only {
			score.penalty = options[1].Cost - options[0].Cost
		}
		if score.better(best) {
			best = score
		}
	}
	if best.choice == nil {
		return nil
	}
	choice := best.choice
	if !choice.Replica && choice.Request.WaitingFor > 0 && choice.Hit >= choice.Request.WaitingFor {
		choice.Reason = "wait_then_reuse"
	}
	p.reserve(choice, now)
	for _, id := range choice.Request.Path {
		demand[id]--
	}
	return choice
}
