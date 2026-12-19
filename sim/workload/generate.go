package workload

import (
	"math/rand"
	"slices"
	"time"
)

// Generate builds a time-ordered request stream. Tree clocks come from one
// Poisson process; branch suffixes come from ID-keyed RNGs.
func Generate(cfg Config) []RequestSpec {
	cfg = cfg.withDefaults()
	arrivals := rand.New(rand.NewSource(cfg.Seed))
	var specs []RequestSpec
	var now time.Duration
	for i := 0; i < cfg.Trees; i++ {
		if i > 0 {
			now += poissonWait(arrivals, cfg.PoissonPerSec)
		}
		specs = append(specs, buildTree(cfg, i, now, arrivals)...)
	}
	slices.SortFunc(specs, func(a, b RequestSpec) int {
		if a.ArrivalTime < b.ArrivalTime {
			return -1
		}
		if a.ArrivalTime > b.ArrivalTime {
			return 1
		}
		if a.RequestID < b.RequestID {
			return -1
		}
		if a.RequestID > b.RequestID {
			return 1
		}
		return 0
	})
	return specs
}
