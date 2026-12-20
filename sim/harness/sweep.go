package harness

import (
	"context"
	"fmt"
	"sync"
	"time"

	"cs426.yale.edu/kv/sim/metrics"
	"golang.org/x/sync/errgroup"
)

var SweepPolicies = []string{"full", "prefix-only", "least-loaded", "round-robin"}

// SweepConfig controls the realistic fan-out and arrival-rate experiments.
type SweepConfig struct {
	Scenario Scenario
	Seeds    []int64
	Reps     int
	FanOuts  []int
	PerSeq   []time.Duration
	Arrivals []ArrivalRate
	Policies []string
	// TimeScale and Trees override the base scenario when > 0.
	TimeScale float64
	Trees     int
	Parallel  int
	Progress  func(string)
}

type ArrivalRate struct {
	Name string
	Rate float64
}

func DefaultSweep(scenario Scenario) SweepConfig {
	return SweepConfig{
		Scenario: scenario,
		Seeds:    []int64{1, 2, 3, 4, 5},
		Reps:     3,
		FanOuts:  []int{2, 4, 8, 16},
		PerSeq:   []time.Duration{time.Millisecond, 4 * time.Millisecond, 8 * time.Millisecond},
		Arrivals: []ArrivalRate{{"low", 0.25}, {"medium", 1}, {"high", 4}},
		Policies: SweepPolicies,
	}
}

func RunSweep(ctx context.Context, cfg SweepConfig) ([]metrics.SweepRow, error) {
	if cfg.Reps < 1 {
		cfg.Reps = 1
	}
	if len(cfg.Policies) == 0 {
		cfg.Policies = SweepPolicies
	}
	var rows []metrics.SweepRow
	for _, fan := range cfg.FanOuts {
		for _, perSeq := range cfg.PerSeq {
			setting := fmt.Sprintf("fanout=%d,per_seq=%s", fan, perSeq)
			next, err := runSetting(ctx, cfg, setting, func(s *Scenario) {
				s.Workload.FanOut = fan
				s.GPU.DecodePerSeq = Duration(perSeq)
			})
			rows = append(rows, next...)
			if err != nil {
				return rows, err
			}
		}
	}
	for _, arrival := range cfg.Arrivals {
		perSeq := time.Duration(0)
		if len(cfg.PerSeq) > 0 {
			perSeq = cfg.PerSeq[0]
		}
		setting := "arrival=" + arrival.Name
		if perSeq > 0 {
			setting = fmt.Sprintf("arrival=%s,per_seq=%s", arrival.Name, perSeq)
		}
		next, err := runSetting(ctx, cfg, setting, func(s *Scenario) {
			s.Workload.PoissonPerSec = arrival.Rate
			if perSeq > 0 {
				s.GPU.DecodePerSeq = Duration(perSeq)
			}
		})
		rows = append(rows, next...)
		if err != nil {
			return rows, err
		}
	}
	return rows, nil
}

func runSetting(ctx context.Context, cfg SweepConfig, setting string, apply func(*Scenario)) ([]metrics.SweepRow, error) {
	type job struct {
		policy string
		seed   int64
		rep    int
	}
	var jobs []job
	for _, policy := range cfg.Policies {
		for _, seed := range cfg.Seeds {
			for rep := 1; rep <= cfg.Reps; rep++ {
				jobs = append(jobs, job{policy, seed, rep})
			}
		}
	}
	parallel := cfg.Parallel
	if parallel < 1 {
		parallel = 1
	}
	sem := make(chan struct{}, parallel)
	var mu sync.Mutex
	var rows []metrics.SweepRow
	g, gctx := errgroup.WithContext(ctx)
	for _, j := range jobs {
		j := j
		g.Go(func() error {
			select {
			case sem <- struct{}{}:
			case <-gctx.Done():
				return gctx.Err()
			}
			defer func() { <-sem }()
			one := cfg.Scenario
			one.Policies = nil
			one.Demo = ""
			one.SkipWrite = true
			one.Seed = j.seed
			one.Router.Policy = j.policy
			one.Name = fmt.Sprintf("%s/%s/%s/seed-%d/rep-%d", cfg.Scenario.Name, setting, j.policy, j.seed, j.rep)
			if cfg.TimeScale > 0 {
				one.TimeScale = cfg.TimeScale
			}
			if cfg.Trees > 0 {
				one.Workload.Trees = cfg.Trees
			}
			apply(&one)
			if cfg.Progress != nil {
				cfg.Progress(one.Name)
			}
			result, err := Run(gctx, one)
			if err != nil {
				return fmt.Errorf("%s: %w", one.Name, err)
			}
			row := metrics.RowFromReport(j.policy, setting, j.seed, j.rep, result.Report)
			mu.Lock()
			rows = append(rows, row)
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return rows, err
	}
	return rows, nil
}
