// Package metrics combines client records and router stats into run reports.
package metrics

import (
	"time"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
)

// Report is the scenario-level summary written to JSON and printed after a run.
type Report struct {
	Scenario         string         `json:"scenario"`
	Seed             int64          `json:"seed"`
	Requests         int            `json:"requests"`
	Completed        int            `json:"completed"`
	Failed           int            `json:"failed"`
	PrefillTokens    uint64         `json:"prefill_tokens"`
	DuplicatePrefill       uint64 `json:"duplicate_prefill"`
	ReplicaPrefill         uint64 `json:"replica_prefill"`
	WastedDuplicatePrefill uint64 `json:"wasted_duplicate_prefill"`
	AbortedPrefill         uint64 `json:"aborted_prefill"`
	UniqueTokens     uint64         `json:"unique_tokens"`
	ReusedTokens     uint64         `json:"reused_tokens"`
	HitRate          float64        `json:"hit_rate"`
	TokenHitRate     float64        `json:"token_hit_rate"`
	P50Ns            int64          `json:"p50_ns"`
	P95Ns            int64          `json:"p95_ns"`
	P99Ns            int64          `json:"p99_ns"`
	Joins            int            `json:"joins"`
	Replicas         int            `json:"replicas"`
	Events           int            `json:"events"`
	Batches          int            `json:"batches"`
	Recoveries       map[string]int `json:"recoveries"`
	RecoveryNs       int64          `json:"recovery_ns"`
	RecoveryRPCs     int            `json:"recovery_rpcs"`
	Trees            []TreeReport   `json:"trees"`
	Router           router.Stats   `json:"router"`
}

// TreeReport is the time from a tree's first submit until its last branch finishes.
type TreeReport struct {
	TreeID     string        `json:"tree_id"`
	Requests   int           `json:"requests"`
	MakespanNs int64         `json:"makespan_ns"`
	Makespan   time.Duration `json:"-"`
}

func percentile(sorted []int64, p int) int64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	return sorted[(p*n-1)/100]
}

func hitRate(hits, completed int) float64 {
	if completed == 0 {
		return 0
	}
	return float64(hits) / float64(completed)
}

func tokenHitRate(reused, recomputed uint64) float64 {
	total := reused + recomputed
	if total == 0 {
		return 0
	}
	return float64(reused) / float64(total)
}

func completedHits(records []client.Record) (completed, hits int) {
	for _, rec := range records {
		if rec.ErrorCode != "" {
			continue
		}
		completed++
		if rec.ReusedTokens > 0 {
			hits++
		}
	}
	return completed, hits
}
