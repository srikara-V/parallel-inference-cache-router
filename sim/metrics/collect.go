package metrics

import (
	"slices"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

// Collect builds a report from the request stream, client records, and router stats.
// Duplicate prefill is recomputed tokens beyond the unique tokens in each tree.
func Collect(scenario string, seed int64, specs []workload.RequestSpec, records []client.Record, stats router.Stats) Report {
	completed, hits := completedHits(records)
	var reused, recomputed uint64
	failed := 0
	latencies := make([]int64, 0, completed)
	for _, rec := range records {
		if rec.ErrorCode != "" {
			failed++
			continue
		}
		reused += uint64(rec.ReusedTokens)
		recomputed += uint64(rec.RecomputedTokens)
		latencies = append(latencies, rec.ElapsedNs)
	}
	slices.Sort(latencies)
	unique := uniqueTokens(specs)
	dup := uint64(0)
	if recomputed > unique {
		dup = recomputed - unique
	}
	var replicaPrefill uint64
	for _, rec := range records {
		if rec.ErrorCode != "" || rec.Reason != "replicate" {
			continue
		}
		replicaPrefill += uint64(rec.RecomputedTokens)
	}
	// replica_prefill is gross recompute from replicate placements; it can exceed
	// duplicate_prefill because duplicate counts only tokens beyond the per-tree unique trie.
	wasted := uint64(0)
	if dup > replicaPrefill {
		wasted = dup - replicaPrefill
	}
	recoveries := stats.Recoveries
	if recoveries == nil {
		recoveries = map[string]int{}
	}
	return Report{
		Scenario:         scenario,
		Seed:             seed,
		Requests:         len(records),
		Completed:        completed,
		Failed:           failed,
		PrefillTokens:    recomputed,
		DuplicatePrefill:       dup,
		ReplicaPrefill:         replicaPrefill,
		WastedDuplicatePrefill: wasted,
		AbortedPrefill:         stats.AbortedPrefill,
		UniqueTokens:     unique,
		ReusedTokens:     reused,
		HitRate:          hitRate(hits, completed),
		TokenHitRate:     tokenHitRate(reused, recomputed),
		P50Ns:            percentile(latencies, 50),
		P95Ns:            percentile(latencies, 95),
		P99Ns:            percentile(latencies, 99),
		Joins:            stats.Joins,
		Replicas:         stats.Replicas,
		Events:           stats.Events,
		Batches:          stats.Batches,
		Recoveries:       recoveries,
		RecoveryNs:       stats.RecoveryNs,
		RecoveryRPCs:     stats.RecoveryRPCs,
		Trees:            treeReports(records),
		Router:           stats,
	}
}

func treeReports(records []client.Record) []TreeReport {
	type span struct {
		n           int
		first, last client.Record
	}
	byTree := map[string]*span{}
	order := []string{}
	for _, rec := range records {
		item := byTree[rec.TreeID]
		if item == nil {
			item = &span{first: rec, last: rec}
			byTree[rec.TreeID] = item
			order = append(order, rec.TreeID)
		}
		item.n++
		if rec.SubmitTime.Before(item.first.SubmitTime) {
			item.first = rec
		}
		if rec.FinishTime.After(item.last.FinishTime) {
			item.last = rec
		}
	}
	out := make([]TreeReport, 0, len(order))
	for _, id := range order {
		item := byTree[id]
		makespan := item.last.FinishTime.Sub(item.first.SubmitTime)
		out = append(out, TreeReport{TreeID: id, Requests: item.n, MakespanNs: makespan.Nanoseconds(), Makespan: makespan})
	}
	return out
}
