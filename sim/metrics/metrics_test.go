package metrics_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/metrics"
	"cs426.yale.edu/kv/sim/workload"
)

func TestCollectDuplicatePrefillAndHitRate(t *testing.T) {
	prefix := []uint32{1, 2, 3, 4}
	specs := []workload.RequestSpec{
		{RequestID: "r", TreeID: "t", BranchID: "t/root", Tokens: prefix},
		{RequestID: "a", TreeID: "t", BranchID: "t/a", ParentID: "t/root", Tokens: append(append([]uint32{}, prefix...), 5, 6)},
		{RequestID: "b", TreeID: "t", BranchID: "t/b", ParentID: "t/root", Tokens: append(append([]uint32{}, prefix...), 7)},
	}
	now := time.Now()
	records := []client.Record{
		{RequestID: "r", TreeID: "t", SubmitTime: now, FinishTime: now.Add(10 * time.Millisecond), ReusedTokens: 0, RecomputedTokens: 4, ElapsedNs: 10},
		{RequestID: "a", TreeID: "t", SubmitTime: now.Add(time.Millisecond), FinishTime: now.Add(12 * time.Millisecond), ReusedTokens: 4, RecomputedTokens: 2, ElapsedNs: 20},
		{RequestID: "b", TreeID: "t", SubmitTime: now.Add(2 * time.Millisecond), FinishTime: now.Add(20 * time.Millisecond), ReusedTokens: 0, RecomputedTokens: 5, ElapsedNs: 30},
	}
	report := metrics.Collect("basic", 1, specs, records, router.Stats{Joins: 1, Replicas: 1, Events: 8, Batches: 3, AbortedPrefill: 4, Recoveries: map[string]int{}})
	if report.UniqueTokens != 7 {
		t.Fatalf("unique=%d", report.UniqueTokens)
	}
	if report.PrefillTokens != 11 || report.DuplicatePrefill != 4 || report.AbortedPrefill != 4 {
		t.Fatalf("prefill=%d duplicate=%d aborted=%d", report.PrefillTokens, report.DuplicatePrefill, report.AbortedPrefill)
	}
	if report.ReplicaPrefill != 0 || report.WastedDuplicatePrefill != 4 {
		t.Fatalf("replica_prefill=%d wasted=%d", report.ReplicaPrefill, report.WastedDuplicatePrefill)
	}
	if report.HitRate != 1.0/3.0 {
		t.Fatalf("hit_rate=%f", report.HitRate)
	}
	if report.Trees[0].MakespanNs != (20 * time.Millisecond).Nanoseconds() {
		t.Fatalf("makespan=%d", report.Trees[0].MakespanNs)
	}
	if report.P50Ns != 20 || report.P95Ns != 30 {
		t.Fatalf("p50=%d p95=%d", report.P50Ns, report.P95Ns)
	}

	dir := t.TempDir()
	summary, err := metrics.Write(dir, report, records)
	if err != nil {
		t.Fatal(err)
	}
	if summary == "" {
		t.Fatal("empty summary")
	}
	for _, name := range []string{"summary.json", "summary.txt", "requests.csv", "trees.csv"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}
