package metrics_test

import (
	"path/filepath"
	"testing"

	"cs426.yale.edu/kv/sim/metrics"
)

func TestAggregateSweepMeanMinMax(t *testing.T) {
	rows := []metrics.SweepRow{
		{Policy: "full", Setting: "fanout=8,per_seq=8ms", Seed: 1, Rep: 1, DuplicatePrefill: 10, Replicas: 1, P99Ns: 100},
		{Policy: "full", Setting: "fanout=8,per_seq=8ms", Seed: 1, Rep: 2, DuplicatePrefill: 30, Replicas: 3, P99Ns: 300},
		{Policy: "prefix-only", Setting: "fanout=8,per_seq=8ms", Seed: 1, Rep: 1, DuplicatePrefill: 7, Replicas: 0, P99Ns: 50},
	}
	groups := metrics.AggregateSweep(rows)
	if len(groups) != 2 {
		t.Fatalf("groups=%d", len(groups))
	}
	full := groups[0]
	if full.N != 2 {
		t.Fatalf("n=%d", full.N)
	}
	dup := full.Stats["duplicate_prefill"]
	if dup.Mean != 20 || dup.Min != 10 || dup.Max != 30 {
		t.Fatalf("duplicate %+v", dup)
	}
	rep := full.Stats["replicas"]
	if rep.Mean != 2 || rep.Min != 1 || rep.Max != 3 {
		t.Fatalf("replicas %+v", rep)
	}

	path := filepath.Join(t.TempDir(), "runs.csv")
	if err := metrics.WriteSweepCSV(path, rows); err != nil {
		t.Fatal(err)
	}
	round, err := metrics.ReadSweepCSV(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(round) != len(rows) {
		t.Fatalf("read %d rows", len(round))
	}
}

func TestMeanMakespanNs(t *testing.T) {
	got := metrics.MeanMakespanNs([]metrics.TreeReport{{MakespanNs: 10}, {MakespanNs: 30}})
	if got != 20 {
		t.Fatalf("mean=%d", got)
	}
}
