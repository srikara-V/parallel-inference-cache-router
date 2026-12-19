package harness_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/harness"
	"cs426.yale.edu/kv/sim/workload"
)

func TestCatchUpKeepsInFlightReservation(t *testing.T) {
	placements := &placementSink{}
	prev := slog.Default()
	slog.SetDefault(slog.New(placements))
	defer slog.SetDefault(prev)

	scenario := harness.Scenario{
		Name:      "catchup_reservation",
		Seed:      7,
		TimeScale: 1,
		Router: harness.RouterFile{
			ReplicaLimit: 1,
			Window:       harness.Duration(2 * time.Millisecond),
			BatchSize:    32,
		},
		Workers: harness.WorkersFile{Count: 2, Capacity: 4096, MaxOutstanding: 16},
		GPU: harness.GPUFile{
			PrefillPerToken: harness.Duration(20 * time.Microsecond),
			DecodePerToken:  harness.Duration(time.Millisecond),
			TimeScale:       1,
		},
		Client: harness.ClientFile{Timeout: harness.Duration(8 * time.Second), Retries: 1},
	}
	cluster, err := harness.Start(scenario)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	conn, rpc, err := cluster.Dial()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	specs := workload.Simultaneous(scenario.Seed, 8, 1024, 64)
	done := make(chan []client.Record, 1)
	go func() {
		done <- client.Run(context.Background(), rpc, specs, scenarioClient(scenario))
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		stats := cluster.Stats()
		if stats.Active >= 1 && stats.Pending >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("burst did not settle: active=%d pending=%d", stats.Active, stats.Pending)
		}
		time.Sleep(time.Millisecond)
	}
	cluster.SetDropEvents(true, 1)
	records := <-done
	cluster.SetDropEvents(false, 1)

	compute := 0
	for _, rec := range records {
		if rec.ErrorCode != "" {
			t.Fatalf("%s failed: %s", rec.RequestID, rec.Error)
		}
		if rec.Reason == "compute" || rec.Reason == "replicate" {
			compute++
		}
	}
	placed := 0
	for _, reason := range placements.snapshot() {
		if reason == "compute" || reason == "replicate" {
			placed++
		}
	}
	if compute != 1 || placed != 1 {
		t.Fatalf("cold prefills records=%d placements=%d, want 1", compute, placed)
	}
}
