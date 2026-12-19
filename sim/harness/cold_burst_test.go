package harness_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/harness"
	"cs426.yale.edu/kv/sim/workload"
)

func TestColdBurstSinglePrefill(t *testing.T) {
	placements := &placementSink{}
	prev := slog.Default()
	slog.SetDefault(slog.New(placements))
	defer slog.SetDefault(prev)

	scenario := harness.Scenario{
		Name:      "cold_burst_single_prefill",
		Seed:      1,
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
	records := client.Run(context.Background(), rpc, specs, scenarioClient(scenario))
	compute := 0
	for _, rec := range records {
		if rec.ErrorCode != "" {
			t.Fatalf("%s failed: %s", rec.RequestID, rec.Error)
		}
		t.Logf("%s worker=%d reason=%s reused=%d", rec.RequestID, rec.WorkerID, rec.Reason, rec.ReusedTokens)
		if rec.Reason == "compute" || rec.Reason == "replicate" {
			compute++
			continue
		}
		if rec.Reason != "wait_then_reuse" {
			t.Fatalf("%s reason=%s, want wait_then_reuse", rec.RequestID, rec.Reason)
		}
	}
	if compute != 1 {
		t.Fatalf("cold prefills=%d, want 1", compute)
	}

	placed := placements.snapshot()
	placedCompute := 0
	for _, reason := range placed {
		t.Logf("placement reason=%s", reason)
		if reason == "compute" || reason == "replicate" {
			placedCompute++
			continue
		}
		if reason != "wait_then_reuse" {
			t.Fatalf("placement reason=%s, want wait_then_reuse", reason)
		}
	}
	if placedCompute != 1 {
		t.Fatalf("placement cold prefills=%d, want 1", placedCompute)
	}
	if len(placed) != 8 {
		t.Fatalf("placements=%d, want 8", len(placed))
	}
}

func scenarioClient(scenario harness.Scenario) client.Config {
	return client.Config{
		TimeScale: scenario.TimeScale,
		Timeout:   scenario.Client.Timeout.Duration(),
		Retries:   scenario.Client.Retries,
	}
}

type placementSink struct {
	mu      sync.Mutex
	reasons []string
}

func (p *placementSink) Enabled(context.Context, slog.Level) bool { return true }

func (p *placementSink) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "placement" {
		return nil
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "reason" {
			p.mu.Lock()
			p.reasons = append(p.reasons, a.Value.String())
			p.mu.Unlock()
			return false
		}
		return true
	})
	return nil
}

func (p *placementSink) WithAttrs([]slog.Attr) slog.Handler { return p }
func (p *placementSink) WithGroup(string) slog.Handler      { return p }

func (p *placementSink) snapshot() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.reasons...)
}
