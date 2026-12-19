package harness

import (
	"fmt"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

func checkDemo(scenario Scenario, specs []workload.RequestSpec, records []client.Record, stats router.Stats) error {
	for _, rec := range records {
		if rec.ErrorCode != "" {
			return fmt.Errorf("%s failed: %s", rec.RequestID, rec.Error)
		}
	}
	switch scenario.Demo {
	case "reconnect":
		if stats.Recoveries["replay"] == 0 {
			return fmt.Errorf("expected replay recovery, got %v", stats.Recoveries)
		}
	case "reconnect_expired":
		if stats.Recoveries["merkle"] == 0 && stats.Recoveries["snapshot"] == 0 {
			return fmt.Errorf("expected merkle/snapshot repair, got %v", stats.Recoveries)
		}
	case "cold_burst":
		return checkColdBurst(scenario, records, stats)
	case "packing":
		return checkPacking(records)
	}
	return nil
}

func checkColdBurst(scenario Scenario, records []client.Record, stats router.Stats) error {
	prefix := scenario.Workload.PrefixTokens
	if prefix == 0 {
		prefix = 1024
	}
	aligned := (prefix / scenario.routerConfig().BlockSize) * scenario.routerConfig().BlockSize
	cold, onSurvivor := 0, 0
	for _, rec := range records {
		if int(rec.ReusedTokens) < aligned && int(rec.RecomputedTokens) >= aligned {
			cold++
		}
		if rec.WorkerID != scenario.DemoWorker {
			onSurvivor++
		}
	}
	limit := scenario.routerConfig().ReplicaLimit + 1 // killed holder may force one replacement copy
	if cold < 1 || cold > limit {
		return fmt.Errorf("cold prefills=%d, want 1..%d", cold, limit)
	}
	if onSurvivor == 0 {
		return fmt.Errorf("expected waiters to resume on a surviving worker")
	}
	if stats.Retries == 0 && stats.Expired == 0 {
		return fmt.Errorf("expected retries after killing the waiter worker")
	}
	return nil
}

func checkPacking(records []client.Record) error {
	placed := map[string]uint32{}
	for _, rec := range records {
		placed[rec.RequestID] = rec.WorkerID
	}
	if placed["B"] != 1 {
		return fmt.Errorf("B placed on worker %d, want 1", placed["B"])
	}
	if placed["A"] == 1 || placed["C"] == 1 {
		return fmt.Errorf("A/C should leave worker 1 for B, got A=%d C=%d", placed["A"], placed["C"])
	}
	return nil
}
