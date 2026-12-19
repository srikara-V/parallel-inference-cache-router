package harness

import (
	"fmt"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

func checkDemo(scenario Scenario, specs []workload.RequestSpec, records []client.Record, stats router.Stats, placements []Placement) error {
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
		return checkColdBurst(records, placements)
	case "cold_burst_kill":
		return checkColdBurstKill(scenario, records, stats, placements)
	case "packing":
		return checkPacking(records)
	}
	return nil
}

func checkColdBurst(records []client.Record, placements []Placement) error {
	cold, joins := 0, 0
	for _, place := range placements {
		if place.Reason == "compute" || place.Reason == "replicate" {
			cold++
			continue
		}
		if place.Reason != "wait_then_reuse" {
			return fmt.Errorf("%s placement reason=%s, want wait_then_reuse", place.Request, place.Reason)
		}
		joins++
	}
	if cold != 1 {
		return fmt.Errorf("cold prefills=%d, want 1", cold)
	}
	if joins != len(records)-1 {
		return fmt.Errorf("joins=%d, want %d", joins, len(records)-1)
	}
	return nil
}

func checkColdBurstKill(scenario Scenario, records []client.Record, stats router.Stats, placements []Placement) error {
	dead := scenario.DemoWorker
	first, replacement := 0, 0
	for _, place := range placements {
		if place.Reason != "compute" && place.Reason != "replicate" {
			continue
		}
		if place.Worker == dead {
			first++
			continue
		}
		replacement++
	}
	if first != 1 {
		return fmt.Errorf("cold prefills on worker %d=%d, want 1", dead, first)
	}
	if replacement != 1 {
		return fmt.Errorf("replacement prefills=%d, want 1", replacement)
	}
	for _, rec := range records {
		if rec.WorkerID == dead {
			return fmt.Errorf("%s finished on killed worker %d", rec.RequestID, dead)
		}
	}
	if stats.Retries == 0 && stats.Expired == 0 {
		return fmt.Errorf("expected retries after killing the reservation holder")
	}
	if stats.AbortedPrefill == 0 {
		return fmt.Errorf("expected aborted prefill after the holder died")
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
