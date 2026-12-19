package harness

import (
	"fmt"

	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

// CheckBasic verifies one-tree reuse: the shared prefix is computed only by
// the first request or approved replicas, and remaining siblings reuse it.
func CheckBasic(scenario Scenario, specs []workload.RequestSpec, records []client.Record) error {
	if len(records) == 0 {
		return fmt.Errorf("no records")
	}
	prefix := scenario.workloadConfig().PrefixTokens
	block := scenario.routerConfig().BlockSize
	aligned := (prefix / block) * block
	minReuse := scenario.Check.MinSiblingReuse
	if minReuse == 0 {
		minReuse = aligned
	}

	cold, reusedSiblings, siblings := 0, 0, 0
	for i, rec := range records {
		if rec.ErrorCode != "" {
			return fmt.Errorf("%s failed: %s", rec.RequestID, rec.Error)
		}
		coldPrefill := int(rec.ReusedTokens) < aligned && int(rec.RecomputedTokens) >= aligned
		if coldPrefill {
			cold++
		}
		if specs[i].ParentID == "" {
			continue
		}
		siblings++
		if int(rec.ReusedTokens) >= minReuse {
			reusedSiblings++
			continue
		}
		// A sibling may cold-prefill the shared prefix when it is an approved replica
		// or the first request to compute that prefix on its worker.
		if coldPrefill {
			continue
		}
		return fmt.Errorf("%s reused %d tokens, want >= %d", rec.RequestID, rec.ReusedTokens, minReuse)
	}
	limit := scenario.routerConfig().ReplicaLimit
	if cold < 1 || cold > limit {
		return fmt.Errorf("shared prefix cold prefills=%d, want 1..%d", cold, limit)
	}
	if siblings == 0 || reusedSiblings == 0 {
		return fmt.Errorf("expected siblings with large prefix reuse")
	}
	return nil
}
