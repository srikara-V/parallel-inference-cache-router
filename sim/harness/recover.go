package harness

import (
	"context"
	"fmt"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
)

func CheckRecovered(scenario Scenario, records []client.Record, stats router.Stats, probe *proto.Result, probeErr error) error {
	if probeErr != nil {
		return fmt.Errorf("recovery probe failed: %v", probeErr)
	}
	if probe == nil {
		return fmt.Errorf("recovery probe returned no result")
	}
	completed := 0
	for _, rec := range records {
		if rec.ErrorCode == "" {
			completed++
		}
	}
	if completed == 0 {
		return fmt.Errorf("no requests completed during fault scenario")
	}
	if len(scenario.Faults) == 0 {
		return nil
	}
	switch scenario.Faults[0].Type {
	case "drop_events":
		if stats.Recoveries["replay"] == 0 && stats.RecoveryRPCs == 0 {
			return fmt.Errorf("expected replay recovery, got %v", stats.Recoveries)
		}
	case "long_disconnect":
		if stats.Recoveries["merkle"] == 0 && stats.Recoveries["snapshot"] == 0 {
			return fmt.Errorf("expected merkle/snapshot repair, got %v", stats.Recoveries)
		}
	case "stall_prefill":
		if stats.Expired == 0 && stats.Retries == 0 {
			return fmt.Errorf("expected stall expiry or retry, expired=%d retries=%d", stats.Expired, stats.Retries)
		}
	}
	return nil
}

func probe(ctx context.Context, rpc proto.RouterClient) (*proto.Result, error) {
	call, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return rpc.Infer(call, &proto.InferRequest{
		RequestId:    fmt.Sprintf("probe-%d", time.Now().UnixNano()),
		Namespace:    &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "probe"},
		Tokens:       []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32},
		OutputTokens: 1,
	})
}
