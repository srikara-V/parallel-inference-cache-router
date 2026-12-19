package client

import (
	"context"
	"sync"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/workload"
)

// Run waits until each spec's scaled arrival, then calls Infer concurrently.
// A retry always reuses spec.RequestID so the router can suppress duplicates.
func Run(ctx context.Context, rpc proto.RouterClient, specs []workload.RequestSpec, cfg Config) []Record {
	cfg = cfg.withDefaults()
	start := time.Now()
	records := make([]Record, len(specs))
	var wg sync.WaitGroup
	for i, spec := range specs {
		wg.Add(1)
		go func(i int, spec workload.RequestSpec) {
			defer wg.Done()
			if err := waitUntil(ctx, start.Add(cfg.scaled(spec.ArrivalTime))); err != nil {
				records[i] = recordFrom(spec, time.Now(), 0, nil, err)
				return
			}
			records[i] = infer(ctx, rpc, spec, cfg)
		}(i, spec)
	}
	wg.Wait()
	return records
}

func infer(ctx context.Context, rpc proto.RouterClient, spec workload.RequestSpec, cfg Config) Record {
	submit := time.Now()
	req := &proto.InferRequest{
		RequestId:    spec.RequestID,
		Namespace:    spec.Namespace,
		Tokens:       spec.Tokens,
		OutputTokens: spec.OutputTokens,
	}
	var last error
	attempts := 0
	for attempt := 0; attempt <= cfg.Retries; attempt++ {
		if err := ctx.Err(); err != nil {
			return recordFrom(spec, submit, attempts, nil, err)
		}
		attempts++
		call, cancel := context.WithTimeout(ctx, cfg.Timeout)
		result, err := rpc.Infer(call, req)
		cancel()
		if err == nil {
			return recordFrom(spec, submit, attempts, result, nil)
		}
		last = err
		if !retryable(err) || attempt == cfg.Retries {
			break
		}
		if err := waitUntil(ctx, time.Now().Add(cfg.RetryBackoff*time.Duration(attempt+1))); err != nil {
			return recordFrom(spec, submit, attempts, nil, err)
		}
	}
	return recordFrom(spec, submit, attempts, nil, last)
}

func waitUntil(ctx context.Context, when time.Time) error {
	delay := time.Until(when)
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
