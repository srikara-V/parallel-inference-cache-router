package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"cs426.yale.edu/kv/sim/harness"
)

func main() {
	configPath := flag.String("config", "scenarios/basic.yaml", "scenario YAML file")
	flag.Parse()

	scenario, err := harness.Load(*configPath)
	if err != nil {
		fatal(err)
	}
	result, err := harness.Run(context.Background(), scenario)
	printResult(result)
	if err != nil {
		fatal(err)
	}
}

func printResult(result harness.Result) {
	fmt.Printf("scenario=%s seed=%d requests=%d\n", result.Scenario.Name, result.Scenario.Seed, len(result.Records))
	for _, rec := range result.Records {
		fmt.Printf("id=%s worker=%d reused=%d recomputed=%d reason=%s err=%s elapsed_ns=%d\n",
			rec.RequestID, rec.WorkerID, rec.ReusedTokens, rec.RecomputedTokens, rec.Reason, rec.ErrorCode, rec.ElapsedNs)
	}
	stats := result.Stats
	fmt.Printf("stats completed=%d hits=%d replicas=%d reused=%d recomputed=%d workers=%d\n",
		stats.Completed, stats.Hits, stats.Replicas, stats.ReusedTokens, stats.RecomputedTokens, stats.Workers)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
