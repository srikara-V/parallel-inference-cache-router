package harness

import (
	"context"
	"fmt"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

// Result is one completed scenario run.
type Result struct {
	Scenario Scenario
	Specs    []workload.RequestSpec
	Records  []client.Record
	Stats    router.Stats
}

func Run(ctx context.Context, scenario Scenario) (Result, error) {
	cluster, err := Start(scenario)
	if err != nil {
		return Result{}, err
	}
	defer cluster.Close()

	conn, rpc, err := cluster.Dial()
	if err != nil {
		return Result{}, err
	}
	defer conn.Close()

	specs := workload.Generate(scenario.workloadConfig())
	records := client.Run(ctx, rpc, specs, scenario.clientConfig())
	result := Result{Scenario: scenario, Specs: specs, Records: records, Stats: cluster.Stats()}
	if scenario.Name == "" || scenario.Name == "basic" {
		if err := CheckBasic(scenario, specs, records); err != nil {
			return result, err
		}
	}
	for _, rec := range records {
		if rec.ErrorCode != "" {
			return result, fmt.Errorf("%s: %s", rec.RequestID, rec.Error)
		}
	}
	return result, nil
}
