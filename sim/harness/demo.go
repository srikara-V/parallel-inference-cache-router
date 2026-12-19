package harness

import (
	"context"
	"fmt"

	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/metrics"
	"cs426.yale.edu/kv/sim/workload"
)

func runDemo(ctx context.Context, scenario Scenario) (Result, error) {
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

	var specs []workload.RequestSpec
	var records []client.Record
	switch scenario.Demo {
	case "reconnect", "reconnect_expired":
		specs, records, err = runReconnectDemo(ctx, cluster, rpc, scenario)
	case "cold_burst":
		specs, records, err = runColdBurstDemo(ctx, cluster, rpc, scenario)
	case "packing":
		specs, records, err = runPackingDemo(ctx, cluster, rpc, scenario)
	default:
		err = fmt.Errorf("unknown demo %q", scenario.Demo)
	}
	if err != nil {
		return Result{}, err
	}

	stats := cluster.Stats()
	report := metrics.Collect(scenario.Name, scenario.Seed, specs, records, stats)
	summary, err := metrics.Write(scenario.Output.Dir, report, records)
	if err != nil {
		return Result{}, err
	}
	result := Result{Scenario: scenario, Specs: specs, Records: records, Stats: stats, Report: report, Summary: summary}
	if err := checkDemo(scenario, specs, records, stats); err != nil {
		return result, err
	}
	return result, nil
}
