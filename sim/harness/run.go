package harness

import (
	"context"
	"fmt"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/faults"
	"cs426.yale.edu/kv/sim/metrics"
	"cs426.yale.edu/kv/sim/workload"
)

// Result is one completed scenario run.
type Result struct {
	Scenario    Scenario
	Specs       []workload.RequestSpec
	Records     []client.Record
	Stats       router.Stats
	Report      metrics.Report
	Summary     string
	Comparisons []CompareResult
	Placements  []Placement
}

func Run(ctx context.Context, scenario Scenario) (Result, error) {
	if len(scenario.Policies) > 0 {
		return runCompare(ctx, scenario)
	}
	if scenario.Demo != "" {
		return runDemo(ctx, scenario)
	}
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

	scheduled, err := scheduleFaults(scenario)
	if err != nil {
		return Result{}, err
	}
	faultErr := make(chan error, 1)
	go func() { faultErr <- faults.Run(ctx, cluster, scheduled) }()

	specs := workload.Generate(scenario.workloadConfig())
	records := client.Run(ctx, rpc, specs, scenario.clientConfig())
	if err := <-faultErr; err != nil {
		return Result{}, err
	}

	stats := cluster.Stats()
	report := metrics.Collect(scenario.Name, scenario.Seed, specs, records, stats)
	var summary string
	if !scenario.SkipWrite {
		var err error
		summary, err = metrics.Write(scenario.Output.Dir, report, records)
		if err != nil {
			return Result{}, err
		}
	} else {
		summary = metrics.Summary(report)
	}
	result := Result{Scenario: scenario, Specs: specs, Records: records, Stats: stats, Report: report, Summary: summary}
	if scenario.Name == "" || scenario.Name == "basic" {
		if err := CheckBasic(scenario, specs, records); err != nil {
			return result, err
		}
	}
	if len(scenario.Faults) > 0 {
		probeResult, probeErr := probe(ctx, rpc)
		if err := CheckRecovered(scenario, records, stats, probeResult, probeErr); err != nil {
			return result, err
		}
		return result, nil
	}
	for _, rec := range records {
		if rec.ErrorCode != "" {
			return result, fmt.Errorf("%s: %s", rec.RequestID, rec.Error)
		}
	}
	return result, nil
}

func scheduleFaults(scenario Scenario) ([]faults.Scheduled, error) {
	var items []faults.Scheduled
	for _, file := range scenario.Faults {
		spec := faults.Spec{
			Type: file.Type, Worker: file.Worker, At: scenario.faultAt(file.At),
			RecoverAfter: scenario.faultAt(file.RecoverAfter), DropPct: file.DropPct, Mutations: file.Mutations,
		}
		fault, err := faults.New(spec)
		if err != nil {
			return nil, err
		}
		items = append(items, faults.Scheduled{Fault: fault, Spec: spec})
	}
	return items, nil
}
