package harness

import (
	"context"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/faults"
	"cs426.yale.edu/kv/sim/workload"
)

func runColdBurstDemo(ctx context.Context, cluster *Cluster, rpc proto.RouterClient, scenario Scenario) ([]workload.RequestSpec, []client.Record, error) {
	prefix := scenario.Workload.PrefixTokens
	if prefix == 0 {
		prefix = 1024
	}
	specs := workload.Simultaneous(scenario.Seed, scenario.Burst, prefix, 64)
	scheduled, err := scheduleFaults(scenario)
	if err != nil {
		return nil, nil, err
	}
	faultErr := make(chan error, 1)
	go func() { faultErr <- faults.Run(ctx, cluster, scheduled) }()
	records := client.Run(ctx, rpc, specs, scenario.clientConfig())
	if err := <-faultErr; err != nil {
		return specs, records, err
	}
	return specs, records, nil
}
