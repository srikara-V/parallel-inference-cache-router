package harness

import (
	"context"
	"fmt"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

func runPackingDemo(ctx context.Context, cluster *Cluster, rpc proto.RouterClient, scenario Scenario) ([]workload.RequestSpec, []client.Record, error) {
	specs := packingSpecs(scenario.Seed)
	if err := warmPacking(cluster, specs); err != nil {
		return nil, nil, err
	}
	records := client.Run(ctx, rpc, specs, scenario.clientConfig())
	return specs, records, nil
}

func packingSpecs(seed int64) []workload.RequestSpec {
	ns := &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "packing"}
	return []workload.RequestSpec{
		packingSpec(seed, "A", ns, 256),
		packingSpec(seed, "B", ns, 704),
		packingSpec(seed, "C", ns, 288),
	}
}

func packingSpec(seed int64, id string, ns *proto.Namespace, n int) workload.RequestSpec {
	return workload.RequestSpec{
		RequestID: id, TreeID: "packing", BranchID: id, Namespace: ns,
		Tokens: packingTokens(seed, id, n), OutputTokens: 1,
	}
}

func packingTokens(seed int64, id string, n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(seed)*1000 + uint32(id[0])*10 + uint32(i+1)
	}
	return out
}

func warmPacking(cluster *Cluster, specs []workload.RequestSpec) error {
	before := cluster.Stats().Events
	warms := []struct {
		worker uint32
		id     string
		keep   int
	}{
		{1, "A", 192}, {1, "B", 640}, {1, "C", 192},
		{2, "A", 160}, {2, "C", 160},
	}
	byID := map[string]workload.RequestSpec{}
	for _, spec := range specs {
		byID[spec.RequestID] = spec
	}
	for i, warm := range warms {
		spec := byID[warm.id]
		if err := cluster.executeLocal(warm.worker, fmt.Sprintf("warm-%d", i), spec.Namespace, spec.Tokens[:warm.keep]); err != nil {
			return err
		}
	}
	return cluster.waitEvents(before)
}
