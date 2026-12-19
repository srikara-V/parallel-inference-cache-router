package harness

import (
	"context"
	"fmt"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/workload"
)

func runReconnectDemo(ctx context.Context, cluster *Cluster, rpc proto.RouterClient, scenario Scenario) ([]workload.RequestSpec, []client.Record, error) {
	worker := scenario.DemoWorker
	if err := cluster.DisconnectWorker(worker); err != nil {
		return nil, nil, err
	}
	if err := cluster.MutateWorker(worker, scenario.Mutations); err != nil {
		return nil, nil, err
	}
	if err := cluster.ReconnectWorker(worker); err != nil {
		return nil, nil, err
	}

	tokens := mutateTokens(scenario.Mutations - 1)
	spec := workload.RequestSpec{
		RequestID: "converge", TreeID: "demo", BranchID: "converge",
		Namespace: mutateNamespace(), Tokens: tokens, OutputTokens: 1,
	}
	call, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	result, err := rpc.Infer(call, &proto.InferRequest{
		RequestId: spec.RequestID, Namespace: spec.Namespace, Tokens: spec.Tokens, OutputTokens: 1,
	})
	rec := clientRecord(spec, result, err)
	if err != nil {
		return []workload.RequestSpec{spec}, []client.Record{rec}, err
	}
	if result.GetWorker().GetWorkerId() != worker || result.GetExpectedBlocks() == 0 || result.GetReusedTokens() < 64 {
		return []workload.RequestSpec{spec}, []client.Record{rec},
			fmt.Errorf("router did not converge: worker=%d expected=%d reused=%d",
				result.GetWorker().GetWorkerId(), result.GetExpectedBlocks(), result.GetReusedTokens())
	}
	return []workload.RequestSpec{spec}, []client.Record{rec}, nil
}

func clientRecord(spec workload.RequestSpec, result *proto.Result, err error) client.Record {
	rec := client.Record{RequestID: spec.RequestID, TreeID: spec.TreeID, BranchID: spec.BranchID, ParentID: spec.ParentID}
	if err != nil {
		rec.Error = err.Error()
		rec.ErrorCode = "error"
		return rec
	}
	rec.WorkerID = result.GetWorker().GetWorkerId()
	rec.Epoch = result.GetWorker().GetEpoch()
	rec.ReusedTokens = result.GetReusedTokens()
	rec.RecomputedTokens = result.GetRecomputedTokens()
	rec.ElapsedNs = result.GetElapsedNs()
	rec.Reason = result.GetReason()
	return rec
}
