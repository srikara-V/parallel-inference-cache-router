package gpu_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/worker"
)

func TestConcurrentRequestsSlowEachOther(t *testing.T) {
	sim, impl := startContendedWorker(t)
	solo := runOne(t, impl, "solo", 1)

	const n = 8
	results := make([]*proto.Result, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = execute(impl, fmt.Sprintf("batch-%d", i), uint32(i+2))
		}(i)
	}
	wg.Wait()

	soloNs := solo.QueueNs + solo.ServiceNs
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("batch %d: %v", i, errs[i])
		}
		got := results[i].QueueNs + results[i].ServiceNs
		if got < soloNs*3/2 {
			t.Fatalf("request %d took %dns, solo took %dns; want concurrent work noticeably slower", i, got, soloNs)
		}
	}
	if sim.Stalled() {
		t.Fatal("simulator stalled")
	}
}

func startContendedWorker(t *testing.T) (*gpu.Simulator, *worker.WorkerServerImpl) {
	t.Helper()
	cfg := worker.DefaultConfig()
	cfg.ID = 1
	cfg.Address = "127.0.0.1:0"
	cfg.EpochFile = t.TempDir() + "/worker.epoch"
	cfg.MaxOutstanding = 16
	sim := gpu.New(gpu.Config{
		BlockSize:       32,
		PrefillPerToken: 20 * time.Microsecond,
		DecodePerToken:  2 * time.Millisecond,
		DecodePerSeq:    2 * time.Millisecond,
		MaxOutstanding:  16,
		TimeScale:       1,
	})
	impl, err := worker.MakeWorkerServer(cfg, sim.Executor())
	if err != nil {
		t.Fatal(err)
	}
	sim.Attach(impl)
	return sim, impl
}

func runOne(t *testing.T, impl *worker.WorkerServerImpl, id string, salt uint32) *proto.Result {
	t.Helper()
	result, err := execute(impl, id, salt)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func execute(impl *worker.WorkerServerImpl, id string, salt uint32) (*proto.Result, error) {
	tokens := make([]uint32, 64)
	for i := range tokens {
		tokens[i] = salt*100 + uint32(i+1)
	}
	return impl.Execute(context.Background(), &proto.ExecuteRequest{
		Request: &proto.InferRequest{
			RequestId: id, OutputTokens: 4,
			Namespace: &proto.Namespace{ModelRevision: "sim"},
			Tokens:    tokens,
		},
		Worker:    &proto.Identity{WorkerId: 1, Epoch: 1},
		AttemptId: uint64(salt),
	})
}
