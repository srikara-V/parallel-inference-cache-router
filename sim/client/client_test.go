package client_test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/sim/workload"
	"cs426.yale.edu/kv/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestClientRecordsReuseAndRetriesSameID(t *testing.T) {
	routerAddr, impl, stopRouter := startRouter(t)
	defer stopRouter()
	dir := t.TempDir()
	_, stop1 := startWorker(t, routerAddr, dir, 1)
	defer stop1()
	_, stop2 := startWorker(t, routerAddr, dir, 2)
	defer stop2()
	waitOnline(t, impl, 2)

	conn, err := grpc.NewClient(routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ns := &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "client"}
	tokens := make([]uint32, 64)
	for i := range tokens {
		tokens[i] = uint32(i + 1)
	}
	specs := []workload.RequestSpec{
		{RequestID: "c-1", TreeID: "t", BranchID: "t/root", Namespace: ns, Tokens: tokens, OutputTokens: 2},
		{RequestID: "c-2", TreeID: "t", BranchID: "t/a", ParentID: "t/root", Namespace: ns, Tokens: tokens, OutputTokens: 2, ArrivalTime: 15 * time.Millisecond},
	}
	records := client.Run(context.Background(), proto.NewRouterClient(conn), specs, client.Config{TimeScale: 1, Timeout: 5 * time.Second, Retries: 1})
	if records[0].ErrorCode != "" || records[1].ErrorCode != "" {
		t.Fatalf("unexpected errors: %+v %+v", records[0], records[1])
	}
	if records[1].ReusedTokens == 0 {
		t.Fatalf("second request reused %d", records[1].ReusedTokens)
	}
	if records[1].SubmitTime.Sub(records[0].SubmitTime) < 10*time.Millisecond {
		t.Fatalf("arrival pacing too tight: %s", records[1].SubmitTime.Sub(records[0].SubmitTime))
	}
}

func TestRetryReusesRequestID(t *testing.T) {
	stub := &retryStub{failOnce: true}
	addr, stop := startStub(t, stub)
	defer stop()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	spec := workload.RequestSpec{
		RequestID: "same-id", Namespace: &proto.Namespace{ModelRevision: "sim"}, Tokens: []uint32{1, 2, 3}, OutputTokens: 1,
	}
	records := client.Run(context.Background(), proto.NewRouterClient(conn), []workload.RequestSpec{spec}, client.Config{
		Timeout: time.Second, Retries: 2, RetryBackoff: time.Millisecond,
	})
	if records[0].ErrorCode != "" {
		t.Fatalf("retry failed: %+v", records[0])
	}
	if records[0].Attempts != 2 {
		t.Fatalf("attempts=%d", records[0].Attempts)
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if len(stub.ids) != 2 || stub.ids[0] != "same-id" || stub.ids[1] != "same-id" {
		t.Fatalf("ids=%v", stub.ids)
	}
}

type retryStub struct {
	proto.UnimplementedRouterServer
	mu       sync.Mutex
	failOnce bool
	ids      []string
}

func (s *retryStub) Infer(ctx context.Context, req *proto.InferRequest) (*proto.Result, error) {
	s.mu.Lock()
	s.ids = append(s.ids, req.RequestId)
	fail := s.failOnce
	s.failOnce = false
	s.mu.Unlock()
	if fail {
		return nil, status.Error(codes.Unavailable, "injected")
	}
	return &proto.Result{RequestId: req.RequestId, Worker: &proto.Identity{WorkerId: 1, Epoch: 1}, ReusedTokens: 0, RecomputedTokens: uint32(len(req.Tokens))}, nil
}

func startStub(t *testing.T, stub *retryStub) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	proto.RegisterRouterServer(server, stub)
	go server.Serve(listener)
	return listener.Addr().String(), server.Stop
}

func startRouter(t *testing.T) (string, *router.RouterServerImpl, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	impl, err := router.MakeRouterServer(router.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	proto.RegisterRouterServer(server, impl)
	go server.Serve(listener)
	return listener.Addr().String(), impl, func() {
		impl.Shutdown()
		server.Stop()
	}
}

func startWorker(t *testing.T, routerAddr, dir string, id uint32) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := worker.DefaultConfig()
	cfg.ID = id
	cfg.Address = listener.Addr().String()
	cfg.EpochFile = filepath.Join(dir, fmt.Sprintf("worker%d.epoch", id))
	sim := gpu.New(gpu.Config{BlockSize: cfg.BlockSize, PrefillPerToken: time.Microsecond, DecodePerToken: time.Millisecond, TimeScale: 0})
	impl, err := worker.MakeWorkerServer(cfg, sim.Executor())
	if err != nil {
		t.Fatal(err)
	}
	sim.Attach(impl)
	grpcServer := grpc.NewServer()
	proto.RegisterWorkerServer(grpcServer, impl)
	go grpcServer.Serve(listener)
	conn, err := grpc.NewClient(routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go impl.RunSync(ctx, proto.NewRouterClient(conn))
	return cfg.Address, func() {
		cancel()
		grpcServer.Stop()
		conn.Close()
	}
}

func waitOnline(t *testing.T, impl *router.RouterServerImpl, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if impl.Stats().Workers >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("wanted %d workers, got %d", want, impl.Stats().Workers)
}
