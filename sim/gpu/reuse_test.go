package gpu_test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestSecondInferReusesPrefix(t *testing.T) {
	routerAddr, routerImpl, stopRouter := startRouter(t, router.DefaultConfig())
	defer stopRouter()

	dir := t.TempDir()
	workerAddr1, stop1 := startWorker(t, routerAddr, dir, 1, "127.0.0.1:0")
	defer stop1()
	workerAddr2, stop2 := startWorker(t, routerAddr, dir, 2, "127.0.0.1:0")
	defer stop2()
	_ = workerAddr1
	_ = workerAddr2

	waitOnline(t, routerImpl, 2)

	conn, err := grpc.NewClient(routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := proto.NewRouterClient(conn)

	ns := &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "test"}
	tokens := make([]uint32, 64)
	for i := range tokens {
		tokens[i] = uint32(i + 1)
	}

	first, err := client.Infer(context.Background(), &proto.InferRequest{
		RequestId: "req-1", Namespace: ns, Tokens: tokens, OutputTokens: 4,
	})
	if err != nil {
		t.Fatalf("first infer: %v", err)
	}
	if first.ReusedTokens != 0 {
		t.Fatalf("expected cold start, reused=%d", first.ReusedTokens)
	}

	second, err := client.Infer(context.Background(), &proto.InferRequest{
		RequestId: "req-2", Namespace: ns, Tokens: tokens, OutputTokens: 4,
	})
	if err != nil {
		t.Fatalf("second infer: %v", err)
	}
	if second.ReusedTokens == 0 {
		t.Fatalf("expected prefix reuse, got reused=%d recomputed=%d worker=%v",
			second.ReusedTokens, second.RecomputedTokens, second.Worker)
	}
}

func startRouter(t *testing.T, cfg router.Config) (addr string, impl *router.RouterServerImpl, stop func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	impl, err = router.MakeRouterServer(cfg)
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

func startWorker(t *testing.T, routerAddr, dir string, id uint32, listen string) (addr string, stop func()) {
	t.Helper()
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		t.Fatal(err)
	}
	actual := listener.Addr().String()
	cfg := worker.DefaultConfig()
	cfg.ID = id
	cfg.Address = actual
	cfg.EpochFile = filepath.Join(dir, fmt.Sprintf("worker%d.epoch", id))
	cfg.Capacity = 4096

	sim := gpu.New(gpu.Config{
		BlockSize:       cfg.BlockSize,
		PrefillPerToken: time.Microsecond,
		DecodePerToken:  time.Millisecond,
		TimeScale:       0, // instant for tests
	})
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
	routerClient := proto.NewRouterClient(conn)
	ctx, cancel := context.WithCancel(context.Background())
	go impl.RunSync(ctx, routerClient)

	return actual, func() {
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
	t.Fatalf("wanted %d online workers, got %d", want, impl.Stats().Workers)
}