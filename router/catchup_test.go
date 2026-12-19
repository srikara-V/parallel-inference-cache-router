package router

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"cs426.yale.edu/kv/internal/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestCatchUpKeepsInFlightReservation(t *testing.T) {
	config := DefaultConfig()
	config.ReplicaLimit = 1
	config.Window = time.Millisecond
	server, err := MakeRouterServer(config)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Shutdown()

	holderClient := &holdWorker{replay: make(chan struct{})}
	siblingClient := &holdWorker{}
	holder := attachWorker(t, server, 1, holderClient)
	attachWorker(t, server, 2, siblingClient)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go server.Infer(ctx, burstRequest("hold", 1))
	waitStats(t, server, func(s Stats) bool { return s.Active == 1 && s.Pending == 0 })

	repairCtx, stopRepair := context.WithCancel(context.Background())
	defer stopRepair()
	go server.catchUp(repairCtx, holder, 1)
	select {
	case <-holderClient.replay:
	case <-time.After(time.Second):
		t.Fatal("catch-up did not start replay")
	}

	go server.Infer(ctx, burstRequest("sib", 2))
	waitStats(t, server, func(s Stats) bool { return s.Pending+s.Active == 2 })
	time.Sleep(20 * time.Millisecond)

	stats := server.Stats()
	if stats.Active != 1 || stats.Pending != 1 {
		t.Fatalf("during catch-up active=%d pending=%d workers=%d, want sibling waiting on the holder",
			stats.Active, stats.Pending, stats.Workers)
	}
	if siblingClient.executes.Load() != 0 {
		t.Fatal("sibling started a second cold prefill while the holder was repairing")
	}
}

func attachWorker(t *testing.T, server *RouterServerImpl, id uint32, client proto.WorkerClient) *member {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///catchup-test", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	m := &member{
		identity:  &proto.Identity{WorkerId: id, Epoch: 1},
		worker:    &scheduler.Worker{ID: id, Capacity: 4096, Limit: 16},
		conn:      conn,
		client:    client,
		records:   make(cache.Records),
		children:  make(map[cache.BlockID]int),
		seen:      time.Now(),
		online:    true,
		connected: true,
	}
	server.mu.Lock()
	server.members[id] = m
	server.planner.Workers[id] = m.worker
	server.mu.Unlock()
	return m
}

func burstRequest(id string, extra uint32) *proto.InferRequest {
	tokens := make([]uint32, 1024)
	for i := range tokens {
		tokens[i] = uint32(i + 1)
	}
	tokens = append(tokens, extra, extra+10)
	return &proto.InferRequest{
		RequestId: id, OutputTokens: 1,
		Namespace: &proto.Namespace{ModelRevision: "m"},
		Tokens:    tokens,
	}
}

func waitStats(t *testing.T, server *RouterServerImpl, ok func(Stats) bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ok(server.Stats()) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for router stats: %+v", server.Stats())
}

type holdWorker struct {
	executes atomic.Int32
	replay   chan struct{}
}

func (h *holdWorker) Execute(ctx context.Context, _ *proto.ExecuteRequest, _ ...grpc.CallOption) (*proto.Result, error) {
	h.executes.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (h *holdWorker) Replay(ctx context.Context, _ *proto.Interval, _ ...grpc.CallOption) (*proto.History, error) {
	if h.replay != nil {
		select {
		case <-h.replay:
		default:
			close(h.replay)
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (h *holdWorker) BeginSnapshot(context.Context, *proto.Identity, ...grpc.CallOption) (*proto.Snapshot, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}

func (h *holdWorker) ReadRange(context.Context, *proto.Query, ...grpc.CallOption) (*proto.Page, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}

func (h *holdWorker) EndSnapshot(context.Context, *proto.Query, ...grpc.CallOption) (*proto.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}
