package harness

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Cluster is an in-process router plus workers so tests can read Stats()
// and inject faults against live servers.
type Cluster struct {
	Scenario Scenario
	Router   *router.RouterServerImpl
	Stats    func() router.Stats

	mu           sync.Mutex
	routerAddr   string
	routerServer *grpc.Server
	workers      []*liveWorker
	dir          string
	drop         atomic.Bool
	dropPct      float64
}

type liveWorker struct {
	id        uint32
	addr      string
	epochFile string
	epoch     uint64
	impl      *worker.WorkerServerImpl
	sim       *gpu.Simulator
	server    *grpc.Server
	cancel    context.CancelFunc
	conn      *grpc.ClientConn
}

func Start(scenario Scenario) (*Cluster, error) {
	dir, err := os.MkdirTemp("", "kv-harness-*")
	if err != nil {
		return nil, err
	}
	cluster := &Cluster{Scenario: scenario, dir: dir, dropPct: 0.4}
	if err := cluster.startRouter(); err != nil {
		cluster.Close()
		return nil, err
	}
	for i := 1; i <= scenario.Workers.Count; i++ {
		if err := cluster.startWorker(uint32(i)); err != nil {
			cluster.Close()
			return nil, err
		}
	}
	if err := cluster.waitOnline(scenario.Workers.Count); err != nil {
		cluster.Close()
		return nil, err
	}
	return cluster, nil
}

func (c *Cluster) RouterAddr() string { return c.routerAddr }

func (c *Cluster) Dial() (*grpc.ClientConn, proto.RouterClient, error) {
	conn, err := grpc.NewClient(c.routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return conn, proto.NewRouterClient(conn), nil
}

func (c *Cluster) startRouter() error {
	addr := c.routerAddr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	impl, err := router.MakeRouterServer(c.Scenario.routerConfig())
	if err != nil {
		listener.Close()
		return err
	}
	server := grpc.NewServer()
	proto.RegisterRouterServer(server, impl)
	go server.Serve(listener)
	c.Router = impl
	c.Stats = impl.Stats
	c.routerAddr = listener.Addr().String()
	c.routerServer = server
	return nil
}

func (c *Cluster) startWorker(id uint32) error {
	listen := "127.0.0.1:0"
	epochFile := filepath.Join(c.dir, fmt.Sprintf("worker%d.epoch", id))
	if existing := c.worker(id); existing != nil && existing.addr != "" {
		listen = existing.addr
		epochFile = existing.epochFile
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	addr := listener.Addr().String()
	cfg := c.Scenario.workerConfig(id, addr, epochFile)
	gpuCfg := c.Scenario.gpuConfig()
	gpuCfg.MaxOutstanding = cfg.MaxOutstanding
	sim := gpu.New(gpuCfg)
	impl, err := worker.MakeWorkerServer(cfg, sim.Executor())
	if err != nil {
		listener.Close()
		return err
	}
	sim.Attach(impl)
	server := grpc.NewServer()
	proto.RegisterWorkerServer(server, impl)
	go server.Serve(listener)

	conn, err := grpc.NewClient(c.routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainStreamInterceptor(c.dropInterceptor()))
	if err != nil {
		server.Stop()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	go impl.RunSync(ctx, proto.NewRouterClient(conn))
	epoch, _ := readEpoch(epochFile)
	live := &liveWorker{id: id, addr: addr, epochFile: epochFile, epoch: epoch, impl: impl, sim: sim, server: server, cancel: cancel, conn: conn}
	c.replaceWorker(live)
	return nil
}

func (c *Cluster) waitOnline(want int) error {
	deadline := time.Now().Add(c.Scenario.waitOnline())
	for time.Now().Before(deadline) {
		if c.Router != nil && c.Router.Stats().Workers >= want {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	got := 0
	if c.Router != nil {
		got = c.Router.Stats().Workers
	}
	return fmt.Errorf("wanted %d online workers, got %d", want, got)
}
