package harness

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Cluster is an in-process router plus workers so tests can read Stats()
// and later inject faults against live servers.
type Cluster struct {
	Scenario Scenario
	Router   *router.RouterServerImpl
	Stats    func() router.Stats

	routerAddr   string
	routerServer *grpc.Server
	workers      []*liveWorker
	dir          string
}

type liveWorker struct {
	id     uint32
	impl   *worker.WorkerServerImpl
	sim    *gpu.Simulator
	server *grpc.Server
	cancel context.CancelFunc
	conn   *grpc.ClientConn
}

func Start(scenario Scenario) (*Cluster, error) {
	dir, err := os.MkdirTemp("", "kv-harness-*")
	if err != nil {
		return nil, err
	}
	cluster := &Cluster{Scenario: scenario, dir: dir}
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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	addr := listener.Addr().String()
	cfg := c.Scenario.workerConfig(id, addr, filepath.Join(c.dir, fmt.Sprintf("worker%d.epoch", id)))
	sim := gpu.New(c.Scenario.gpuConfig())
	impl, err := worker.MakeWorkerServer(cfg, sim.Executor())
	if err != nil {
		listener.Close()
		return err
	}
	sim.Attach(impl)
	server := grpc.NewServer()
	proto.RegisterWorkerServer(server, impl)
	go server.Serve(listener)

	conn, err := grpc.NewClient(c.routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		server.Stop()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	go impl.RunSync(ctx, proto.NewRouterClient(conn))
	c.workers = append(c.workers, &liveWorker{id: id, impl: impl, sim: sim, server: server, cancel: cancel, conn: conn})
	return nil
}

func (c *Cluster) waitOnline(want int) error {
	deadline := time.Now().Add(c.Scenario.waitOnline())
	for time.Now().Before(deadline) {
		if c.Router.Stats().Workers >= want {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("wanted %d online workers, got %d", want, c.Router.Stats().Workers)
}

func (c *Cluster) Close() {
	for _, w := range c.workers {
		w.cancel()
		w.server.Stop()
		w.conn.Close()
	}
	if c.Router != nil {
		c.Router.Shutdown()
	}
	if c.routerServer != nil {
		c.routerServer.Stop()
	}
	if c.dir != "" {
		os.RemoveAll(c.dir)
	}
}
