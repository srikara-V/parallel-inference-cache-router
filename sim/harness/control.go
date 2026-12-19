package harness

import (
	"context"
	"fmt"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (c *Cluster) KillWorker(id uint32) error {
	w := c.worker(id)
	if w == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	stopWorker(w)
	w.cancel, w.server, w.conn = nil, nil, nil
	return nil
}

func (c *Cluster) ReviveWorker(id uint32) error {
	w := c.worker(id)
	if w == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	return c.serveExisting(w)
}

func (c *Cluster) RestartWorkerEmpty(id uint32) error {
	w := c.worker(id)
	if w == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	stopWorker(w)
	return c.startWorker(id)
}

func (c *Cluster) DisconnectWorker(id uint32) error {
	w := c.worker(id)
	if w == nil || w.cancel == nil {
		return fmt.Errorf("worker %d is not syncing", id)
	}
	w.cancel()
	w.cancel = nil
	return nil
}

func (c *Cluster) ReconnectWorker(id uint32) error {
	w := c.worker(id)
	if w == nil || w.impl == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	if w.conn != nil {
		w.conn.Close()
	}
	conn, err := grpc.NewClient(c.routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainStreamInterceptor(c.dropInterceptor()))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	w.conn, w.cancel = conn, cancel
	go w.impl.RunSync(ctx, proto.NewRouterClient(conn))
	if err := c.waitOnline(1); err != nil {
		return err
	}
	return c.waitRepair("replay", "merkle", "snapshot")
}

func (c *Cluster) StallWorker(id uint32, on bool) error {
	w := c.worker(id)
	if w == nil || w.sim == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	w.sim.SetStall(on)
	return nil
}

func (c *Cluster) SetDropEvents(on bool, pct float64) {
	if pct > 0 {
		c.dropPct = pct
	}
	c.drop.Store(on)
}

func (c *Cluster) RestartRouter() error {
	c.mu.Lock()
	oldImpl, oldServer := c.Router, c.routerServer
	c.Router, c.routerServer = nil, nil
	c.mu.Unlock()
	if oldImpl != nil {
		oldImpl.Shutdown()
	}
	if oldServer != nil {
		oldServer.Stop()
	}
	time.Sleep(20 * time.Millisecond)
	if err := c.startRouter(); err != nil {
		return err
	}
	return c.waitOnline(c.Scenario.Workers.Count)
}

func (c *Cluster) MutateWorker(id uint32, n int) error {
	w := c.worker(id)
	if w == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	conn, err := grpc.NewClient(w.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := proto.NewWorkerClient(conn)
	ns := &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "fault-mutate"}
	for i := 0; i < n; i++ {
		tokens := make([]uint32, 64)
		for j := range tokens {
			tokens[j] = uint32(i*64 + j + 1)
		}
		_, err := client.Execute(context.Background(), &proto.ExecuteRequest{
			Request:   &proto.InferRequest{RequestId: fmt.Sprintf("mutate-%d-%d", id, i), Namespace: ns, Tokens: tokens, OutputTokens: 1},
			Worker:    &proto.Identity{WorkerId: id, Epoch: w.epoch},
			AttemptId: uint64(i + 1),
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) WaitReady() error {
	return c.waitOnline(1)
}

func (c *Cluster) WaitRepair() error {
	return c.waitRepair("replay", "merkle", "snapshot")
}

func (c *Cluster) waitRepair(modes ...string) error {
	deadline := time.Now().Add(c.Scenario.waitOnline())
	for time.Now().Before(deadline) {
		stats := c.Router.Stats()
		for _, mode := range modes {
			if stats.Recoveries[mode] > 0 {
				return nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for repair, recoveries=%v", c.Router.Stats().Recoveries)
}

func (c *Cluster) serveExisting(w *liveWorker) error {
	listener, err := netListen(w.addr)
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	proto.RegisterWorkerServer(server, w.impl)
	go server.Serve(listener)
	conn, err := grpc.NewClient(c.routerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainStreamInterceptor(c.dropInterceptor()))
	if err != nil {
		server.Stop()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	w.server, w.conn, w.cancel = server, conn, cancel
	go w.impl.RunSync(ctx, proto.NewRouterClient(conn))
	return c.waitOnline(1)
}
