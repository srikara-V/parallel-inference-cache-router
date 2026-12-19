package harness

import (
	"os"
	"strconv"
	"strings"
)

func (c *Cluster) Close() {
	c.mu.Lock()
	workers := append([]*liveWorker(nil), c.workers...)
	c.mu.Unlock()
	for _, w := range workers {
		stopWorker(w)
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

func (c *Cluster) worker(id uint32) *liveWorker {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, w := range c.workers {
		if w.id == id {
			return w
		}
	}
	return nil
}

func (c *Cluster) replaceWorker(live *liveWorker) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, w := range c.workers {
		if w.id == live.id {
			c.workers[i] = live
			return
		}
	}
	c.workers = append(c.workers, live)
}

func stopWorker(w *liveWorker) {
	if w == nil {
		return
	}
	if w.cancel != nil {
		w.cancel()
	}
	if w.server != nil {
		w.server.Stop()
	}
	if w.conn != nil {
		w.conn.Close()
	}
}

func readEpoch(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
}
