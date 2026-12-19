// Package worker provides the cache and synchronization side of a Worker
// service. The caller supplies execution and owns the gRPC listener.
package worker

import (
	"errors"
	"sync"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"cs426.yale.edu/kv/internal/cluster"
	"cs426.yale.edu/kv/internal/syncer"
)

type Config struct {
	ID                                  uint32
	Address, EpochFile                  string
	Capacity, BlockSize, MaxOutstanding int
	History, BatchSize, PriorityHits    int
	FlushInterval, Heartbeat, Timeout   time.Duration
}

func DefaultConfig() Config {
	return Config{Capacity: 8192, BlockSize: 32, MaxOutstanding: 16,
		History: 4096, BatchSize: 64, PriorityHits: 2, FlushInterval: 10 * time.Millisecond,
		Heartbeat: 250 * time.Millisecond, Timeout: 5 * time.Second}
}

type WorkerServerImpl struct {
	proto.UnimplementedWorkerServer
	config   Config
	identity *proto.Identity
	execute  Executor

	mu          sync.Mutex
	pool        cache.Pool
	log         syncer.Log
	urgent      chan struct{}
	ack         uint64
	interests   map[cache.BlockID]bool
	load        protoLoad
	outstanding int
	snapshot    *syncer.Snapshot
	snapshotID  uint64
	expiry      *time.Timer
}

type protoLoad struct {
	queued, active uint32
	remaining      time.Duration
}

func MakeWorkerServer(config Config, execute Executor) (*WorkerServerImpl, error) {
	if config.Address == "" || config.EpochFile == "" || execute == nil ||
		min(config.Capacity, config.BlockSize, config.MaxOutstanding, config.History, config.BatchSize) < 1 ||
		min(config.FlushInterval, config.Heartbeat, config.Timeout) <= 0 {
		return nil, errors.New("invalid worker configuration")
	}
	epoch, err := cluster.NextEpoch(config.EpochFile)
	if err != nil {
		return nil, err
	}
	server := &WorkerServerImpl{config: config, execute: execute, urgent: make(chan struct{}, 1),
		identity: &proto.Identity{WorkerId: config.ID, Epoch: epoch}, log: syncer.MakeLog(config.History)}
	server.pool = cache.Pool{Capacity: config.Capacity, Size: config.BlockSize, Priority: config.PriorityHits, Publish: server.publish}
	return server, nil
}

// ReportLoad supplies executor estimates for subsequent heartbeats.
func (server *WorkerServerImpl) ReportLoad(queued, active uint32, remaining time.Duration) {
	server.mu.Lock()
	defer server.mu.Unlock()
	server.load = protoLoad{queued, active, max(0, remaining)}
}

func (server *WorkerServerImpl) publish(event *proto.Event, urgent bool) {
	server.log.Append(event)
	for _, r := range event.Records {
		if server.interests[cache.BlockID(r.Id)] {
			urgent = true
			break
		}
	}
	if urgent || server.log.Sequence-server.ack >= uint64(server.config.BatchSize) {
		server.notify()
	}
}

func (server *WorkerServerImpl) notify() {
	select {
	case server.urgent <- struct{}{}:
	default:
	}
}

// Reset drops idle cache contents without changing the process epoch.
func (server *WorkerServerImpl) Reset() error {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.outstanding != 0 {
		return errors.New("cannot reset active cache")
	}
	server.pool = cache.Pool{Capacity: server.config.Capacity, Size: server.config.BlockSize,
		Priority: server.config.PriorityHits, Publish: server.publish}
	server.publish(&proto.Event{Operation: proto.Operation_RESET}, true)
	return nil
}
