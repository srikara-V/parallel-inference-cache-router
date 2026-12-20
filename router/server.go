// Package router implements the single active cache directory and scheduler.
package router

import (
	"crypto/rand"
	"encoding/binary"
	"sync"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Config struct {
	BlockSize, ReplicaLimit, BatchSize, QueueSize, Retries int
	Window, Prefill, Decode, Aging, RetryDelay             time.Duration
	HeartbeatTimeout, AttemptTimeout, RepairTimeout        time.Duration
	Policy                                                 string
	Now                                                    func() time.Time
}

func DefaultConfig() Config {
	return Config{BlockSize: 32, ReplicaLimit: 4, BatchSize: 32, QueueSize: 512, Retries: 2,
		Window: 2 * time.Millisecond, Prefill: 50 * time.Microsecond, Decode: 20 * time.Millisecond, Aging: 100 * time.Millisecond,
		RetryDelay:       5 * time.Millisecond,
		HeartbeatTimeout: 2 * time.Second, AttemptTimeout: 30 * time.Second, RepairTimeout: 4 * time.Second,
		Policy: "full", Now: time.Now}
}

type RouterServerImpl struct {
	proto.UnimplementedRouterServer
	config    Config
	mu        sync.Mutex
	planner   scheduler.Planner
	members   map[uint32]*member
	jobs      map[string]*job
	pending   []*job
	active    map[uint64]*attempt
	next      uint64
	flushAt   time.Time
	arrivals  int
	wake      chan struct{}
	done      chan struct{}
	stats     Stats
	latencies [4096]int64
}

func MakeRouterServer(config Config) (*RouterServerImpl, error) {
	if min(config.BlockSize, config.ReplicaLimit, config.BatchSize, config.QueueSize) < 1 ||
		config.Retries < 0 || config.Now == nil || min(config.Window, config.Prefill, config.Decode) < 0 ||
		min(config.Aging, config.HeartbeatTimeout, config.AttemptTimeout, config.RepairTimeout) <= 0 ||
		config.RetryDelay < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid router configuration")
	}
	policy, err := scheduler.NormalizePolicy(config.Policy)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	config.Policy = policy
	if !scheduler.UsesFullPlanner(policy) || policy == "full-no-packing" {
		// Baselines and the no-packing ablation place one request at a time.
		config.Window = 0
		config.BatchSize = 1
	}
	if policy == "full-no-replication" {
		config.ReplicaLimit = 1
	}
	var seed [8]byte
	rand.Read(seed[:])
	server := &RouterServerImpl{config: config, members: make(map[uint32]*member), jobs: make(map[string]*job),
		active: make(map[uint64]*attempt), next: binary.BigEndian.Uint64(seed[:]) >> 1,
		wake: make(chan struct{}, 1), done: make(chan struct{})}
	server.planner = scheduler.Planner{Workers: make(map[uint32]*scheduler.Worker),
		Policy: scheduler.Policy{BlockSize: config.BlockSize, ReplicaLimit: config.ReplicaLimit,
			Prefill: config.Prefill, Decode: config.Decode, Aging: config.Aging, Name: config.Policy}}
	server.stats.Recoveries = make(map[string]int)
	go server.schedule()
	return server, nil
}

func (server *RouterServerImpl) signal() {
	select {
	case server.wake <- struct{}{}:
	default:
	}
}

func (server *RouterServerImpl) Shutdown() {
	server.mu.Lock()
	select {
	case <-server.done:
		server.mu.Unlock()
		return
	default:
		close(server.done)
	}
	for _, a := range server.active {
		server.abandon(a)
	}
	for _, j := range server.jobs {
		server.finish(j, nil, status.Error(codes.Unavailable, "router stopped"))
	}
	members := server.members
	server.members = nil
	server.mu.Unlock()
	for _, m := range members {
		m.conn.Close()
	}
}
