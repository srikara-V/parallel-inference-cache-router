package router

import (
	"context"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"cs426.yale.edu/kv/internal/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type member struct {
	identity                   *proto.Identity
	worker                     *scheduler.Worker
	conn                       *grpc.ClientConn
	client                     proto.WorkerClient
	session, seq, target       uint64
	records                    cache.Records
	children                   map[cache.BlockID]int
	seen, retiredAt            time.Time
	online, connected, retired bool
}

var stale = status.Error(codes.FailedPrecondition, "obsolete worker or session")

func (server *RouterServerImpl) Register(ctx context.Context, r *proto.Registration) (*proto.Ack, error) {
	if r.GetWorker().GetEpoch() == 0 || r.Address == "" || r.Capacity == 0 || r.MaxOutstanding == 0 ||
		int(r.BlockSize) != server.config.BlockSize {
		return nil, status.Error(codes.InvalidArgument, "invalid registration or block size")
	}
	conn, err := grpc.NewClient(r.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	id := r.Worker.WorkerId
	m := &member{identity: r.Worker, seen: server.config.Now(), conn: conn, client: proto.NewWorkerClient(conn), target: r.Sequence,
		records: make(cache.Records), children: make(map[cache.BlockID]int),
		worker: &scheduler.Worker{ID: id, Capacity: int(r.Capacity), Limit: int(r.MaxOutstanding)}}
	server.mu.Lock()
	old := server.members[id]
	if server.members == nil || old != nil && (old.identity.Epoch > r.Worker.Epoch ||
		old.identity.Epoch == r.Worker.Epoch && old.seq > r.Sequence) {
		server.mu.Unlock()
		conn.Close()
		return nil, stale
	}
	if old != nil {
		server.exclude(old)
		if old.identity.Epoch == r.Worker.Epoch {
			m.records, m.children, m.seq = old.records, old.children, old.seq
		} else {
			server.planner.Tree.RemoveWorker(id)
		}
	}
	server.next++
	m.session = server.next
	server.members[id] = m
	ack := &proto.Ack{Session: m.session, Sequence: m.seq}
	server.mu.Unlock()
	if old != nil {
		old.conn.Close()
	}
	return ack, nil
}

func (server *RouterServerImpl) exclude(m *member) {
	if m.retired {
		return
	}
	m.online = false
	m.retired = true
	m.retiredAt = server.config.Now()
	delete(server.planner.Workers, m.worker.ID)
	for _, a := range server.active {
		if a.member == m {
			server.retry(a, status.Error(codes.Unavailable, "worker disconnected"))
		}
	}
	server.signal()
}

func (server *RouterServerImpl) current(m *member) bool {
	return !m.retired && server.members[m.worker.ID] == m
}

// Retain the high-water epoch even after reclaiming an offline index.
// A late same-epoch reconnect must replay from zero or provide a snapshot.
func (server *RouterServerImpl) reclaim(m *member) {
	server.planner.Tree.RemoveWorker(m.worker.ID)
	m.records = make(cache.Records)
	m.children = make(map[cache.BlockID]int)
	m.seq = 0
	m.retiredAt = time.Time{}
	go m.conn.Close()
}
