package worker

import (
	"context"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/syncer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	pb "google.golang.org/protobuf/proto"
)

var errStale = status.Error(codes.FailedPrecondition, "expired snapshot or epoch")

func (server *WorkerServerImpl) Replay(ctx context.Context, q *proto.Interval) (*proto.History, error) {
	if !pb.Equal(server.identity, q.Worker) {
		return nil, errStale
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	events, ok := server.log.Read(q.First, q.Last, server.config.BatchSize)
	return &proto.History{Expired: !ok, Events: events}, nil
}

// A single router needs at most one live snapshot per worker. Copy at
// the sequence cut, then sort and hash outside the mutation lock.
func (server *WorkerServerImpl) BeginSnapshot(ctx context.Context, worker *proto.Identity) (*proto.Snapshot, error) {
	if !pb.Equal(server.identity, worker) {
		return nil, errStale
	}
	server.mu.Lock()
	server.snapshotID++
	id, seq := server.snapshotID, server.log.Sequence
	records := server.pool.Records()
	server.mu.Unlock()
	snap := syncer.Freeze(worker, seq, id, records)
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.snapshotID != id {
		return nil, errStale
	}
	server.snapshot = snap
	if server.expiry != nil {
		server.expiry.Stop()
	}
	server.expiry = time.AfterFunc(2*server.config.Timeout, func() {
		server.mu.Lock()
		defer server.mu.Unlock()
		if server.snapshot == snap {
			server.snapshot = nil
		}
	})
	return snap.Header, nil
}

func (server *WorkerServerImpl) ReadRange(ctx context.Context, q *proto.Query) (*proto.Page, error) {
	server.mu.Lock()
	snap := server.snapshot
	server.mu.Unlock()
	if !pb.Equal(server.identity, q.Worker) || snap == nil || snap.Header.SnapshotId != q.SnapshotId {
		return nil, errStale
	}
	if q.Bucket < -1 || q.Bucket >= syncer.Buckets {
		return nil, status.Error(codes.InvalidArgument, "invalid bucket")
	}
	records := snap.Range(int(q.Bucket))
	start := int(q.Offset)
	if start > len(records) {
		return nil, status.Error(codes.InvalidArgument, "invalid offset")
	}
	end := min(start+1024, len(records))
	page := &proto.Page{}
	for _, record := range records[start:end] {
		page.Records = append(page.Records, record.Wire())
	}
	if end < len(records) {
		page.Next = uint32(end)
	}
	return page, nil
}

func (server *WorkerServerImpl) EndSnapshot(ctx context.Context, q *proto.Query) (*proto.Empty, error) {
	server.mu.Lock()
	defer server.mu.Unlock()
	if !pb.Equal(server.identity, q.Worker) || server.snapshot == nil || server.snapshot.Header.SnapshotId != q.SnapshotId {
		return nil, errStale
	}
	server.expiry.Stop()
	server.snapshot = nil
	return &proto.Empty{}, nil
}
