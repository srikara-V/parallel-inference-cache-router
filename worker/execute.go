package worker

import (
	"bytes"
	"context"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	pb "google.golang.org/protobuf/proto"
)

type Timing struct{ Queue, FirstToken, Service time.Duration }

// Executor receives the verified hit length in tokens. Call publish with
// the cumulative number of usable full blocks, including hits, before
// starting private work. Return success only after completing the input.
// Respect cancellation and finish all publication before returning.
type Executor func(ctx context.Context, request *proto.ExecuteRequest, reused int, publish func(int) error) (Timing, error)

func (server *WorkerServerImpl) Execute(ctx context.Context, request *proto.ExecuteRequest) (*proto.Result, error) {
	if !pb.Equal(server.identity, request.Worker) {
		return nil, status.Error(codes.FailedPrecondition, "obsolete worker epoch")
	}
	input := request.Request
	if input.GetNamespace() == nil || request.AttemptId == 0 {
		return nil, status.Error(codes.InvalidArgument, "missing input or attempt")
	}
	size := server.config.BlockSize
	path := cache.Blocks(input, size)
	shared := int(request.SharedBlocks)
	if shared > len(path) || shared > 0 && !bytes.Equal(path[shared-1].ID[:], request.PrefixId) {
		return nil, status.Error(codes.InvalidArgument, "invalid shared boundary")
	}
	server.mu.Lock()
	if server.outstanding >= server.config.MaxOutstanding {
		server.mu.Unlock()
		return nil, status.Error(codes.ResourceExhausted, "worker full")
	}
	lease, err := server.pool.Acquire(input, path)
	if err != nil {
		server.mu.Unlock()
		return nil, err
	}
	server.outstanding++
	reused := lease.Ready * size
	server.mu.Unlock()
	defer func() {
		server.mu.Lock()
		defer server.mu.Unlock()
		server.pool.Release(lease)
		server.outstanding--
		// Return capacity promptly even if the last event preceded decoding.
		server.notify()
	}()
	announced := false
	publish := func(end int) error {
		server.mu.Lock()
		defer server.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if end < lease.Ready || end > len(path) {
			return status.Error(codes.InvalidArgument, "invalid prefill progress")
		}
		if !announced && shared > 0 && end >= shared {
			if shared > lease.Ready {
				server.pool.Commit(lease, shared)
			}
			server.publish(&proto.Event{Operation: proto.Operation_READY, AttemptId: request.AttemptId, PrefixId: request.PrefixId}, true)
			announced = true
		}
		server.pool.Commit(lease, end)
		return nil
	}
	if err := publish(lease.Ready); err != nil {
		return nil, err
	}
	timing, err := server.execute(ctx, request, reused, publish)
	if err != nil {
		return nil, err
	}
	if err := publish(len(path)); err != nil {
		return nil, err
	}
	server.mu.Lock()
	sequence := server.log.Sequence
	server.mu.Unlock()
	return &proto.Result{Sequence: sequence, Worker: server.identity, AttemptId: request.AttemptId, RequestId: input.RequestId,
		ReusedTokens: uint32(reused), RecomputedTokens: uint32(len(input.Tokens) - reused),
		QueueNs: int64(timing.Queue), FirstTokenNs: int64(timing.FirstToken), ServiceNs: int64(timing.Service)}, nil
}
