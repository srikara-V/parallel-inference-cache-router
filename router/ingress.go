package router

import (
	"context"
	"slices"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type job struct {
	request *scheduler.Request
	ctx     context.Context
	done    chan struct{}
	result  *proto.Result
	err     error
	tries   int
	retryAt time.Time
	attempt *attempt
}

func (server *RouterServerImpl) Infer(ctx context.Context, input *proto.InferRequest) (*proto.Result, error) {
	if input.GetRequestId() == "" || input.Namespace == nil || input.Namespace.ModelRevision == "" {
		return nil, status.Error(codes.InvalidArgument, "request ID and model revision required")
	}
	now := server.config.Now()
	j := &job{ctx: ctx, done: make(chan struct{}), request: scheduler.MakeRequest(input, server.config.BlockSize, now)}
	if err := server.enqueue(j); err != nil {
		return nil, err
	}
	select {
	case <-j.done:
		return j.result, j.err
	case <-ctx.Done():
		server.mu.Lock()
		defer server.mu.Unlock()
		if server.jobs[input.RequestId] == j {
			if j.attempt != nil {
				server.abandon(j.attempt)
			}
			server.finish(j, nil, status.FromContextError(ctx.Err()).Err())
			server.signal()
		}
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (server *RouterServerImpl) enqueue(j *job) error {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.members == nil {
		return status.Error(codes.Unavailable, "router stopped")
	}
	id := j.request.Input.RequestId
	if server.jobs[id] != nil {
		return status.Error(codes.AlreadyExists, "request already running")
	}
	if len(server.jobs) >= server.config.QueueSize {
		return status.Error(codes.ResourceExhausted, "router full")
	}
	server.jobs[id] = j
	server.pending = append(server.pending, j)
	server.arrivals++
	if server.flushAt.IsZero() {
		server.flushAt = j.request.Arrived.Add(server.config.Window)
	}
	if deadline, ok := j.ctx.Deadline(); ok && deadline.Before(server.flushAt) {
		server.flushAt = deadline
	}
	if server.arrivals >= server.config.BatchSize {
		server.flushAt = server.config.Now()
	}
	server.signal()
	return nil
}

func (server *RouterServerImpl) finish(j *job, result *proto.Result, err error) {
	delete(server.jobs, j.request.Input.RequestId)
	server.pending = slices.DeleteFunc(server.pending, func(other *job) bool { return other == j })
	j.result, j.err = result, err
	server.record(j)
	close(j.done)
}
