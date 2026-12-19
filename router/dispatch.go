package router

import (
	"context"
	"log/slog"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	pb "google.golang.org/protobuf/proto"
)

type attempt struct {
	id      uint64
	job     *job
	member  *member
	choice  *scheduler.Placement
	expires time.Time
	ctx     context.Context
	cancel  context.CancelFunc
	request *proto.ExecuteRequest
	result  *proto.Result
	ready   bool
}

func (server *RouterServerImpl) start(j *job, choice *scheduler.Placement, now time.Time) *attempt {
	server.next++
	m := server.members[choice.Worker.ID]
	ctx, cancel := context.WithTimeout(j.ctx, server.config.AttemptTimeout)
	request := &proto.ExecuteRequest{Request: j.request.Input, Worker: m.identity, AttemptId: server.next,
		ExpectedBlocks: uint32(choice.Hit)}
	// A singleton advertises its entire prompt to later windows.
	shared := max(choice.Shared, j.request.Shared)
	if shared == 0 {
		shared = len(j.request.Path)
	}
	if shared > 0 {
		request.SharedBlocks = uint32(shared)
		request.PrefixId = j.request.Path[shared-1][:]
	}
	a := &attempt{id: server.next, job: j, member: m, choice: choice, ctx: ctx, cancel: cancel,
		expires: now.Add(server.config.AttemptTimeout), request: request}
	server.active[a.id] = a
	j.attempt = a
	j.tries++
	server.stats.Executions++
	if choice.Replica {
		server.stats.Replicas++
	}
	return a
}

func (server *RouterServerImpl) dispatch(a *attempt) {
	slog.Info("placement", "request", a.request.Request.RequestId, "worker", a.member.identity.WorkerId,
		"epoch", a.member.identity.Epoch, "attempt", a.id, "reason", a.choice.Reason,
		"estimated_ns", a.choice.Cost.Nanoseconds(), "expected_blocks", a.choice.Hit)
	result, err := a.member.client.Execute(a.ctx, a.request)
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.active[a.id] != a {
		return
	}
	if err != nil {
		if status.Code(err) == codes.Unavailable && a.ctx.Err() == nil {
			// Stop routing to a broken Execute endpoint before retrying any
			// sibling. The worker must register a new stream to rejoin.
			server.exclude(a.member)
			return
		}
		server.retry(a, err)
		return
	}
	if result.AttemptId != a.id || !pb.Equal(result.Worker, a.member.identity) ||
		result.RequestId != a.request.Request.RequestId {
		server.retry(a, status.Error(codes.DataLoss, "invalid execution identity"))
		return
	}
	// Keep the reservation until the event stream covers the result. A fast
	// Execute response must not create a second cold miss before INSERT.
	a.result = result
	server.complete(a)
}

func (server *RouterServerImpl) complete(a *attempt) {
	if a.result == nil || a.result.Sequence > a.member.seq {
		return
	}
	a.result.Reason = a.choice.Reason
	a.result.ExpectedBlocks = a.request.ExpectedBlocks
	a.result.ElapsedNs = server.config.Now().Sub(a.job.request.Arrived).Nanoseconds()
	server.release(a)
	server.finish(a.job, a.result, nil)
}

func (server *RouterServerImpl) release(a *attempt) {
	delete(server.active, a.id)
	a.cancel()
	a.job.attempt = nil
	server.planner.Release(a.choice, server.config.Now())
	server.signal()
}

func (server *RouterServerImpl) abandon(a *attempt) {
	tokens := len(a.job.request.Input.Tokens)
	hit := int(a.choice.Hit) * server.config.BlockSize
	if hit > tokens {
		hit = tokens
	}
	server.stats.AbortedPrefill += uint64(tokens - hit)
	server.release(a)
}

func (server *RouterServerImpl) retry(a *attempt, err error) {
	server.abandon(a)
	j := a.job
	if j.ctx.Err() != nil {
		err = status.FromContextError(j.ctx.Err()).Err()
	}
	if j.tries > server.config.Retries || j.ctx.Err() != nil || status.Code(err) == codes.InvalidArgument {
		server.finish(j, nil, err)
		return
	}
	server.stats.Retries++
	delay := server.config.RetryDelay
	if delay <= 0 {
		delay = 5 * time.Millisecond
	}
	j.retryAt = server.config.Now().Add(time.Duration(j.tries) * delay)
	server.pending = append(server.pending, j)
}
