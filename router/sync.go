package router

import (
	"cs426.yale.edu/kv/api/proto"
	"google.golang.org/grpc"
	pb "google.golang.org/protobuf/proto"
)

// Sync buffers one received batch while filling any preceding gap.
// Stream flow control bounds the backlog independently of worker memory.
func (server *RouterServerImpl) Sync(stream grpc.BidiStreamingServer[proto.Batch, proto.Ack]) error {
	var m *member
	defer func() {
		server.mu.Lock()
		defer server.mu.Unlock()
		if m != nil && server.current(m) {
			server.exclude(m)
		}
	}()
	for {
		batch, err := stream.Recv()
		if err != nil {
			return err
		}
		if m == nil {
			server.mu.Lock()
			candidate := server.members[batch.GetWorker().GetWorkerId()]
			if candidate != nil && !candidate.connected && !candidate.retired &&
				candidate.session == batch.Session && pb.Equal(candidate.identity, batch.Worker) {
				m = candidate
				m.connected = true
			}
			server.mu.Unlock()
		}
		if m == nil || batch.Session != m.session || !pb.Equal(batch.Worker, m.identity) {
			return stale
		}
		cut := batch.Last
		if len(batch.Events) > 0 {
			if batch.First == 0 || batch.First != batch.Events[0].GetSequence() ||
				batch.Last != batch.Events[len(batch.Events)-1].GetSequence() {
				return invalidEvent
			}
			cut = batch.First - 1
		}
		if err := server.catchUp(stream.Context(), m, cut); err != nil {
			return err
		}
		ack, err := server.accept(m, batch)
		if err != nil {
			return err
		}
		if err = stream.Send(ack); err != nil {
			return err
		}
	}
}

func (server *RouterServerImpl) accept(m *member, batch *proto.Batch) (*proto.Ack, error) {
	server.mu.Lock()
	defer server.mu.Unlock()
	if !server.current(m) {
		return nil, stale
	}
	if err := server.apply(m, batch.Events); err != nil {
		return nil, err
	}
	m.seen = server.config.Now()
	m.worker.Observe(batch.Load, m.seen)
	if m.seq >= m.target {
		m.online = true
		m.worker.Stale = false
		server.planner.Workers[m.worker.ID] = m.worker
	}
	server.stats.Batches++
	ack := &proto.Ack{Session: m.session, Sequence: m.seq}
	for _, a := range server.active {
		if a.member != m {
			continue
		}
		if !a.ready && len(a.request.PrefixId) > 0 {
			ack.Interests = append(ack.Interests, a.request.PrefixId)
		}
		server.complete(a)
	}
	server.signal()
	return ack, nil
}
