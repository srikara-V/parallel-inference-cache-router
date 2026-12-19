package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
)

// RunSync owns the only sender for this worker. Pass a client connected
// to the active router. Cancellation closes the stream and stops retries.
func (server *WorkerServerImpl) RunSync(ctx context.Context, client proto.RouterClient) error {
	for ctx.Err() == nil {
		err := server.connect(ctx, client)
		if ctx.Err() != nil {
			break
		}
		slog.Warn("sync disconnected", "worker", server.config.ID, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(server.config.Heartbeat):
		}
	}
	return ctx.Err()
}

func (server *WorkerServerImpl) connect(ctx context.Context, client proto.RouterClient) error {
	config := server.config
	server.mu.Lock()
	seq := server.log.Sequence
	server.mu.Unlock()
	registration := &proto.Registration{Worker: server.identity, Address: config.Address, Sequence: seq,
		Capacity: uint32(config.Capacity), BlockSize: uint32(config.BlockSize), MaxOutstanding: uint32(config.MaxOutstanding)}
	call, cancel := context.WithTimeout(ctx, config.Timeout)
	ack, err := client.Register(call, registration)
	cancel()
	if err != nil {
		return err
	}
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	stream, err := client.Sync(streamCtx)
	if err != nil {
		return err
	}
	flush := time.NewTicker(config.FlushInterval)
	heartbeat := time.NewTicker(config.Heartbeat)
	defer flush.Stop()
	defer heartbeat.Stop()
	// Advertise the registration cut first. On a reconnect the router
	// requests any missing interval before admitting new work.
	initial := true
	force := true
	for {
		batch, more := server.batch(ack)
		if initial {
			batch.First, batch.Last, batch.Events = 0, seq, nil
			initial = false
			more = true
		}
		if force || batch.Last > ack.Sequence {
			watchdog := time.AfterFunc(config.Timeout, stop)
			if err := stream.Send(batch); err != nil {
				watchdog.Stop()
				return err
			}
			next, err := stream.Recv()
			watchdog.Stop()
			if err != nil {
				return err
			}
			if next.Session != ack.Session || next.Sequence < batch.Last {
				return errors.New("invalid acknowledgement")
			}
			ack = next
			if more {
				force = false
				continue
			}
		}
		force = false
		select {
		case <-streamCtx.Done():
			return streamCtx.Err()
		case <-server.urgent:
			force = true
		case <-flush.C:
		case <-heartbeat.C:
			force = true
		}
	}
}

func (server *WorkerServerImpl) batch(ack *proto.Ack) (*proto.Batch, bool) {
	server.mu.Lock()
	defer server.mu.Unlock()
	server.ack = ack.Sequence
	server.interests = make(map[cache.BlockID]bool, len(ack.Interests))
	for _, id := range ack.Interests {
		if len(id) == 32 {
			server.interests[cache.BlockID(id)] = true
		}
	}
	last := server.log.Sequence
	events, ok := server.log.Read(ack.Sequence+1, last, server.config.BatchSize)
	free, reclaimable := server.pool.Available()
	load := server.load
	batch := &proto.Batch{Worker: server.identity, Session: ack.Session, Last: last, Events: events,
		Load: &proto.Load{QueueDepth: load.queued, Active: load.active, RemainingNs: int64(load.remaining),
			FreeBlocks: uint32(free), Reclaimable: uint32(reclaimable)}}
	// An empty page advertising a later cut triggers replay or repair.
	if ok && len(events) > 0 {
		batch.First = events[0].Sequence
		batch.Last = events[len(events)-1].Sequence
	}
	return batch, batch.Last < last
}
