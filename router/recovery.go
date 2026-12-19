package router

import (
	"context"
	"log/slog"
	"maps"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/syncer"
	pb "google.golang.org/protobuf/proto"
)

func (server *RouterServerImpl) catchUp(ctx context.Context, m *member, cut uint64) error {
	server.mu.Lock()
	if !server.current(m) {
		server.mu.Unlock()
		return stale
	}
	seq := m.seq
	if seq >= cut {
		server.mu.Unlock()
		return nil
	}
	// Keep the worker visible so in-flight reservations still suppress duplicates,
	// but mark hints stale so new placements skip this worker until repair finishes.
	m.worker.Stale = true
	server.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, server.config.RepairTimeout)
	defer cancel()
	start := time.Now()
	recovery := syncer.Recovery{Mode: "replay"}
	for seq < cut {
		interval := &proto.Interval{Worker: m.identity, First: seq + 1, Last: cut}
		page, err := m.client.Replay(ctx, interval)
		if err != nil {
			return err
		}
		recovery.Calls++
		recovery.Bytes += pb.Size(page)
		if page.Expired {
			server.mu.Lock()
			if !server.current(m) {
				server.mu.Unlock()
				return stale
			}
			local := maps.Clone(m.records)
			server.mu.Unlock()
			records, at, err := recovery.Repair(ctx, m.client, m.identity, seq, local)
			if err != nil {
				return err
			}
			if at < cut {
				return invalidEvent
			}
			server.mu.Lock()
			if !server.current(m) {
				server.mu.Unlock()
				return stale
			}
			server.install(m, records)
			m.seq = at
			server.mu.Unlock()
			break
		}
		server.mu.Lock()
		if !server.current(m) {
			server.mu.Unlock()
			return stale
		}
		err = server.apply(m, page.Events)
		next := m.seq
		server.mu.Unlock()
		if err != nil {
			return err
		}
		if next <= seq {
			return invalidEvent
		}
		seq = next
	}
	elapsed := time.Since(start)
	server.mu.Lock()
	server.stats.Recoveries[recovery.Mode]++
	server.stats.RecoveryNs += elapsed.Nanoseconds()
	server.stats.RecoveryBytes += int64(recovery.Bytes)
	server.stats.RecoveryRPCs += recovery.Calls
	server.mu.Unlock()
	slog.Info("recovered", "worker", m.worker.ID, "mode", recovery.Mode, "bytes", recovery.Bytes, "duration", elapsed)
	return nil
}
