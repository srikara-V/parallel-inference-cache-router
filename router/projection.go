package router

import (
	"bytes"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var invalidEvent = status.Error(codes.DataLoss, "invalid cache event")

// apply advances only a contiguous sequence. A batch may overlap a
// replay page or a newer snapshot cut.
func (server *RouterServerImpl) apply(m *member, events []*proto.Event) error {
	for _, event := range events {
		if event.GetSequence() == 0 {
			return invalidEvent
		}
		if event.Sequence <= m.seq {
			continue
		}
		if event.Sequence != m.seq+1 {
			return invalidEvent
		}
		switch event.Operation {
		case proto.Operation_INSERT:
			if err := server.insert(m, event.Records); err != nil {
				return err
			}
		case proto.Operation_EVICT:
			if len(event.Records) != 1 {
				return invalidEvent
			}
			r, err := cache.Parse(event.Records[0])
			if err != nil || m.records[r.ID] != r || m.children[r.ID] != 0 {
				return invalidEvent
			}
			server.planner.Tree.EvictSuffix(m.worker.ID, m.records.Path(r.ID), int(r.Depth)-1)
			delete(m.records, r.ID)
			m.children[r.Parent]--
			if m.children[r.Parent] == 0 {
				delete(m.children, r.Parent)
			}
			server.stats.Evictions++
		case proto.Operation_RESET:
			server.install(m, make(cache.Records))
		case proto.Operation_READY:
			a := server.active[event.AttemptId]
			if a != nil && a.member == m && bytes.Equal(a.request.PrefixId, event.PrefixId) {
				a.ready = true
				server.signal()
			}
		default:
			return invalidEvent
		}
		m.seq = event.Sequence
		server.stats.Events++
		server.stats.EventLagNs += max(0, time.Now().UnixNano()-event.CreatedNs)
	}
	return nil
}

func (server *RouterServerImpl) insert(m *member, records []*proto.Record) error {
	if len(records) == 0 {
		return invalidEvent
	}
	var last cache.Record
	for i, wire := range records {
		r, err := cache.Parse(wire)
		if err != nil || !m.records.Connected(r) || (i > 0 && r.Parent != last.ID) || m.records[r.ID].Depth != 0 {
			// Roll back the validated part of this single extension.
			for range i {
				delete(m.records, last.ID)
				m.children[last.Parent]--
				last = m.records[last.Parent]
			}
			return invalidEvent
		}
		m.records[r.ID] = r
		m.children[r.Parent]++
		last = r
	}
	server.planner.Tree.InsertPrefix(m.worker.ID, m.records.Path(last.ID))
	return nil
}

// install is called only after validating the immutable snapshot. Restore
// reservations separately, since they never participate in Merkle hashes.
func (server *RouterServerImpl) install(m *member, records cache.Records) {
	tree := &server.planner.Tree
	tree.RemoveWorker(m.worker.ID)
	m.records = records
	m.children = make(map[cache.BlockID]int)
	for _, r := range records {
		m.children[r.Parent]++
	}
	for id := range records {
		if m.children[id] == 0 {
			tree.InsertPrefix(m.worker.ID, records.Path(id))
		}
	}
	for _, a := range server.active {
		if a.member == m {
			tree.Reserve(m.worker.ID, a.job.request.Path, 1)
		}
	}
}
