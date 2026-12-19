package cache

import (
	"container/heap"
	"slices"

	"cs426.yale.edu/kv/api/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Pool mutations and event publication run under the worker's lock.
type Pool struct {
	Capacity, Size, Priority int
	Publish                  func(*proto.Event, bool)
	entries                  map[BlockID]*entry
	leaves                   leafHeap
	transient, pinned        int
	clock                    uint64
}

type entry struct {
	Record
	tokens                         []uint32
	pins, children, position, hits int
	access                         uint64
}

type Lease struct {
	path      []*entry
	transient int
	Ready     int
}

func (p *Pool) Available() (free, reclaimable int) {
	return p.Capacity - len(p.entries) - p.transient, len(p.entries) - p.pinned
}

func (p *Pool) Acquire(request *proto.InferRequest, path []Record) (*Lease, error) {
	if p.entries == nil {
		p.entries = make(map[BlockID]*entry)
	}
	tokens := request.Tokens
	lease := &Lease{transient: (len(tokens)%p.Size + int(request.OutputTokens) + p.Size - 1) / p.Size}
	needed := lease.transient
	for i, r := range path {
		e := p.entries[r.ID]
		if e == nil {
			needed++
			continue
		}
		if e.Record != r || !slices.Equal(e.tokens, tokens[i*p.Size:(i+1)*p.Size]) {
			return nil, status.Error(codes.DataLoss, "block identity mismatch")
		}
		if e.pins == 0 {
			needed++
		}
		if e.resident() {
			lease.Ready++
		}
	}
	if needed > p.Capacity-p.pinned-p.transient {
		return nil, status.Error(codes.ResourceExhausted, "insufficient unpinned blocks")
	}
	// Pin the existing path before selecting victims.
	for _, r := range path {
		e := p.entries[r.ID]
		if e == nil {
			break
		}
		if e.pins == 0 {
			if e.position >= 0 {
				heap.Remove(&p.leaves, e.position)
			}
			p.pinned++
		}
		e.pins++
		if e.resident() {
			// Forget old popularity after a pool-sized interval of inactivity.
			if p.clock-e.access > uint64(p.Capacity) {
				e.hits = 0
			}
			e.hits++
		}
		lease.path = append(lease.path, e)
	}
	p.transient += lease.transient
	for len(p.entries)+p.transient+len(path)-len(lease.path) > p.Capacity {
		p.evict()
	}
	for i := len(lease.path); i < len(path); i++ {
		r := path[i]
		e := &entry{Record: r, pins: 1, position: -1, tokens: slices.Clone(tokens[i*p.Size : (i+1)*p.Size])}
		if i > 0 {
			lease.path[i-1].children++
		}
		p.entries[r.ID] = e
		lease.path = append(lease.path, e)
		p.pinned++
	}
	return lease, nil
}

func (e *entry) resident() bool { return e.access != 0 }

// Commit publishes only completed blocks. A second lease may have
// materialized some of them since admission.
func (p *Pool) Commit(lease *Lease, end int) {
	event := &proto.Event{Operation: proto.Operation_INSERT}
	for _, e := range lease.path[lease.Ready:end] {
		if e.resident() {
			continue
		}
		p.clock++
		e.access = p.clock
		event.Records = append(event.Records, e.Wire())
		if len(event.Records) == 2048 {
			p.Publish(event, false)
			event = &proto.Event{Operation: proto.Operation_INSERT}
		}
	}
	if len(event.Records) > 0 {
		p.Publish(event, false)
	}
	lease.Ready = end
}

func (p *Pool) Release(lease *Lease) {
	p.transient -= lease.transient
	for i := len(lease.path) - 1; i >= 0; i-- {
		e := lease.path[i]
		e.pins--
		if e.pins > 0 {
			continue
		}
		p.pinned--
		if !e.resident() {
			p.remove(e)
			continue
		}
		p.clock++
		e.access = p.clock
		p.offer(e)
	}
}

func (p *Pool) Records() Records {
	records := make(Records)
	for id, e := range p.entries {
		if e.resident() {
			records[id] = e.Record
		}
	}
	return records
}
