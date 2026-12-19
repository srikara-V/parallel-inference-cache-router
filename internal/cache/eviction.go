package cache

import (
	"container/heap"

	"cs426.yale.edu/kv/api/proto"
)

type leafHeap []*entry

func (h leafHeap) Len() int           { return len(h) }
func (h leafHeap) Less(i, j int) bool { return h[i].access < h[j].access }
func (h leafHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].position = i
	h[j].position = j
}

func (h *leafHeap) Push(value any) {
	e := value.(*entry)
	e.position = len(*h)
	*h = append(*h, e)
}

func (h *leafHeap) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	e.position = -1
	return e
}

func (p *Pool) offer(e *entry) {
	if e.children == 0 && e.pins == 0 {
		heap.Push(&p.leaves, e)
	}
}

func (p *Pool) remove(e *entry) {
	delete(p.entries, e.ID)
	if parent := p.entries[e.Parent]; parent != nil {
		parent.children--
		p.offer(parent)
	}
}

func (p *Pool) evict() {
	victim := heap.Pop(&p.leaves).(*entry)
	p.remove(victim)
	p.Publish(&proto.Event{Operation: proto.Operation_EVICT, Records: []*proto.Record{victim.Wire()}}, victim.hits >= p.Priority)
}
