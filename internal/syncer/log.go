package syncer

import (
	"time"

	"cs426.yale.edu/kv/api/proto"
	pb "google.golang.org/protobuf/proto"
)

// Log shares the pool lock. Published entries are immutable, so slow RPCs
// can retain a batch without preventing the ring from wrapping.
type Log struct {
	Sequence uint64
	ring     []*proto.Event
}

func MakeLog(size int) Log { return Log{ring: make([]*proto.Event, size)} }

func (l *Log) Append(event *proto.Event) {
	l.Sequence++
	event.Sequence = l.Sequence
	event.CreatedNs = time.Now().UnixNano()
	l.ring[l.Sequence%uint64(len(l.ring))] = event
}

// Read returns a bounded contiguous page. False means history expired.
func (l *Log) Read(first, last uint64, limit int) ([]*proto.Event, bool) {
	if first == 0 || last > l.Sequence || l.Sequence-first >= uint64(len(l.ring)) && first <= l.Sequence {
		return nil, false
	}
	var events []*proto.Event
	size := 0
	for seq := first; seq <= last && len(events) < limit; seq++ {
		event := l.ring[seq%uint64(len(l.ring))]
		size += pb.Size(event)
		if size > 2<<20 {
			break
		}
		events = append(events, event)
	}
	return events, true
}
