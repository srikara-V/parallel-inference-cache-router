// Package syncer reconciles an ordered worker log with the router's projection.
package syncer

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
)

const Buckets = 256

type Snapshot struct {
	Header  *proto.Snapshot
	Records []cache.Record
	offsets [Buckets + 1]int
}

// Freeze hashes sorted, fixed-width records in ranges selected by ID byte.
func Freeze(worker *proto.Identity, seq, id uint64, records cache.Records) *Snapshot {
	header := &proto.Snapshot{Worker: worker, Sequence: seq, SnapshotId: id}
	snap := &Snapshot{Header: header, Records: make([]cache.Record, 0, len(records))}
	for _, r := range records {
		snap.Records = append(snap.Records, r)
	}
	slices.SortFunc(snap.Records, func(a, b cache.Record) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	root := sha256.New()
	offset := 0
	for bucket := range Buckets {
		h := sha256.New()
		for offset < len(records) && int(snap.Records[offset].ID[0]) == bucket {
			r := snap.Records[offset]
			h.Write(r.Namespace[:])
			h.Write(r.Parent[:])
			h.Write(r.ID[:])
			binary.Write(h, binary.BigEndian, r.Depth)
			offset++
		}
		snap.offsets[bucket+1] = offset
		digest := h.Sum(nil)
		header.Ranges = append(header.Ranges, digest)
		root.Write(digest)
	}
	header.Root = root.Sum(nil)
	return snap
}

func (s *Snapshot) Range(bucket int) []cache.Record {
	if bucket == -1 {
		return s.Records
	}
	return s.Records[s.offsets[bucket]:s.offsets[bucket+1]]
}
