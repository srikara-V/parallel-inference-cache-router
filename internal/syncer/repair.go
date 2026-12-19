package syncer

import (
	"bytes"
	"context"
	"errors"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	pb "google.golang.org/protobuf/proto"
)

type Recovery struct {
	Mode         string
	Bytes, Calls int
}

func (r *Recovery) Repair(ctx context.Context, client proto.WorkerClient, worker *proto.Identity, seq uint64, local cache.Records) (cache.Records, uint64, error) {
	r.Calls++
	header, err := client.BeginSnapshot(ctx, worker)
	if err != nil {
		return nil, 0, err
	}
	r.Bytes += pb.Size(header)
	q := &proto.Query{Worker: worker, SnapshotId: header.SnapshotId}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		r.Calls++
		client.EndSnapshot(cleanup, q)
	}()
	if !pb.Equal(worker, header.Worker) || header.Sequence < seq || len(header.Ranges) != Buckets {
		return nil, 0, errors.New("invalid snapshot cut")
	}
	own := Freeze(worker, seq, 0, local)
	var changed []int
	staged := make(cache.Records)
	for i, digest := range header.Ranges {
		if !bytes.Equal(digest, own.Header.Ranges[i]) {
			changed = append(changed, i)
			continue
		}
		for _, record := range own.Range(i) {
			staged[record.ID] = record
		}
	}
	r.Mode = "merkle"
	if len(changed) > Buckets/2 || (len(local) == 0 && len(changed) > 0) {
		r.Mode = "snapshot"
		changed = []int{-1}
		clear(staged)
	}
	for _, bucket := range changed {
		q.Bucket = int32(bucket)
		q.Offset = 0
		if err := r.read(ctx, client, q, staged); err != nil {
			return nil, 0, err
		}
	}
	for _, record := range staged {
		if !staged.Connected(record) {
			return nil, 0, errors.New("disconnected snapshot")
		}
	}
	if !bytes.Equal(header.Root, Freeze(worker, header.Sequence, 0, staged).Header.Root) {
		return nil, 0, errors.New("snapshot digest mismatch")
	}
	return staged, header.Sequence, nil
}

func (r *Recovery) read(ctx context.Context, client proto.WorkerClient, q *proto.Query, staged cache.Records) error {
	for {
		r.Calls++
		page, err := client.ReadRange(ctx, q)
		if err != nil {
			return err
		}
		r.Bytes += pb.Size(page)
		for _, wire := range page.Records {
			record, err := cache.Parse(wire)
			if err != nil {
				return err
			}
			if q.Bucket >= 0 && int32(record.ID[0]) != q.Bucket {
				return errors.New("wrong snapshot range")
			}
			staged[record.ID] = record
		}
		if page.Next == 0 {
			return nil
		}
		if page.Next <= q.Offset {
			return errors.New("invalid snapshot cursor")
		}
		q.Offset = page.Next
	}
}
