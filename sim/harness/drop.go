package harness

import (
	"context"
	"math/rand"

	"cs426.yale.edu/kv/api/proto"
	"google.golang.org/grpc"
	pb "google.golang.org/protobuf/proto"
)

// dropInterceptor sits on the worker→router Sync stream. Dropping a batch's
// events leaves Last ahead of the router, which forces replay without
// changing router code.
func (c *Cluster) dropInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil || desc.StreamName != "Sync" {
			return stream, err
		}
		return &dropStream{ClientStream: stream, cluster: c, rng: rand.New(rand.NewSource(c.Scenario.Seed + 17))}, nil
	}
}

type dropStream struct {
	grpc.ClientStream
	cluster *Cluster
	rng     *rand.Rand
	held    *proto.Batch
}

func (s *dropStream) SendMsg(m any) error {
	batch, ok := m.(*proto.Batch)
	if !ok || !s.cluster.drop.Load() {
		return s.ClientStream.SendMsg(m)
	}
	if len(batch.Events) > 0 && s.rng.Float64() < s.cluster.dropPct {
		dropped := cloneBatch(batch)
		dropped.Events = nil
		dropped.First = 0
		return s.ClientStream.SendMsg(dropped)
	}
	return s.ClientStream.SendMsg(batch)
}

func cloneBatch(batch *proto.Batch) *proto.Batch {
	return pb.Clone(batch).(*proto.Batch)
}
