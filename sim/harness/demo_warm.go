package harness

import (
	"context"
	"fmt"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (c *Cluster) executeLocal(id uint32, requestID string, ns *proto.Namespace, tokens []uint32) error {
	w := c.worker(id)
	if w == nil {
		return fmt.Errorf("unknown worker %d", id)
	}
	conn, err := grpc.NewClient(w.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = proto.NewWorkerClient(conn).Execute(context.Background(), &proto.ExecuteRequest{
		Request:   &proto.InferRequest{RequestId: requestID, Namespace: ns, Tokens: tokens, OutputTokens: 1},
		Worker:    &proto.Identity{WorkerId: id, Epoch: w.epoch},
		AttemptId: uint64(time.Now().UnixNano()),
	})
	return err
}

func (c *Cluster) waitEvents(before int) error {
	deadline := time.Now().Add(c.Scenario.waitOnline())
	for time.Now().Before(deadline) {
		if c.Router != nil && c.Router.Stats().Events > before {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for cache events")
}

func mutateTokens(i int) []uint32 {
	tokens := make([]uint32, 64)
	for j := range tokens {
		tokens[j] = uint32(i*64 + j + 1)
	}
	return tokens
}

func mutateNamespace() *proto.Namespace {
	return &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "fault-mutate"}
}
