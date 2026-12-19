package workload

import (
	"fmt"

	"cs426.yale.edu/kv/api/proto"
)

// Simultaneous builds n requests that share one prefix and arrive together.
func Simultaneous(seed int64, n, prefix, suffix int) []RequestSpec {
	if n < 1 {
		n = 1
	}
	if prefix < 32 {
		prefix = 32
	}
	if suffix < 1 {
		suffix = 32
	}
	ns := &proto.Namespace{ModelRevision: "sim", CacheConfig: "default", Domain: "burst"}
	shared := tokens(keyedRNG(seed, "burst", "prefix"), prefix)
	specs := make([]RequestSpec, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("burst-%d", i)
		extra := tokens(keyedRNG(seed, "burst", id), suffix)
		specs[i] = RequestSpec{
			RequestID: id, TreeID: "burst", BranchID: id, Namespace: ns,
			Tokens: appendTokens(shared, extra), OutputTokens: 1,
		}
		if i > 0 {
			specs[i].ParentID = "burst-0"
		}
	}
	return specs
}
