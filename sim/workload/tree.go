package workload

import (
	"fmt"
	"math/rand"
	"time"

	"cs426.yale.edu/kv/api/proto"
)

type branch struct {
	id, parent string
	tokens     []uint32
	arrive     time.Duration
	finish     time.Duration
	depth      int
}

func buildTree(cfg Config, treeIndex int, start time.Duration, arrivals *rand.Rand) []RequestSpec {
	treeID := fmt.Sprintf("tree-%d", treeIndex)
	ns := &proto.Namespace{ModelRevision: cfg.ModelRevision, CacheConfig: cfg.CacheConfig, Domain: treeID}
	rootTokens := tokens(keyedRNG(cfg.Seed, treeID, "root"), cfg.PrefixTokens)
	rootLife := randDuration(arrivals, cfg.LifetimeMin, cfg.LifetimeMax)
	root := branch{id: treeID + "/root", tokens: rootTokens, arrive: start, finish: start + rootLife}

	var specs []RequestSpec
	specs = append(specs, emit(cfg, ns, treeID, root, 0, arrivals)...)
	specs = append(specs, spawn(cfg, ns, treeID, root, arrivals)...)
	return specs
}

func spawn(cfg Config, ns *proto.Namespace, treeID string, parent branch, arrivals *rand.Rand) []RequestSpec {
	if parent.depth >= cfg.Depth {
		return nil
	}
	n := cfg.FanOut
	if n > 1 {
		n = 1 + arrivals.Intn(cfg.FanOut) // uneven fan-out, at least one child
	}
	var specs []RequestSpec
	burstStart := parent.arrive + cfg.SpawnDelay
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s/%d", parent.id, i)
		arrive := burstStart + randDuration(arrivals, 0, cfg.SiblingBurst)
		// Correlated lifetimes: a finished ancestor cancels unborn descendants.
		if arrive >= parent.finish {
			continue
		}
		suffixLen := randInt(keyedRNG(cfg.Seed, treeID, id, "len"), cfg.SuffixMin, cfg.SuffixMax)
		suffix := tokens(keyedRNG(cfg.Seed, treeID, id, "suffix"), suffixLen)
		life := randDuration(arrivals, cfg.LifetimeMin, cfg.LifetimeMax)
		child := branch{
			id: id, parent: parent.id, tokens: appendTokens(parent.tokens, suffix),
			arrive: arrive, finish: arrive + life, depth: parent.depth + 1,
		}
		if child.finish > parent.finish {
			child.finish = parent.finish
		}
		specs = append(specs, emit(cfg, ns, treeID, child, 0, arrivals)...)
		specs = append(specs, spawn(cfg, ns, treeID, child, arrivals)...)
	}
	return specs
}

func emit(cfg Config, ns *proto.Namespace, treeID string, b branch, seq int, arrivals *rand.Rand) []RequestSpec {
	out := uint32(randInt(arrivals, cfg.OutputMin, cfg.OutputMax))
	specs := []RequestSpec{{
		RequestID: fmt.Sprintf("%s#%d", b.id, seq), TreeID: treeID, BranchID: b.id, ParentID: b.parent,
		Namespace: ns, Tokens: b.tokens, OutputTokens: out, ArrivalTime: b.arrive,
	}}
	if arrivals.Float64() >= cfg.ToolCallProb {
		return specs
	}
	resumeAt := b.arrive + cfg.ToolPause
	if resumeAt >= b.finish {
		return specs
	}
	extraLen := randInt(keyedRNG(cfg.Seed, treeID, b.id, "resume-len"), cfg.ToolExtraMin, cfg.ToolExtraMax)
	extra := tokens(keyedRNG(cfg.Seed, treeID, b.id, "resume"), extraLen)
	resumed := b
	resumed.tokens = appendTokens(b.tokens, extra)
	resumed.arrive = resumeAt
	return append(specs, emitResume(cfg, ns, treeID, resumed, arrivals)...)
}

func emitResume(cfg Config, ns *proto.Namespace, treeID string, b branch, arrivals *rand.Rand) []RequestSpec {
	out := uint32(randInt(arrivals, cfg.OutputMin, cfg.OutputMax))
	return []RequestSpec{{
		RequestID: fmt.Sprintf("%s#1", b.id), TreeID: treeID, BranchID: b.id, ParentID: b.parent,
		Namespace: ns, Tokens: b.tokens, OutputTokens: out, ArrivalTime: b.arrive,
	}}
}
