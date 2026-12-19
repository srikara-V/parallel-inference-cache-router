// Package workload generates seeded branching-agent inference traffic.
package workload

import (
	"time"

	"cs426.yale.edu/kv/api/proto"
)

// RequestSpec is one Infer submission. Tokens are the full prompt, not a delta:
// children copy the parent prefix so siblings share identical leading tokens.
type RequestSpec struct {
	RequestID    string
	TreeID       string
	BranchID     string
	ParentID     string
	Namespace    *proto.Namespace
	Tokens       []uint32
	OutputTokens uint32
	ArrivalTime  time.Duration
}
