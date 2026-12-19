package client

import (
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/sim/workload"
	"google.golang.org/grpc/status"
)

// Record is one completed Infer attempt series. ErrorCode is empty on success.
type Record struct {
	RequestID        string
	TreeID           string
	BranchID         string
	ParentID         string
	SubmitTime       time.Time
	FinishTime       time.Time
	Attempts         int
	WorkerID         uint32
	Epoch            uint64
	ReusedTokens     uint32
	RecomputedTokens uint32
	QueueNs          int64
	FirstTokenNs     int64
	ServiceNs        int64
	ElapsedNs        int64
	Reason           string
	ErrorCode        string
	Error            string
}

func recordFrom(spec workload.RequestSpec, submit time.Time, attempts int, result *proto.Result, err error) Record {
	rec := Record{
		RequestID:  spec.RequestID,
		TreeID:     spec.TreeID,
		BranchID:   spec.BranchID,
		ParentID:   spec.ParentID,
		SubmitTime: submit,
		FinishTime: time.Now(),
		Attempts:   attempts,
	}
	if err != nil {
		rec.ErrorCode = status.Code(err).String()
		rec.Error = err.Error()
		return rec
	}
	rec.WorkerID = result.GetWorker().GetWorkerId()
	rec.Epoch = result.GetWorker().GetEpoch()
	rec.ReusedTokens = result.GetReusedTokens()
	rec.RecomputedTokens = result.GetRecomputedTokens()
	rec.QueueNs = result.GetQueueNs()
	rec.FirstTokenNs = result.GetFirstTokenNs()
	rec.ServiceNs = result.GetServiceNs()
	rec.ElapsedNs = result.GetElapsedNs()
	rec.Reason = result.GetReason()
	return rec
}
