package router

import (
	"maps"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Stats contains cumulative counters and instantaneous queue sizes.
// Times are nanoseconds. Worker execution timings stay on each Result.
type Stats struct {
	LookupNs, QueueNs, FirstTokenNs, ServiceNs        int64
	P50Ns, P95Ns, P99Ns                               int64
	Completed, Failed, Cancelled                      int
	Pending, Active, Workers                          int
	Executions, Replicas, Joins, Expired, Retries     int
	Hits, StalePredictions, Evictions                 int
	ReusedTokens, RecomputedTokens                    uint64
	PlanningNs, EventLagNs, RecoveryNs, RecoveryBytes int64
	Batches, Events, RecoveryRPCs                     int
	Recoveries                                        map[string]int
}

func (server *RouterServerImpl) Stats() Stats {
	server.mu.Lock()

	stats := server.stats
	stats.Recoveries = maps.Clone(stats.Recoveries)
	stats.Pending = len(server.pending)
	stats.Active = len(server.active)
	stats.Workers = len(server.planner.Workers)
	stats.LookupNs = server.planner.LookupTime.Nanoseconds()
	sample := slices.Clone(server.latencies[:min(stats.Completed, len(server.latencies))])
	server.mu.Unlock()
	// Nearest-rank percentiles over the most recent 4096 completions.
	if n := len(sample); n > 0 {
		slices.Sort(sample)
		stats.P50Ns = sample[(50*n-1)/100]
		stats.P95Ns = sample[(95*n-1)/100]
		stats.P99Ns = sample[(99*n-1)/100]
	}
	return stats
}

func (server *RouterServerImpl) record(j *job) {
	stats := &server.stats
	if j.err != nil {
		switch status.Code(j.err) {
		case codes.Canceled, codes.DeadlineExceeded:
			stats.Cancelled++
		default:
			stats.Failed++
		}
		return
	}
	result := j.result
	server.latencies[stats.Completed%len(server.latencies)] = result.ElapsedNs
	stats.Completed++
	stats.QueueNs += result.QueueNs
	stats.ServiceNs += result.ServiceNs
	stats.FirstTokenNs += result.FirstTokenNs
	if result.ReusedTokens > 0 {
		stats.Hits++
	}
	if result.Reason == "wait_then_reuse" && int(result.ReusedTokens) >= j.request.WaitingFor*server.config.BlockSize {
		stats.Joins++
	}
	if int(result.ReusedTokens) < int(result.ExpectedBlocks)*server.config.BlockSize {
		stats.StalePredictions++
	}
	stats.ReusedTokens += uint64(result.ReusedTokens)
	stats.RecomputedTokens += uint64(result.RecomputedTokens)
}
