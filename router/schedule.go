package router

import (
	"slices"
	"time"

	"cs426.yale.edu/kv/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (server *RouterServerImpl) schedule() {
	tick := time.NewTicker(min(server.config.HeartbeatTimeout/3+1, 50*time.Millisecond))
	defer tick.Stop()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-server.done:
			return
		case <-server.wake:
		case <-timer.C:
		case <-tick.C:
		}
		server.mu.Lock()
		now := server.config.Now()
		server.expire(now)
		var outgoing []*attempt
		if now.Before(server.flushAt) {
			timer.Reset(server.flushAt.Sub(now))
		} else {
			server.flushAt = time.Time{}
			server.arrivals = 0
			if len(server.pending) > 0 {
				outgoing = server.pack(now)
			}
		}
		server.mu.Unlock()
		for _, a := range outgoing {
			go server.dispatch(a)
		}
	}
}

func (server *RouterServerImpl) pack(now time.Time) []*attempt {
	if len(server.planner.Workers) == 0 {
		return nil
	}
	var capacity int
	for _, w := range server.planner.Workers {
		capacity = max(capacity, w.Capacity)
	}
	var outgoing []*attempt
	pending := slices.Clone(server.pending)
	// Scan older windows first, but let feasible work pass blocked requests.
	for len(pending) > 0 {
		count := min(len(pending), server.config.BatchSize)
		batch := make([]*scheduler.Request, 0, count)
		for _, j := range pending[:count] {
			if server.planner.Required(j.request) > capacity {
				server.finish(j, nil, status.Error(codes.ResourceExhausted, "request exceeds cluster capacity"))
			} else if !now.Before(j.retryAt) && j.ctx.Err() == nil {
				batch = append(batch, j.request)
			}
		}
		pending = pending[count:]
		demand := scheduler.Group(batch)
		for len(batch) > 0 {
			start := time.Now()
			choice := server.planner.Next(batch, demand, now)
			server.stats.PlanningNs += time.Since(start).Nanoseconds()
			if choice == nil {
				break
			}
			j := server.jobs[choice.Request.Input.RequestId]
			batch = slices.DeleteFunc(batch, func(r *scheduler.Request) bool { return r == choice.Request })
			server.pending = slices.DeleteFunc(server.pending, func(other *job) bool { return other == j })
			outgoing = append(outgoing, server.start(j, choice, now))
		}
	}
	return outgoing
}

func (server *RouterServerImpl) expire(now time.Time) {
	for _, m := range server.members {
		if m.retired {
			if !m.retiredAt.IsZero() && now.Sub(m.retiredAt) > time.Minute {
				server.reclaim(m)
			}
			continue
		}
		timeout := server.config.HeartbeatTimeout
		if !m.online {
			timeout += server.config.RepairTimeout
		}
		if now.Sub(m.seen) > timeout {
			server.exclude(m)
		}
	}
	for _, a := range server.active {
		if !now.Before(a.expires) {
			server.stats.Expired++
			server.retry(a, status.Error(codes.DeadlineExceeded, "reservation expired"))
		}
	}
}
