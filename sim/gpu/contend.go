package gpu

import "time"

// occupyPrefill waits for the worker's exclusive prefill slot and returns the
// queue delay. The caller must call releasePrefill when prefill finishes.
func (s *Simulator) occupyPrefill(id uint64, remaining time.Duration) time.Duration {
	start := time.Now()
	s.mu.Lock()
	s.queued++
	s.setRemainLocked(id, remaining)
	s.mu.Unlock()
	s.reportLoad()
	s.prefill.Lock()
	s.mu.Lock()
	s.queued--
	s.prefilling++
	s.mu.Unlock()
	s.reportLoad()
	return time.Since(start)
}

func (s *Simulator) releasePrefill() {
	s.prefill.Unlock()
	s.mu.Lock()
	s.prefilling--
	s.mu.Unlock()
	s.reportLoad()
}

func (s *Simulator) beginDecode(id uint64, remaining time.Duration) {
	s.mu.Lock()
	s.decoding++
	s.setRemainLocked(id, remaining)
	s.mu.Unlock()
	s.reportLoad()
}

func (s *Simulator) endDecode(id uint64) {
	s.mu.Lock()
	s.decoding--
	delete(s.remain, id)
	s.mu.Unlock()
	s.reportLoad()
}

func (s *Simulator) dropRemain(id uint64) {
	s.mu.Lock()
	delete(s.remain, id)
	s.mu.Unlock()
	s.reportLoad()
}

func (s *Simulator) activeDecode() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decoding
}

func (s *Simulator) noteRemain(id uint64, remaining time.Duration) {
	s.mu.Lock()
	s.setRemainLocked(id, remaining)
	s.mu.Unlock()
	s.reportLoad()
}

func (s *Simulator) setRemainLocked(id uint64, remaining time.Duration) {
	if s.remain == nil {
		s.remain = make(map[uint64]time.Duration)
	}
	s.remain[id] = remaining
}

func (s *Simulator) reportLoad() {
	if s.server == nil {
		return
	}
	s.mu.Lock()
	queued, active := s.queued, s.prefilling+s.decoding
	var remaining time.Duration
	for _, item := range s.remain {
		remaining = max(remaining, item)
	}
	s.mu.Unlock()
	s.server.ReportLoad(uint32(queued), uint32(active), remaining)
}
