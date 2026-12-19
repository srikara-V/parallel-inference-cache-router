package gpu

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"cs426.yale.edu/kv/api/proto"
	"cs426.yale.edu/kv/internal/cache"
	"cs426.yale.edu/kv/worker"
)

// Simulator implements worker.Executor. Attach the worker server before
// Execute runs so ReportLoad heartbeats reach the router.
type Simulator struct {
	cfg    Config
	stall  atomic.Bool
	server *worker.WorkerServerImpl

	prefill                      sync.Mutex
	mu                           sync.Mutex
	queued, prefilling, decoding int
	remain                       map[uint64]time.Duration
}

func New(cfg Config) *Simulator {
	defaults := DefaultConfig()
	if cfg.BlockSize < 1 {
		cfg.BlockSize = defaults.BlockSize
	}
	if cfg.MaxOutstanding < 1 {
		cfg.MaxOutstanding = defaults.MaxOutstanding
	}
	return &Simulator{cfg: cfg}
}

func (s *Simulator) Attach(server *worker.WorkerServerImpl) { s.server = server }

func (s *Simulator) SetStall(on bool) { s.stall.Store(on) }

func (s *Simulator) Stalled() bool { return s.stall.Load() }

func (s *Simulator) Executor() worker.Executor { return s.execute }

func (s *Simulator) execute(ctx context.Context, request *proto.ExecuteRequest, reused int, publish func(int) error) (worker.Timing, error) {
	if s.stall.Load() {
		<-ctx.Done()
		return worker.Timing{}, ctx.Err()
	}
	if s.server == nil {
		panic("gpu.Simulator: Attach before Execute")
	}
	size := s.cfg.BlockSize
	input := request.Request
	path := cache.Blocks(input, size)
	totalBlocks := len(path)
	readyBlocks := reused / size
	tokens := len(input.Tokens)
	private := tokens - reused
	if private < 0 {
		private = 0
	}

	prefillAll := s.cfg.scaled(time.Duration(private) * s.cfg.PrefillPerToken)
	prefillPerBlock := time.Duration(0)
	if totalBlocks > readyBlocks {
		prefillPerBlock = prefillAll / time.Duration(totalBlocks-readyBlocks)
	}

	decodeAll := time.Duration(input.OutputTokens) * s.cfg.decodeStep(1)
	queue := s.occupyPrefill(request.AttemptId, prefillAll+decodeAll)
	start := time.Now()
	for block := readyBlocks + 1; block <= totalBlocks; block++ {
		s.noteRemain(request.AttemptId, prefillPerBlock*time.Duration(totalBlocks-block+1)+decodeAll)
		if err := s.wait(ctx, prefillPerBlock); err != nil {
			s.releasePrefill()
			s.dropRemain(request.AttemptId)
			return worker.Timing{}, err
		}
		if err := publish(block); err != nil {
			s.releasePrefill()
			s.dropRemain(request.AttemptId)
			return worker.Timing{}, err
		}
	}
	s.releasePrefill()

	firstToken := time.Since(start)
	s.beginDecode(request.AttemptId, decodeAll)
	for i := uint32(0); i < input.OutputTokens; i++ {
		step := s.cfg.decodeStep(s.activeDecode())
		s.noteRemain(request.AttemptId, time.Duration(input.OutputTokens-i)*step)
		if err := s.wait(ctx, step); err != nil {
			s.endDecode(request.AttemptId)
			return worker.Timing{}, err
		}
	}
	s.endDecode(request.AttemptId)
	service := time.Since(start)
	return worker.Timing{Queue: queue, FirstToken: firstToken, Service: service}, nil
}

func (s *Simulator) wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
