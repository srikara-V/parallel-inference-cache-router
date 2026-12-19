package gpu

import (
	"context"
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
}

func New(cfg Config) *Simulator {
	if cfg.BlockSize < 1 {
		cfg.BlockSize = DefaultConfig().BlockSize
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
	decodeAll := s.cfg.scaled(time.Duration(input.OutputTokens) * s.cfg.DecodePerToken)
	prefillPerBlock := time.Duration(0)
	if totalBlocks > readyBlocks {
		prefillPerBlock = prefillAll / time.Duration(totalBlocks-readyBlocks)
	}

	start := time.Now()
	s.report(0, 1, prefillAll+decodeAll)

	for block := readyBlocks + 1; block <= totalBlocks; block++ {
		remaining := prefillPerBlock*time.Duration(totalBlocks-block+1) + decodeAll
		s.report(0, 1, remaining)
		if err := s.wait(ctx, prefillPerBlock); err != nil {
			return worker.Timing{}, err
		}
		if err := publish(block); err != nil {
			return worker.Timing{}, err
		}
	}

	firstToken := time.Since(start)
	s.report(0, 1, decodeAll)
	if err := s.wait(ctx, decodeAll); err != nil {
		return worker.Timing{}, err
	}
	s.report(0, 0, 0)
	service := time.Since(start)
	return worker.Timing{FirstToken: firstToken, Service: service}, nil
}

func (s *Simulator) report(queued, active uint32, remaining time.Duration) {
	s.server.ReportLoad(queued, active, remaining)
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