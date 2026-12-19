// Package gpu provides a timing-model implementation of worker.Executor for
// simulations and local demos without a real GPU stack.
package gpu

import "time"

// Config drives simulated prefill/decode latency. TimeScale multiplies every
// computed delay so scenarios can run faster or slower without retuning tokens.
//
// Contention on one worker:
//   - Prefill is exclusive. Concurrent prefills run one at a time; wait time is
//     reported as Timing.Queue.
//   - Decode is batched. Each output token costs
//     DecodePerToken + DecodePerSeq * active, with active capped by MaxOutstanding.
//     Defaults 12ms + 8ms make one sequence take 20ms per output token.
type Config struct {
	BlockSize       int
	PrefillPerToken time.Duration
	DecodePerToken  time.Duration // decode step base
	DecodePerSeq    time.Duration // extra decode step time per active sequence
	MaxOutstanding  int
	TimeScale       float64
}

func DefaultConfig() Config {
	return Config{
		BlockSize:       32,
		PrefillPerToken: 50 * time.Microsecond,
		DecodePerToken:  12 * time.Millisecond,
		DecodePerSeq:    8 * time.Millisecond,
		MaxOutstanding:  16,
		TimeScale:       1,
	}
}

func (c Config) scaled(d time.Duration) time.Duration {
	if c.TimeScale <= 0 {
		return 0
	}
	return time.Duration(float64(d) * c.TimeScale)
}

func (c Config) decodeStep(active int) time.Duration {
	if active < 1 {
		active = 1
	}
	if c.MaxOutstanding > 0 && active > c.MaxOutstanding {
		active = c.MaxOutstanding
	}
	return c.scaled(c.DecodePerToken + time.Duration(active)*c.DecodePerSeq)
}
