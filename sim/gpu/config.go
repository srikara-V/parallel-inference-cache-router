// Package gpu provides a timing-model implementation of worker.Executor for
// simulations and local demos without a real GPU stack.
package gpu

import "time"

// Config drives simulated prefill/decode latency. TimeScale multiplies every
// computed delay so scenarios can run faster or slower without retuning tokens.
type Config struct {
	BlockSize       int
	PrefillPerToken time.Duration
	DecodePerToken  time.Duration
	TimeScale       float64
}

func DefaultConfig() Config {
	return Config{
		BlockSize:       32,
		PrefillPerToken: 50 * time.Microsecond,
		DecodePerToken:  20 * time.Millisecond,
		TimeScale:       1,
	}
}

func (c Config) scaled(d time.Duration) time.Duration {
	if c.TimeScale <= 0 {
		return 0
	}
	return time.Duration(float64(d) * c.TimeScale)
}
