// Package client submits generated requests to Router.Infer and records outcomes.
package client

import "time"

// Config controls arrival pacing and client-side retries. TimeScale multiplies
// each RequestSpec.ArrivalTime so a scenario can run faster than wall-clock.
type Config struct {
	TimeScale    float64
	Timeout      time.Duration
	Retries      int
	RetryBackoff time.Duration
}

func DefaultConfig() Config {
	return Config{
		TimeScale:    1,
		Timeout:      30 * time.Second,
		Retries:      2,
		RetryBackoff: 20 * time.Millisecond,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.TimeScale == 0 {
		c.TimeScale = d.TimeScale
	}
	if c.Timeout == 0 {
		c.Timeout = d.Timeout
	}
	if c.Retries < 0 {
		c.Retries = 0
	}
	if c.RetryBackoff == 0 {
		c.RetryBackoff = d.RetryBackoff
	}
	return c
}

func (c Config) scaled(arrival time.Duration) time.Duration {
	if c.TimeScale <= 0 {
		return 0
	}
	return time.Duration(float64(arrival) * c.TimeScale)
}
