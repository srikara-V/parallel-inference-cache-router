package workload

import "time"

// Config controls tree shape, arrivals, pauses, and lifetimes. Seed is the only
// source of randomness so the same config always yields the same request stream.
type Config struct {
	Seed int64

	Trees         int
	PrefixTokens  int
	SuffixMin     int
	SuffixMax     int
	FanOut        int
	Depth         int
	OutputMin     int
	OutputMax     int
	PoissonPerSec float64
	SiblingBurst  time.Duration
	SpawnDelay    time.Duration

	ToolCallProb float64
	ToolPause    time.Duration
	ToolExtraMin int
	ToolExtraMax int

	LifetimeMin time.Duration
	LifetimeMax time.Duration

	ModelRevision string
	CacheConfig   string
}

func DefaultConfig() Config {
	return Config{
		Seed:          1,
		Trees:         4,
		PrefixTokens:  65536,
		SuffixMin:     2048,
		SuffixMax:     8192,
		FanOut:        3,
		Depth:         2,
		OutputMin:     16,
		OutputMax:     64,
		PoissonPerSec: 2,
		SiblingBurst:  3 * time.Millisecond,
		SpawnDelay:    20 * time.Millisecond,
		ToolCallProb:  0.3,
		ToolPause:     50 * time.Millisecond,
		ToolExtraMin:  256,
		ToolExtraMax:  1024,
		LifetimeMin:   200 * time.Millisecond,
		LifetimeMax:   2 * time.Second,
		ModelRevision: "sim",
		CacheConfig:   "default",
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.Trees == 0 {
		c.Trees = d.Trees
	}
	if c.PrefixTokens == 0 {
		c.PrefixTokens = d.PrefixTokens
	}
	if c.SuffixMin == 0 {
		c.SuffixMin = d.SuffixMin
	}
	if c.SuffixMax == 0 {
		c.SuffixMax = d.SuffixMax
	}
	if c.FanOut == 0 {
		c.FanOut = d.FanOut
	}
	if c.Depth == 0 {
		c.Depth = d.Depth
	}
	if c.OutputMin == 0 {
		c.OutputMin = d.OutputMin
	}
	if c.OutputMax == 0 {
		c.OutputMax = d.OutputMax
	}
	if c.PoissonPerSec == 0 {
		c.PoissonPerSec = d.PoissonPerSec
	}
	if c.SiblingBurst == 0 {
		c.SiblingBurst = d.SiblingBurst
	}
	if c.SpawnDelay == 0 {
		c.SpawnDelay = d.SpawnDelay
	}
	if c.ToolPause == 0 {
		c.ToolPause = d.ToolPause
	}
	if c.ToolExtraMin == 0 {
		c.ToolExtraMin = d.ToolExtraMin
	}
	if c.ToolExtraMax == 0 {
		c.ToolExtraMax = d.ToolExtraMax
	}
	if c.LifetimeMin == 0 {
		c.LifetimeMin = d.LifetimeMin
	}
	if c.LifetimeMax == 0 {
		c.LifetimeMax = d.LifetimeMax
	}
	if c.ModelRevision == "" {
		c.ModelRevision = d.ModelRevision
	}
	if c.CacheConfig == "" {
		c.CacheConfig = d.CacheConfig
	}
	if c.SuffixMax < c.SuffixMin {
		c.SuffixMax = c.SuffixMin
	}
	if c.OutputMax < c.OutputMin {
		c.OutputMax = c.OutputMin
	}
	if c.ToolExtraMax < c.ToolExtraMin {
		c.ToolExtraMax = c.ToolExtraMin
	}
	if c.LifetimeMax < c.LifetimeMin {
		c.LifetimeMax = c.LifetimeMin
	}
	return c
}
