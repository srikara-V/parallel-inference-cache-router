package harness

import (
	"time"

	"cs426.yale.edu/kv/router"
	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/gpu"
	"cs426.yale.edu/kv/sim/workload"
	"cs426.yale.edu/kv/worker"
)

func (s Scenario) routerConfig() router.Config {
	cfg := router.DefaultConfig()
	gpu := s.gpuTimes()
	if s.Router.BlockSize > 0 {
		cfg.BlockSize = s.Router.BlockSize
	}
	if s.Router.ReplicaLimit > 0 {
		cfg.ReplicaLimit = s.Router.ReplicaLimit
	}
	if s.Router.BatchSize > 0 {
		cfg.BatchSize = s.Router.BatchSize
	}
	if s.Router.QueueSize > 0 {
		cfg.QueueSize = s.Router.QueueSize
	}
	if s.Router.Retries > 0 {
		cfg.Retries = s.Router.Retries
	}
	if s.Router.Window > 0 {
		cfg.Window = s.Router.Window.Duration()
	}
	cfg.Prefill = gpu.PrefillPerToken
	cfg.Decode = gpu.DecodePerToken
	if s.Router.Prefill > 0 {
		cfg.Prefill = s.Router.Prefill.Duration()
	}
	if s.Router.Decode > 0 {
		cfg.Decode = s.Router.Decode.Duration()
	}
	if s.Router.Aging > 0 {
		cfg.Aging = s.Router.Aging.Duration()
	}
	if s.Router.HeartbeatTimeout > 0 {
		cfg.HeartbeatTimeout = s.Router.HeartbeatTimeout.Duration()
	}
	if s.Router.AttemptTimeout > 0 {
		cfg.AttemptTimeout = s.Router.AttemptTimeout.Duration()
	}
	if s.Router.RepairTimeout > 0 {
		cfg.RepairTimeout = s.Router.RepairTimeout.Duration()
	}
	if s.Router.Policy != "" {
		cfg.Policy = s.Router.Policy
	}
	factor := s.scale()
	cfg.Window = scaleDuration(cfg.Window, factor)
	cfg.Prefill = scaleDuration(cfg.Prefill, factor)
	cfg.Decode = scaleDuration(cfg.Decode, factor)
	cfg.Aging = scaleDuration(cfg.Aging, factor)
	cfg.HeartbeatTimeout = scaleDuration(cfg.HeartbeatTimeout, factor)
	cfg.AttemptTimeout = scaleDuration(cfg.AttemptTimeout, factor)
	cfg.RepairTimeout = scaleDuration(cfg.RepairTimeout, factor)
	cfg.RetryDelay = scaleDuration(cfg.RetryDelay, factor)
	return cfg
}

func (s Scenario) workerConfig(id uint32, addr, epoch string) worker.Config {
	cfg := worker.DefaultConfig()
	cfg.ID = id
	cfg.Address = addr
	cfg.EpochFile = epoch
	if s.Workers.Capacity > 0 {
		cfg.Capacity = s.Workers.Capacity
	}
	if s.Workers.BlockSize > 0 {
		cfg.BlockSize = s.Workers.BlockSize
	} else if s.Router.BlockSize > 0 {
		cfg.BlockSize = s.Router.BlockSize
	}
	if s.Workers.MaxOutstanding > 0 {
		cfg.MaxOutstanding = s.Workers.MaxOutstanding
	}
	if limit := s.Workers.Limits[id]; limit > 0 {
		cfg.MaxOutstanding = limit
	}
	if s.Workers.History > 0 {
		cfg.History = s.Workers.History
	}
	if s.Workers.Heartbeat > 0 {
		cfg.Heartbeat = s.Workers.Heartbeat.Duration()
	}
	if s.Workers.Timeout > 0 {
		cfg.Timeout = s.Workers.Timeout.Duration()
	}
	factor := s.scale()
	cfg.FlushInterval = scaleDuration(cfg.FlushInterval, factor)
	cfg.Heartbeat = scaleDuration(cfg.Heartbeat, factor)
	cfg.Timeout = scaleDuration(cfg.Timeout, factor)
	return cfg
}

func (s Scenario) gpuTimes() gpu.Config {
	cfg := gpu.DefaultConfig()
	if s.Workers.BlockSize > 0 {
		cfg.BlockSize = s.Workers.BlockSize
	} else if s.Router.BlockSize > 0 {
		cfg.BlockSize = s.Router.BlockSize
	}
	if s.GPU.PrefillPerToken > 0 {
		cfg.PrefillPerToken = s.GPU.PrefillPerToken.Duration()
	}
	if s.GPU.DecodePerToken > 0 {
		cfg.DecodePerToken = s.GPU.DecodePerToken.Duration()
	}
	if s.GPU.DecodePerSeq > 0 {
		cfg.DecodePerSeq = s.GPU.DecodePerSeq.Duration()
	}
	if s.Workers.MaxOutstanding > 0 {
		cfg.MaxOutstanding = s.Workers.MaxOutstanding
	}
	return cfg
}

func (s Scenario) gpuConfig() gpu.Config {
	cfg := s.gpuTimes()
	factor := s.scale()
	cfg.PrefillPerToken = scaleDuration(cfg.PrefillPerToken, factor)
	cfg.DecodePerToken = scaleDuration(cfg.DecodePerToken, factor)
	cfg.DecodePerSeq = scaleDuration(cfg.DecodePerSeq, factor)
	cfg.TimeScale = 1
	return cfg
}

func (s Scenario) workloadConfig() workload.Config {
	cfg := workload.DefaultConfig()
	cfg.Seed = s.Seed
	if s.Workload.Trees > 0 {
		cfg.Trees = s.Workload.Trees
	}
	if s.Workload.PrefixTokens > 0 {
		cfg.PrefixTokens = s.Workload.PrefixTokens
	}
	if s.Workload.SuffixMin > 0 {
		cfg.SuffixMin = s.Workload.SuffixMin
	}
	if s.Workload.SuffixMax > 0 {
		cfg.SuffixMax = s.Workload.SuffixMax
	}
	if s.Workload.FanOut > 0 {
		cfg.FanOut = s.Workload.FanOut
	}
	if s.Workload.Depth > 0 {
		cfg.Depth = s.Workload.Depth
	}
	if s.Workload.PoissonPerSec > 0 {
		cfg.PoissonPerSec = s.Workload.PoissonPerSec
	}
	if s.Workload.SiblingBurst > 0 {
		cfg.SiblingBurst = s.Workload.SiblingBurst.Duration()
	}
	if s.Workload.SpawnDelay > 0 {
		cfg.SpawnDelay = s.Workload.SpawnDelay.Duration()
	}
	cfg.ToolCallProb = s.Workload.ToolCallProb
	if s.Workload.ToolPause > 0 {
		cfg.ToolPause = s.Workload.ToolPause.Duration()
	}
	if s.Workload.ToolExtraMin > 0 {
		cfg.ToolExtraMin = s.Workload.ToolExtraMin
	}
	if s.Workload.ToolExtraMax > 0 {
		cfg.ToolExtraMax = s.Workload.ToolExtraMax
	}
	if s.Workload.OutputMin > 0 {
		cfg.OutputMin = s.Workload.OutputMin
	}
	if s.Workload.OutputMax > 0 {
		cfg.OutputMax = s.Workload.OutputMax
	}
	if s.Workload.LifetimeMin > 0 {
		cfg.LifetimeMin = s.Workload.LifetimeMin.Duration()
	}
	if s.Workload.LifetimeMax > 0 {
		cfg.LifetimeMax = s.Workload.LifetimeMax.Duration()
	}
	factor := s.scale()
	cfg.ToolPause = scaleDuration(cfg.ToolPause, factor)
	cfg.SiblingBurst = scaleDuration(cfg.SiblingBurst, factor)
	cfg.SpawnDelay = scaleDuration(cfg.SpawnDelay, factor)
	cfg.LifetimeMin = scaleDuration(cfg.LifetimeMin, factor)
	cfg.LifetimeMax = scaleDuration(cfg.LifetimeMax, factor)
	if factor > 0 && factor != 1 {
		cfg.PoissonPerSec /= factor
	}
	return cfg
}

func (s Scenario) clientConfig() client.Config {
	cfg := client.DefaultConfig()
	// Arrival times are already compressed in workloadConfig.
	cfg.TimeScale = 1
	if s.Client.Timeout > 0 {
		cfg.Timeout = s.Client.Timeout.Duration()
	}
	if s.Client.Retries > 0 {
		cfg.Retries = s.Client.Retries
	}
	if s.Client.RetryBackoff > 0 {
		cfg.RetryBackoff = s.Client.RetryBackoff.Duration()
	}
	return cfg
}

func (s Scenario) faultAt(d Duration) time.Duration {
	return scaleDuration(d.Duration(), s.scale())
}
