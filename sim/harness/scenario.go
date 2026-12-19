// Package harness runs the router and workers in one process from a scenario file.
package harness

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Scenario is the single config that controls a simulate run. Seed drives every RNG.
type Scenario struct {
	Name       string       `yaml:"name"`
	Seed       int64        `yaml:"seed"`
	TimeScale  float64      `yaml:"time_scale"`
	Router     RouterFile   `yaml:"router"`
	Workers    WorkersFile  `yaml:"workers"`
	GPU        GPUFile      `yaml:"gpu"`
	Workload   WorkloadFile `yaml:"workload"`
	Client     ClientFile   `yaml:"client"`
	Check      CheckFile    `yaml:"check"`
	Output     OutputFile   `yaml:"output"`
	Faults     []FaultFile  `yaml:"faults"`
	Policies   []string     `yaml:"policies"`
	Demo       string       `yaml:"demo"`
	DemoWorker uint32       `yaml:"demo_worker"`
	Mutations  int          `yaml:"mutations"`
	Burst      int          `yaml:"burst"`
	SkipWrite  bool         `yaml:"-"`
}

type RouterFile struct {
	BlockSize        int      `yaml:"block_size"`
	ReplicaLimit     int      `yaml:"replica_limit"`
	BatchSize        int      `yaml:"batch_size"`
	QueueSize        int      `yaml:"queue_size"`
	Retries          int      `yaml:"retries"`
	Window           Duration `yaml:"window"`
	Prefill          Duration `yaml:"prefill"`
	Decode           Duration `yaml:"decode"`
	Aging            Duration `yaml:"aging"`
	HeartbeatTimeout Duration `yaml:"heartbeat_timeout"`
	AttemptTimeout   Duration `yaml:"attempt_timeout"`
	RepairTimeout    Duration `yaml:"repair_timeout"`
	Policy           string   `yaml:"policy"`
}

type WorkersFile struct {
	Count          int            `yaml:"count"`
	Capacity       int            `yaml:"capacity"`
	BlockSize      int            `yaml:"block_size"`
	MaxOutstanding int            `yaml:"max_outstanding"`
	Limits         map[uint32]int `yaml:"limits"`
	History        int            `yaml:"history"`
	Heartbeat      Duration       `yaml:"heartbeat"`
	Timeout        Duration       `yaml:"timeout"`
}

type GPUFile struct {
	PrefillPerToken Duration `yaml:"prefill_per_token"`
	DecodePerToken  Duration `yaml:"decode_per_token"`
	DecodePerSeq    Duration `yaml:"decode_per_seq"`
	TimeScale       float64  `yaml:"time_scale"`
}

type WorkloadFile struct {
	Trees         int      `yaml:"trees"`
	PrefixTokens  int      `yaml:"prefix_tokens"`
	SuffixMin     int      `yaml:"suffix_min"`
	SuffixMax     int      `yaml:"suffix_max"`
	FanOut        int      `yaml:"fan_out"`
	Depth         int      `yaml:"depth"`
	PoissonPerSec float64  `yaml:"poisson_per_sec"`
	SiblingBurst  Duration `yaml:"sibling_burst"`
	SpawnDelay    Duration `yaml:"spawn_delay"`
	ToolCallProb  float64  `yaml:"tool_call_prob"`
	ToolPause     Duration `yaml:"tool_pause"`
	ToolExtraMin  int      `yaml:"tool_extra_min"`
	ToolExtraMax  int      `yaml:"tool_extra_max"`
	OutputMin     int      `yaml:"output_min"`
	OutputMax     int      `yaml:"output_max"`
	LifetimeMin   Duration `yaml:"lifetime_min"`
	LifetimeMax   Duration `yaml:"lifetime_max"`
}

type ClientFile struct {
	Timeout      Duration `yaml:"timeout"`
	Retries      int      `yaml:"retries"`
	RetryBackoff Duration `yaml:"retry_backoff"`
}

type CheckFile struct {
	MinSiblingReuse int `yaml:"min_sibling_reuse"`
}

type OutputFile struct {
	Dir string `yaml:"dir"`
}

type FaultFile struct {
	Type         string   `yaml:"type"`
	Worker       uint32   `yaml:"worker"`
	At           Duration `yaml:"at"`
	RecoverAfter Duration `yaml:"recover_after"`
	DropPct      float64  `yaml:"drop_pct"`
	Mutations    int      `yaml:"mutations"`
}

func Load(path string) (Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Scenario{}, err
	}
	var scenario Scenario
	if err := yaml.Unmarshal(data, &scenario); err != nil {
		return Scenario{}, err
	}
	scenario.applyDefaults()
	if scenario.Seed == 0 {
		return Scenario{}, fmt.Errorf("seed is required")
	}
	return scenario, nil
}

func (s *Scenario) applyDefaults() {
	if s.TimeScale == 0 {
		s.TimeScale = 1
	}
	if s.Workers.Count == 0 {
		s.Workers.Count = 2
	}
	if s.DemoWorker == 0 {
		s.DemoWorker = 1
	}
	if s.Mutations == 0 {
		s.Mutations = 4
	}
	if s.Burst == 0 {
		s.Burst = 6
	}
	if s.Output.Dir == "" {
		s.Output.Dir = "results/" + s.Name
		if s.Name == "" {
			s.Output.Dir = "results/run"
		}
	}
}

func (s Scenario) waitOnline() time.Duration { return 5 * time.Second }
