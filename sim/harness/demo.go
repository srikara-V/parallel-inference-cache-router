package harness

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"cs426.yale.edu/kv/sim/client"
	"cs426.yale.edu/kv/sim/metrics"
	"cs426.yale.edu/kv/sim/workload"
)

func runDemo(ctx context.Context, scenario Scenario) (Result, error) {
	cluster, err := Start(scenario)
	if err != nil {
		return Result{}, err
	}
	defer cluster.Close()

	conn, rpc, err := cluster.Dial()
	if err != nil {
		return Result{}, err
	}
	defer conn.Close()

	placements := &placementSink{}
	prev := slog.Default()
	slog.SetDefault(slog.New(placements))
	defer slog.SetDefault(prev)

	var specs []workload.RequestSpec
	var records []client.Record
	switch scenario.Demo {
	case "reconnect", "reconnect_expired":
		specs, records, err = runReconnectDemo(ctx, cluster, rpc, scenario)
	case "cold_burst", "cold_burst_kill":
		specs, records, err = runColdBurstDemo(ctx, cluster, rpc, scenario)
	case "packing":
		specs, records, err = runPackingDemo(ctx, cluster, rpc, scenario)
	default:
		err = fmt.Errorf("unknown demo %q", scenario.Demo)
	}
	if err != nil {
		return Result{}, err
	}

	stats := cluster.Stats()
	report := metrics.Collect(scenario.Name, scenario.Seed, specs, records, stats)
	summary, err := metrics.Write(scenario.Output.Dir, report, records)
	if err != nil {
		return Result{}, err
	}
	result := Result{Scenario: scenario, Specs: specs, Records: records, Stats: stats, Report: report, Summary: summary, Placements: placements.snapshot()}
	if err := checkDemo(scenario, specs, records, stats, placements.snapshot()); err != nil {
		return result, err
	}
	return result, nil
}

type Placement struct {
	Request string
	Worker  uint32
	Reason  string
}

type placementSink struct {
	mu    sync.Mutex
	items []Placement
}

func (p *placementSink) Enabled(context.Context, slog.Level) bool { return true }

func (p *placementSink) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "placement" {
		return nil
	}
	var item Placement
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "request":
			item.Request = a.Value.String()
		case "worker":
			switch a.Value.Kind() {
			case slog.KindUint64:
				item.Worker = uint32(a.Value.Uint64())
			case slog.KindInt64:
				item.Worker = uint32(a.Value.Int64())
			}
		case "reason":
			item.Reason = a.Value.String()
		}
		return true
	})
	p.mu.Lock()
	p.items = append(p.items, item)
	p.mu.Unlock()
	return nil
}

func (p *placementSink) WithAttrs([]slog.Attr) slog.Handler { return p }
func (p *placementSink) WithGroup(string) slog.Handler      { return p }

func (p *placementSink) snapshot() []Placement {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Placement(nil), p.items...)
}
