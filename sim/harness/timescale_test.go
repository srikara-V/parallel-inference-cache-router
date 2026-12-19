package harness_test

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"cs426.yale.edu/kv/sim/harness"
)

func TestTimeScalePreservesPlacementAndTokens(t *testing.T) {
	base := harness.Scenario{
		Name:      "timescale",
		Seed:      1,
		TimeScale: 1,
		Router: harness.RouterFile{
			ReplicaLimit: 1,
			Window:       harness.Duration(200 * time.Millisecond),
			BatchSize:    32,
		},
		Workers: harness.WorkersFile{Count: 2, Capacity: 8192, MaxOutstanding: 16},
		Workload: harness.WorkloadFile{
			Trees:        1,
			PrefixTokens: 2048,
			SuffixMin:    64,
			SuffixMax:    256,
			FanOut:       3,
			Depth:        1,
			SiblingBurst: harness.Duration(200 * time.Millisecond),
			SpawnDelay:   harness.Duration(2 * time.Second),
			ToolCallProb: 0,
			LifetimeMin:  harness.Duration(8 * time.Second),
			LifetimeMax:  harness.Duration(8 * time.Second),
		},
		Client: harness.ClientFile{Timeout: harness.Duration(20 * time.Second), Retries: 2},
	}
	slow := runScaled(t, base, 1)
	fast := runScaled(t, base, 0.01)
	if slow.reused != fast.reused || slow.recomputed != fast.recomputed {
		t.Fatalf("tokens scale=1 reused=%d recomputed=%d; scale=0.01 reused=%d recomputed=%d",
			slow.reused, fast.reused, slow.recomputed, fast.recomputed)
	}
	if len(slow.places) != len(fast.places) {
		t.Fatalf("placements scale=1 %v scale=0.01 %v", slow.places, fast.places)
	}
	for i := range slow.places {
		if slow.places[i] != fast.places[i] {
			t.Fatalf("placement %d scale=1 %s scale=0.01 %s", i, slow.places[i], fast.places[i])
		}
	}
}

type scaledRun struct {
	places             []string
	reused, recomputed uint64
}

func runScaled(t *testing.T, base harness.Scenario, scale float64) scaledRun {
	t.Helper()
	scenario := base
	scenario.TimeScale = scale
	scenario.Output.Dir = t.TempDir()
	sink := &scaleSink{}
	prev := slog.Default()
	slog.SetDefault(slog.New(sink))
	defer slog.SetDefault(prev)
	result, err := harness.Run(context.Background(), scenario)
	if err != nil {
		t.Fatal(err)
	}
	out := scaledRun{places: sink.snapshot()}
	for _, rec := range result.Records {
		if rec.ErrorCode != "" {
			t.Fatalf("scale=%g %s: %s", scale, rec.RequestID, rec.Error)
		}
		out.reused += uint64(rec.ReusedTokens)
		out.recomputed += uint64(rec.RecomputedTokens)
	}
	return out
}

type scaleSink struct {
	mu    sync.Mutex
	items []string
}

func (s *scaleSink) Enabled(context.Context, slog.Level) bool { return true }

func (s *scaleSink) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "placement" {
		return nil
	}
	var request, reason string
	var worker uint32
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "request":
			request = a.Value.String()
		case "worker":
			switch a.Value.Kind() {
			case slog.KindUint64:
				worker = uint32(a.Value.Uint64())
			case slog.KindInt64:
				worker = uint32(a.Value.Int64())
			}
		case "reason":
			reason = a.Value.String()
		}
		return true
	})
	s.mu.Lock()
	s.items = append(s.items, request+" worker="+itoa(worker)+" reason="+reason)
	s.mu.Unlock()
	return nil
}

func (s *scaleSink) WithAttrs([]slog.Attr) slog.Handler { return s }
func (s *scaleSink) WithGroup(string) slog.Handler      { return s }

func (s *scaleSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := append([]string(nil), s.items...)
	sort.Strings(out)
	return out
}

func itoa(v uint32) string {
	if v == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
