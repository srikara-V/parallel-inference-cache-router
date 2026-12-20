package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"cs426.yale.edu/kv/sim/harness"
	"cs426.yale.edu/kv/sim/metrics"
)

var arrivalRates = map[string]float64{
	"low": 0.25, "medium": 1, "high": 4,
}

func main() {
	configPath := flag.String("config", "scenarios/realistic.yaml", "base scenario YAML")
	outDir := flag.String("out", "results/sweep", "directory for CSV output")
	seeds := flag.String("seeds", "1,2,3,4,5", "comma-separated seeds")
	reps := flag.Int("reps", 3, "repetitions per policy, setting, and seed")
	only := flag.String("only", "all", "all, fanout, or arrival")
	fanouts := flag.String("fanouts", "", "comma-separated fan-outs (default 2,4,8,16)")
	perSeq := flag.String("per-seq", "", "comma-separated decode per-seq costs (default 1ms,4ms,8ms)")
	policies := flag.String("policies", "", "comma-separated policies (default all four)")
	arrivals := flag.String("arrivals", "", "comma-separated arrival rates: low,medium,high")
	appendCSV := flag.Bool("append", false, "append to runs.csv instead of replacing it")
	csvName := flag.String("csv", "runs.csv", "CSV filename inside -out")
	timeScale := flag.Float64("time-scale", 0, "override scenario time_scale (0 keeps YAML)")
	trees := flag.Int("trees", 0, "override workload trees (0 keeps YAML)")
	parallel := flag.Int("parallel", 1, "concurrent simulation runs")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))

	scenario, err := harness.Load(*configPath)
	if err != nil {
		fatal(err)
	}
	cfg := harness.DefaultSweep(scenario)
	cfg.Seeds = parseSeeds(*seeds)
	cfg.Reps = *reps
	if *fanouts != "" {
		cfg.FanOuts = parseInts(*fanouts)
	}
	if *perSeq != "" {
		cfg.PerSeq = parseDurations(*perSeq)
	}
	if *policies != "" {
		cfg.Policies = parsePolicies(*policies)
	}
	if *arrivals != "" {
		cfg.Arrivals = parseArrivals(*arrivals)
	}
	switch *only {
	case "fanout":
		cfg.Arrivals = nil
	case "arrival":
		cfg.FanOuts = nil
		// Keep a single per-seq so arrival runs use the requested decode cost.
		if len(cfg.PerSeq) > 1 {
			cfg.PerSeq = cfg.PerSeq[:1]
		}
	case "all":
	default:
		fatal(fmt.Errorf("unknown -only %q", *only))
	}
	cfg.TimeScale = *timeScale
	cfg.Trees = *trees
	cfg.Parallel = *parallel
	cfg.Progress = func(name string) { fmt.Fprintf(os.Stderr, "run %s\n", name) }

	rows, err := harness.RunSweep(context.Background(), cfg)
	csvPath := filepath.Join(*outDir, *csvName)
	if *appendCSV {
		existing, readErr := metrics.ReadSweepCSV(csvPath)
		if readErr != nil {
			fatal(readErr)
		}
		rows = append(existing, rows...)
	}
	if writeErr := metrics.WriteSweepCSV(csvPath, rows); writeErr != nil {
		fatal(writeErr)
	}
	groups := metrics.AggregateSweep(rows)
	fmt.Print(metrics.FormatSweep(groups))
	fmt.Printf("wrote %s (%d rows)\n", csvPath, len(rows))
	if err != nil {
		fatal(err)
	}
	printReplicaCheck(rows)
}

func parseInts(raw string) []int {
	var out []int
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			fatal(err)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		fatal(fmt.Errorf("empty integer list"))
	}
	return out
}

func parseDurations(raw string) []time.Duration {
	var out []time.Duration
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		d, err := time.ParseDuration(part)
		if err != nil {
			fatal(err)
		}
		out = append(out, d)
	}
	if len(out) == 0 {
		fatal(fmt.Errorf("empty duration list"))
	}
	return out
}

func parsePolicies(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		out = append(out, part)
	}
	if len(out) == 0 {
		fatal(fmt.Errorf("empty policy list"))
	}
	return out
}

func parseArrivals(raw string) []harness.ArrivalRate {
	var out []harness.ArrivalRate
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		rate, ok := arrivalRates[part]
		if !ok {
			fatal(fmt.Errorf("unknown arrival %q", part))
		}
		out = append(out, harness.ArrivalRate{Name: part, Rate: rate})
	}
	if len(out) == 0 {
		fatal(fmt.Errorf("empty arrival list"))
	}
	return out
}

func parseSeeds(raw string) []int64 {
	var seeds []int64
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.ParseInt(part, 10, 64)
		if err != nil {
			fatal(err)
		}
		seeds = append(seeds, n)
	}
	if len(seeds) == 0 {
		fatal(fmt.Errorf("no seeds"))
	}
	return seeds
}

func printReplicaCheck(rows []metrics.SweepRow) {
	var high, seen int
	minRep, maxRep := int(^uint(0)>>1), 0
	for _, row := range rows {
		if row.Policy != "full" || !strings.HasPrefix(row.Setting, "fanout=16,") {
			continue
		}
		seen++
		if row.Replicas > 0 {
			high++
		}
		if row.Replicas < minRep {
			minRep = row.Replicas
		}
		if row.Replicas > maxRep {
			maxRep = row.Replicas
		}
	}
	if seen == 0 {
		return
	}
	fmt.Printf("full fanout=16 replicas>0 in %d/%d runs min=%d max=%d\n", high, seen, minRep, maxRep)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}