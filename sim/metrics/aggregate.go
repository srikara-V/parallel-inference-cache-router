package metrics

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

// SweepRow is one completed run in a policy/setting/seed sweep.
type SweepRow struct {
	Policy           string
	Setting          string
	Seed             int64
	Rep              int
	PrefillTokens            uint64
	DuplicatePrefill         uint64
	ReplicaPrefill           uint64
	WastedDuplicatePrefill   uint64
	AbortedPrefill           uint64
	Requests                 int
	Trees                    int
	TokenHitRate     float64
	P50Ns            int64
	P95Ns            int64
	P99Ns            int64
	MeanMakespanNs   int64
	Replicas         int
	Joins            int
}

// SweepStat is mean and min-max of one metric across runs.
type SweepStat struct {
	Mean, Min, Max float64
}

// SweepGroup aggregates every repetition of one policy and setting.
type SweepGroup struct {
	Policy  string
	Setting string
	N       int
	Stats   map[string]SweepStat
}

func MeanMakespanNs(trees []TreeReport) int64 {
	if len(trees) == 0 {
		return 0
	}
	var sum int64
	for _, tree := range trees {
		sum += tree.MakespanNs
	}
	return sum / int64(len(trees))
}

func RowFromReport(policy, setting string, seed int64, rep int, report Report) SweepRow {
	return SweepRow{
		Policy: policy, Setting: setting, Seed: seed, Rep: rep,
		PrefillTokens: report.PrefillTokens, DuplicatePrefill: report.DuplicatePrefill,
		ReplicaPrefill: report.ReplicaPrefill, WastedDuplicatePrefill: report.WastedDuplicatePrefill,
		AbortedPrefill: report.AbortedPrefill, Requests: report.Requests, Trees: len(report.Trees),
		TokenHitRate: report.TokenHitRate,
		P50Ns: report.P50Ns, P95Ns: report.P95Ns, P99Ns: report.P99Ns,
		MeanMakespanNs: MeanMakespanNs(report.Trees), Replicas: report.Replicas, Joins: report.Joins,
	}
}

func ReadSweepCSV(path string) ([]SweepRow, error) {
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()
	records, err := csv.NewReader(file).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(records) < 2 {
		return nil, nil
	}
	header := records[0]
	col := map[string]int{}
	for i, name := range header {
		col[name] = i
	}
	var rows []SweepRow
	for _, rec := range records[1:] {
		if len(rec) < 14 {
			continue
		}
		seed, err := strconv.ParseInt(rec[col["seed"]], 10, 64)
		if err != nil {
			return nil, err
		}
		rep, err := strconv.Atoi(rec[col["rep"]])
		if err != nil {
			return nil, err
		}
		prefill, err := strconv.ParseUint(rec[col["prefill_tokens"]], 10, 64)
		if err != nil {
			return nil, err
		}
		dup, err := strconv.ParseUint(rec[col["duplicate_prefill"]], 10, 64)
		if err != nil {
			return nil, err
		}
		var replicaPrefill, wasted uint64
		if i, ok := col["replica_prefill"]; ok && i < len(rec) {
			replicaPrefill, _ = strconv.ParseUint(rec[i], 10, 64)
		}
		if i, ok := col["wasted_duplicate_prefill"]; ok && i < len(rec) {
			wasted, _ = strconv.ParseUint(rec[i], 10, 64)
		}
		aborted, err := strconv.ParseUint(rec[col["aborted_prefill"]], 10, 64)
		if err != nil {
			return nil, err
		}
		hit, err := strconv.ParseFloat(rec[col["token_hit_rate"]], 64)
		if err != nil {
			return nil, err
		}
		p50, err := strconv.ParseInt(rec[col["p50_ns"]], 10, 64)
		if err != nil {
			return nil, err
		}
		p95, err := strconv.ParseInt(rec[col["p95_ns"]], 10, 64)
		if err != nil {
			return nil, err
		}
		p99, err := strconv.ParseInt(rec[col["p99_ns"]], 10, 64)
		if err != nil {
			return nil, err
		}
		makespan, err := strconv.ParseInt(rec[col["mean_makespan_ns"]], 10, 64)
		if err != nil {
			return nil, err
		}
		replicas, err := strconv.Atoi(rec[col["replicas"]])
		if err != nil {
			return nil, err
		}
		joins, err := strconv.Atoi(rec[col["joins"]])
		if err != nil {
			return nil, err
		}
		requests, trees := 0, 0
		if i, ok := col["requests"]; ok && i < len(rec) {
			requests, _ = strconv.Atoi(rec[i])
		}
		if i, ok := col["trees"]; ok && i < len(rec) {
			trees, _ = strconv.Atoi(rec[i])
		}
		rows = append(rows, SweepRow{
			Policy: rec[col["policy"]], Setting: rec[col["setting"]], Seed: seed, Rep: rep,
			PrefillTokens: prefill, DuplicatePrefill: dup,
			ReplicaPrefill: replicaPrefill, WastedDuplicatePrefill: wasted,
			AbortedPrefill: aborted, Requests: requests, Trees: trees,
			TokenHitRate: hit, P50Ns: p50, P95Ns: p95, P99Ns: p99,
			MeanMakespanNs: makespan, Replicas: replicas, Joins: joins,
		})
	}
	return rows, nil
}

func WriteSweepCSV(path string, rows []SweepRow) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	w := csv.NewWriter(file)
	defer w.Flush()
	header := []string{
		"policy", "setting", "seed", "rep", "prefill_tokens", "duplicate_prefill",
		"replica_prefill", "wasted_duplicate_prefill", "aborted_prefill", "token_hit_rate",
		"p50_ns", "p95_ns", "p99_ns", "mean_makespan_ns", "replicas", "joins",
		"requests", "trees",
	}
	if err := w.Write(header); err != nil {
		return err
	}
	for _, row := range rows {
		record := []string{
			row.Policy, row.Setting, strconv.FormatInt(row.Seed, 10), strconv.Itoa(row.Rep),
			strconv.FormatUint(row.PrefillTokens, 10), strconv.FormatUint(row.DuplicatePrefill, 10),
			strconv.FormatUint(row.ReplicaPrefill, 10), strconv.FormatUint(row.WastedDuplicatePrefill, 10),
			strconv.FormatUint(row.AbortedPrefill, 10), strconv.FormatFloat(row.TokenHitRate, 'f', 6, 64),
			strconv.FormatInt(row.P50Ns, 10), strconv.FormatInt(row.P95Ns, 10), strconv.FormatInt(row.P99Ns, 10),
			strconv.FormatInt(row.MeanMakespanNs, 10), strconv.Itoa(row.Replicas), strconv.Itoa(row.Joins),
			strconv.Itoa(row.Requests), strconv.Itoa(row.Trees),
		}
		if err := w.Write(record); err != nil {
			return err
		}
	}
	return w.Error()
}

func AggregateSweep(rows []SweepRow) []SweepGroup {
	type key struct{ policy, setting string }
	order := []key{}
	groups := map[key][]SweepRow{}
	for _, row := range rows {
		k := key{row.Policy, row.Setting}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], row)
	}
	out := make([]SweepGroup, 0, len(order))
	for _, k := range order {
		out = append(out, summarize(k.policy, k.setting, groups[k]))
	}
	return out
}

func FormatSweep(groups []SweepGroup) string {
	var b []byte
	for _, g := range groups {
		b = append(b, fmt.Sprintf("policy=%s setting=%s n=%d\n", g.Policy, g.Setting, g.N)...)
		for _, name := range sweepMetrics {
			s := g.Stats[name]
			b = append(b, fmt.Sprintf("  %s mean=%.3f min=%.3f max=%.3f\n", name, s.Mean, s.Min, s.Max)...)
		}
	}
	return string(b)
}

var sweepMetrics = []string{
	"prefill_tokens", "duplicate_prefill", "replica_prefill", "wasted_duplicate_prefill",
	"dup_per_request", "dup_per_tree", "replicas_per_request", "replicas_per_tree",
	"aborted_prefill", "token_hit_rate", "p50_ns", "p95_ns", "p99_ns",
	"mean_makespan_ns", "replicas", "joins",
}

func summarize(policy, setting string, rows []SweepRow) SweepGroup {
	g := SweepGroup{Policy: policy, Setting: setting, N: len(rows), Stats: map[string]SweepStat{}}
	for _, name := range sweepMetrics {
		g.Stats[name] = statOf(rows, name)
	}
	return g
}

func statOf(rows []SweepRow, name string) SweepStat {
	if len(rows) == 0 {
		return SweepStat{}
	}
	first := metricValue(rows[0], name)
	s := SweepStat{Min: first, Max: first}
	var sum float64
	for _, row := range rows {
		v := metricValue(row, name)
		sum += v
		if v < s.Min {
			s.Min = v
		}
		if v > s.Max {
			s.Max = v
		}
	}
	s.Mean = sum / float64(len(rows))
	return s
}

func metricValue(row SweepRow, name string) float64 {
	switch name {
	case "prefill_tokens":
		return float64(row.PrefillTokens)
	case "duplicate_prefill":
		return float64(row.DuplicatePrefill)
	case "replica_prefill":
		return float64(row.ReplicaPrefill)
	case "wasted_duplicate_prefill":
		return float64(row.WastedDuplicatePrefill)
	case "dup_per_request":
		return ratio(row.DuplicatePrefill, row.Requests)
	case "dup_per_tree":
		return ratio(row.DuplicatePrefill, row.Trees)
	case "replicas_per_request":
		return ratioU(row.Replicas, row.Requests)
	case "replicas_per_tree":
		return ratioU(row.Replicas, row.Trees)
	case "aborted_prefill":
		return float64(row.AbortedPrefill)
	case "token_hit_rate":
		return row.TokenHitRate
	case "p50_ns":
		return float64(row.P50Ns)
	case "p95_ns":
		return float64(row.P95Ns)
	case "p99_ns":
		return float64(row.P99Ns)
	case "mean_makespan_ns":
		return float64(row.MeanMakespanNs)
	case "replicas":
		return float64(row.Replicas)
	case "joins":
		return float64(row.Joins)
	default:
		return 0
	}
}

func ratio(num uint64, denom int) float64 {
	if denom == 0 {
		return 0
	}
	return float64(num) / float64(denom)
}

func ratioU(num int, denom int) float64 {
	if denom == 0 {
		return 0
	}
	return float64(num) / float64(denom)
}
