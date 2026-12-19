package metrics

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"cs426.yale.edu/kv/sim/client"
)

// Write saves JSON and CSV artifacts and returns the readable summary text.
func Write(dir string, report Report, records []client.Record) (string, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", err
	}
	if err := writeJSON(filepath.Join(dir, "summary.json"), report); err != nil {
		return "", err
	}
	if err := writeRequests(filepath.Join(dir, "requests.csv"), records); err != nil {
		return "", err
	}
	if err := writeTrees(filepath.Join(dir, "trees.csv"), report.Trees); err != nil {
		return "", err
	}
	summary := Summary(report)
	if err := os.WriteFile(filepath.Join(dir, "summary.txt"), []byte(summary), 0644); err != nil {
		return "", err
	}
	return summary, nil
}

func Summary(report Report) string {
	return fmt.Sprintf(
		"scenario=%s seed=%d completed=%d/%d failed=%d\n"+
			"prefill_tokens=%d duplicate_prefill=%d aborted_prefill=%d unique_tokens=%d reused_tokens=%d\n"+
			"hit_rate=%.3f token_hit_rate=%.3f p50_ns=%d p95_ns=%d p99_ns=%d\n"+
			"joins=%d replicas=%d events=%d batches=%d recoveries=%v recovery_ns=%d recovery_rpcs=%d\n"+
			"trees=%d\n",
		report.Scenario, report.Seed, report.Completed, report.Requests, report.Failed,
		report.PrefillTokens, report.DuplicatePrefill, report.AbortedPrefill, report.UniqueTokens, report.ReusedTokens,
		report.HitRate, report.TokenHitRate, report.P50Ns, report.P95Ns, report.P99Ns,
		report.Joins, report.Replicas, report.Events, report.Batches, report.Recoveries, report.RecoveryNs, report.RecoveryRPCs,
		len(report.Trees),
	)
}

func writeJSON(path string, report Report) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0644)
}

func writeRequests(path string, records []client.Record) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	w := csv.NewWriter(file)
	defer w.Flush()
	if err := w.Write([]string{"request_id", "tree_id", "branch_id", "worker", "reused", "recomputed", "reason", "elapsed_ns", "error"}); err != nil {
		return err
	}
	for _, rec := range records {
		row := []string{
			rec.RequestID, rec.TreeID, rec.BranchID, strconv.FormatUint(uint64(rec.WorkerID), 10),
			strconv.FormatUint(uint64(rec.ReusedTokens), 10), strconv.FormatUint(uint64(rec.RecomputedTokens), 10),
			rec.Reason, strconv.FormatInt(rec.ElapsedNs, 10), rec.ErrorCode,
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	return w.Error()
}

func writeTrees(path string, trees []TreeReport) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	w := csv.NewWriter(file)
	defer w.Flush()
	if err := w.Write([]string{"tree_id", "requests", "makespan_ns"}); err != nil {
		return err
	}
	for _, tree := range trees {
		if err := w.Write([]string{tree.TreeID, strconv.Itoa(tree.Requests), strconv.FormatInt(tree.MakespanNs, 10)}); err != nil {
			return err
		}
	}
	return w.Error()
}
