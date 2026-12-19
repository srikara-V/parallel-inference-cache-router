package harness_test

import (
	"context"
	"path/filepath"
	"testing"

	"cs426.yale.edu/kv/sim/harness"
)

func TestCompareScenario(t *testing.T) {
	scenario, err := harness.Load(filepath.Join("..", "..", "scenarios", "compare.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := harness.Run(context.Background(), scenario)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Comparisons) != 4 {
		t.Fatalf("comparisons=%d", len(result.Comparisons))
	}
	for _, item := range result.Comparisons {
		if item.Result.Report.Completed != item.Result.Report.Requests || item.Result.Report.Requests == 0 {
			t.Fatalf("%s completed=%d/%d", item.Policy, item.Result.Report.Completed, item.Result.Report.Requests)
		}
	}
}
