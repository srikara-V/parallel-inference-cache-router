package harness

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// CompareResult is one policy run inside a comparison scenario.
type CompareResult struct {
	Policy string
	Result Result
}

func runCompare(ctx context.Context, scenario Scenario) (Result, error) {
	out := Result{Scenario: scenario}
	var b strings.Builder
	fmt.Fprintf(&b, "compare seed=%d policies=%d\n", scenario.Seed, len(scenario.Policies))
	for _, policy := range scenario.Policies {
		one := scenario
		one.Policies = nil
		one.Router.Policy = policy
		one.Name = scenario.Name + "/" + policy
		one.Output.Dir = filepath.Join(scenario.Output.Dir, policy)
		result, err := Run(ctx, one)
		out.Comparisons = append(out.Comparisons, CompareResult{Policy: policy, Result: result})
		if err != nil {
			return out, fmt.Errorf("%s: %w", policy, err)
		}
		fmt.Fprintf(&b, "policy=%s completed=%d/%d prefill=%d duplicate=%d reused=%d hit_rate=%.3f p50_ns=%d\n",
			policy, result.Report.Completed, result.Report.Requests, result.Report.PrefillTokens,
			result.Report.DuplicatePrefill, result.Report.ReusedTokens, result.Report.HitRate, result.Report.P50Ns)
	}
	out.Summary = b.String()
	return out, nil
}
