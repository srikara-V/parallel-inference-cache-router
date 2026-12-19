package harness_test

import (
	"context"
	"path/filepath"
	"testing"

	"cs426.yale.edu/kv/sim/harness"
)

func TestBasicScenario(t *testing.T) {
	scenario, err := harness.Load(filepath.Join("..", "..", "scenarios", "basic.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := harness.Run(context.Background(), scenario)
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.CheckBasic(scenario, result.Specs, result.Records); err != nil {
		t.Fatal(err)
	}
}
