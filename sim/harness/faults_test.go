package harness_test

import (
	"context"
	"path/filepath"
	"testing"

	"cs426.yale.edu/kv/sim/harness"
)

func TestFaultScenariosRecover(t *testing.T) {
	names := []string{"kill_worker", "restart_worker", "drop_events", "long_disconnect", "stall_prefill", "restart_router"}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			scenario, err := harness.Load(filepath.Join("..", "..", "scenarios", name+".yaml"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := harness.Run(context.Background(), scenario); err != nil {
				t.Fatal(err)
			}
		})
	}
}
