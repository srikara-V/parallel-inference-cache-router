package harness_test

import (
	"context"
	"path/filepath"
	"testing"

	"cs426.yale.edu/kv/sim/harness"
)

func TestSection11Demos(t *testing.T) {
	names := []string{"demo_reconnect", "demo_reconnect_expired", "demo_cold_burst", "demo_cold_burst_kill", "demo_packing"}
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
