package harness

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration accepts YAML strings such as "2ms" so scenario files stay readable.
type Duration time.Duration

func (d Duration) Duration() time.Duration { return time.Duration(d) }

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var raw string
	if err := value.Decode(&raw); err == nil {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return err
		}
		*d = Duration(parsed)
		return nil
	}
	var ns int64
	if err := value.Decode(&ns); err != nil {
		return fmt.Errorf("duration: %w", err)
	}
	*d = Duration(ns)
	return nil
}
