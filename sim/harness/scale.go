package harness

import "time"

// scale is the single scenario factor applied to every simulated duration.
func (s Scenario) scale() float64 {
	if s.TimeScale <= 0 {
		return 1
	}
	return s.TimeScale
}

func scaleDuration(d time.Duration, factor float64) time.Duration {
	if d <= 0 || factor == 1 {
		return d
	}
	scaled := time.Duration(float64(d) * factor)
	if scaled < 1 {
		return 1
	}
	return scaled
}
