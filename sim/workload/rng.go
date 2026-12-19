package workload

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/rand"
	"time"
)

// keyedRNG isolates each branch so suffix tokens depend only on seed+IDs.
// Sibling prefixes stay identical even if later branches are skipped.
func keyedRNG(seed int64, parts ...string) *rand.Rand {
	h := sha256.New()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(seed))
	h.Write(buf[:])
	for _, part := range parts {
		h.Write([]byte{0})
		h.Write([]byte(part))
	}
	sum := h.Sum(nil)
	return rand.New(rand.NewSource(int64(binary.BigEndian.Uint64(sum[:8]))))
}

func randInt(rng *rand.Rand, min, max int) int {
	if max <= min {
		return min
	}
	return min + rng.Intn(max-min+1)
}

func randDuration(rng *rand.Rand, min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	return min + time.Duration(rng.Int63n(int64(max-min)+1))
}

func poissonWait(rng *rand.Rand, perSec float64) time.Duration {
	if perSec <= 0 {
		return 0
	}
	// Inverse transform of Exp(λ); clamp so a zero draw cannot stall the clock.
	u := rng.Float64()
	if u < 1e-12 {
		u = 1e-12
	}
	return time.Duration(-math.Log(u) / perSec * float64(time.Second))
}

func tokens(rng *rand.Rand, n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = rng.Uint32()
	}
	return out
}

func appendTokens(prefix, suffix []uint32) []uint32 {
	out := make([]uint32, 0, len(prefix)+len(suffix))
	out = append(out, prefix...)
	out = append(out, suffix...)
	return out
}
