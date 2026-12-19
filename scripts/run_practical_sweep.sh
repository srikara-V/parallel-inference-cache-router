#!/usr/bin/env bash
# Practical sweep: fan-out 2/4/8 for all policies and per_seq, fan-out 16 for
# full only (replica check), then arrival low/medium/high. Seeds 1-5, 3 reps.
# Full default sweep (includes fan-out 16 for every policy) can take many hours:
#   go run ./cmd/sweep -config scenarios/realistic.yaml -out results/sweep -only all
set -euo pipefail
cd "$(dirname "$0")/.."
OUT="${1:-results/sweep}"
mkdir -p "$OUT"
COMMON=(-config scenarios/realistic.yaml -out "$OUT" -seeds 1,2,3,4,5 -reps 3)

echo "phase 1: fan-out 2,4,8 all policies all per_seq"
go run ./cmd/sweep "${COMMON[@]}" -only fanout \
  -fanouts 2,4,8 -policies full,prefix-only,least-loaded,round-robin -per-seq 1ms,4ms,8ms

echo "phase 2: fan-out 16 policy full (replica confirmation)"
go run ./cmd/sweep "${COMMON[@]}" -only fanout -append \
  -fanouts 16 -policies full -per-seq 1ms,4ms,8ms

echo "phase 3: arrival low/medium/high all policies"
go run ./cmd/sweep "${COMMON[@]}" -only arrival -append \
  -policies full,prefix-only,least-loaded,round-robin -arrivals low,medium,high

echo "plots"
python3 scripts/plot_sweep.py "$OUT/runs.csv" "$OUT"