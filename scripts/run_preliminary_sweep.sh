#!/usr/bin/env bash
# Quick preliminary sweep: time_scale 0.1, fan-out 2/8/16 (16 uses fewer trees),
# all policies, per_seq=4ms, seeds 1-3, 1 rep, parallel runs.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT="${1:-results/sweep}"
CSV="${2:-preliminary_runs.csv}"
mkdir -p "$OUT"
COMMON=(
  -config scenarios/realistic.yaml -out "$OUT" -csv "$CSV"
  -only fanout -per-seq 4ms -policies full,prefix-only,least-loaded,round-robin
  -seeds 1,2,3 -reps 1 -time-scale 0.1 -parallel 3
)

echo "=== time_scale check (fanout=8 full seed=1, 2 trees) ==="
SCALE_DIR=$(mktemp -d)
trap 'rm -rf "$SCALE_DIR"' EXIT
for scale in 1.0 0.1; do
  go run ./cmd/sweep -config scenarios/realistic.yaml -out "$SCALE_DIR" -csv "scale_${scale}.csv" \
    -only fanout -fanouts 8 -policies full -per-seq 4ms -seeds 1 -reps 1 \
    -trees 2 -time-scale "$scale" -parallel 1 >/dev/null
  echo "time_scale=$scale:"
  tail -n +2 "$SCALE_DIR/scale_${scale}.csv" | awk -F, '{printf "  prefill=%s dup=%s token_hit=%s replicas=%s\n",$5,$6,$8,$13}'
done

echo "=== phase 1: fan-out 2,8 trees=10 ==="
go run ./cmd/sweep "${COMMON[@]}" -fanouts 2,8 -trees 10

echo "=== phase 2: fan-out 16 trees=10 (append) ==="
go run ./cmd/sweep "${COMMON[@]}" -fanouts 16 -trees 10 -append

python3 scripts/plot_sweep.py "$OUT/$CSV" "$OUT/preliminary_plots"