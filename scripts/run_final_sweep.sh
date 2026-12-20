#!/usr/bin/env bash
# Final report sweep. Same settings as the normalized preliminary run unless noted.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=results/sweep
CSV=final_runs.csv
BIN=/tmp/kv-sweep
mkdir -p "$OUT" "$OUT/final_plots"

go build -o "$BIN" ./cmd/sweep

if [[ ! -f "$OUT/$CSV" ]]; then
  if [[ -f "$OUT/preliminary_runs_v2.csv" ]]; then
    cp "$OUT/preliminary_runs_v2.csv" "$OUT/$CSV"
    echo "seeded $OUT/$CSV from preliminary_runs_v2.csv"
  fi
fi

COMMON=(
  -config scenarios/realistic.yaml -out "$OUT" -csv "$CSV"
  -seeds 1,2,3 -reps 1 -time-scale 0.1 -trees 10 -append
)

fan16_parallel() {
  local pagesize free inactive
  pagesize=$(sysctl -n hw.pagesize)
  free=$(vm_stat | awk '/Pages free/ {gsub(/\./,"",$3); print $3}')
  inactive=$(vm_stat | awk '/Pages inactive/ {gsub(/\./,"",$3); print $3}')
  local avail_mb=$(( (free + inactive) * pagesize / 1024 / 1024 ))
  echo "memory avail~${avail_mb}MB" >&2
  if (( avail_mb < 6000 )); then
    echo 1
  else
    echo 2
  fi
}

run() {
  echo "=== $* ==="
  date
  "$BIN" "${COMMON[@]}" "$@"
  date
}

START_TS=$(date +%s)
echo "START $(date)"

# 1. Ablation policies at max fan-out 2, 8, 16.
run -only fanout -fanouts 2,8 -per-seq 4ms -policies full-no-replication,full-no-packing -parallel 2
P16=$(fan16_parallel)
echo "fan-out 16 parallel=$P16"
run -only fanout -fanouts 16 -per-seq 4ms -policies full-no-replication,full-no-packing -parallel "$P16"

# 2. Fan-out 4, four existing policies.
run -only fanout -fanouts 4 -per-seq 4ms -policies full,prefix-only,least-loaded,round-robin -parallel 2

# 3. Decode-cost robustness at fan-out 8 and 16, per_seq 1ms and 8ms.
run -only fanout -fanouts 8 -per-seq 1ms,8ms -policies full,prefix-only,least-loaded,round-robin -parallel 2
P16=$(fan16_parallel)
echo "fan-out 16 parallel=$P16"
run -only fanout -fanouts 16 -per-seq 1ms -policies full,prefix-only,least-loaded,round-robin -parallel "$P16"
P16=$(fan16_parallel)
echo "fan-out 16 parallel=$P16"
run -only fanout -fanouts 16 -per-seq 8ms -policies full,prefix-only,least-loaded,round-robin -parallel "$P16"

# 4. Arrival rate only if the earlier phases left enough time.
ELAPSED=$(( $(date +%s) - START_TS ))
if (( ELAPSED < 6300 )); then
  run -only arrival -arrivals low,medium,high -per-seq 4ms -policies full,prefix-only,least-loaded,round-robin -parallel 2
else
  echo "skipping arrival-rate sweep; elapsed ${ELAPSED}s"
fi

python3 scripts/summarize_final.py "$OUT/$CSV"
python3 scripts/plot_sweep.py "$OUT/$CSV" "$OUT/final_plots" 4ms
echo "END $(date)"
