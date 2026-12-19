# Parallel inference cache router

Prefix-aware KV-cache router for branching agent inference. One scenario YAML
controls the cluster, workload, faults, and output. One seed controls every RNG.
`time_scale` multiplies every simulated duration: GPU prefill/decode, router
window/aging/timeouts and Prefill/Decode estimates, worker flush/heartbeat,
arrivals, and fault delays. Client timeouts stay in wall-clock time so retries
can cover real reconnects. At `time_scale: 1`, defaults are 50µs prefill per
token. Decode step time is 12ms + `decode_per_seq` per active sequence. The default
`decode_per_seq` is 8ms, so one sequence takes 20ms per output token. Real
decode is memory-bandwidth bound, so a small extra per-sequence cost is the
cheap-batch case. Prefill is exclusive on a worker; concurrent prefills queue
and that wait is reported as queue time.

## Run

```bash
go run ./cmd/simulate -config scenarios/basic.yaml
go run ./cmd/simulate -config scenarios/realistic.yaml
go run ./cmd/sweep -config scenarios/realistic.yaml
scripts/run_practical_sweep.sh
python3 scripts/plot_sweep.py results/sweep/runs.csv results/sweep
go test -race ./...
```

Each run writes `results/<scenario>/` with `summary.json`, `summary.txt`,
`requests.csv`, and `trees.csv`.

Standalone processes:

```bash
go run ./cmd/router -listen 127.0.0.1:50051 -policy full
go run ./cmd/worker -id 1 -listen 127.0.0.1:50052 -router 127.0.0.1:50051 -epoch-file /tmp/worker1.epoch
```

## Packages

| Package | Role |
|---|---|
| `router/` | Directory, packing scheduler, reservations, replication, recovery |
| `worker/` | Local KV cache, Execute/Replay/snapshot, event stream |
| `internal/cache` | Block IDs, leases, eviction |
| `internal/index` | Compressed prefix tree |
| `internal/scheduler` | Placement policies: `full`, `prefix-only`, `least-loaded`, `round-robin` |
| `internal/syncer` | Event log, Merkle repair, snapshots |
| `internal/cluster` | Worker epoch files |
| `sim/gpu` | Simulated prefill/decode executor |
| `sim/workload` | Seeded agent trees and simultaneous bursts |
| `sim/client` | Timed Infer calls and retries with the same request ID |
| `sim/harness` | In-process cluster, scenario loader, demo checks |
| `sim/faults` | Kill, restart, drop events, disconnect, stall, router restart |
| `sim/metrics` | Prefill, reuse, latency, and recovery reports |
| `cmd/simulate` | Runs one scenario file |
| `cmd/sweep` | Fan-out and arrival-rate sweeps over policies, seeds, and repetitions |
| `cmd/router`, `cmd/worker` | Process binaries |

## Scenarios

| File | What it shows |
|---|---|
| `basic.yaml` | Sibling reuse of a shared prefix |
| `kill_worker.yaml` | Worker death and revive |
| `restart_worker.yaml` | Empty restart with a new epoch |
| `drop_events.yaml` | Replay after dropped cache events |
| `long_disconnect.yaml` | Merkle/snapshot repair after a long disconnect |
| `stall_prefill.yaml` | Stalled prefill expires and retries elsewhere |
| `restart_router.yaml` | Router rebind; clients retry the same IDs |
| `compare.yaml` | Same seed and workload on every placement policy |
| `demo_reconnect.yaml` | Disconnect, mutate, reconnect; replay converges |
| `demo_reconnect_expired.yaml` | Same demo after replay history expires |
| `demo_cold_burst.yaml` | Cold burst with one approved prefill; siblings join that reservation |
| `demo_cold_burst_kill.yaml` | Same burst; kill the holder mid-prefill and resume on the survivor |
| `demo_packing.yaml` | Section 6 A/B/C placement: B keeps GPU 1, A and C move |
| `realistic.yaml` | 64K shared prefixes, 2K-8K children, fan-out 8, depth 2, 20 trees, 4 workers |

`realistic.yaml` uses a large worker event `history`, long router `attempt_timeout` /
`heartbeat_timeout`, and `workers.timeout` for sync RPCs so fan-out 16 does not drop
worker streams or expire in-flight prefills under load.

## Metrics

| Metric | Meaning |
|---|---|
| `completed` / `failed` | Finished requests versus errors |
| `prefill_tokens` | Tokens recomputed across completed requests |
| `unique_tokens` | Distinct prompt tokens in each tree, counted once |
| `duplicate_prefill` | Recomputed tokens beyond the unique tree tokens |
| `aborted_prefill` | Tokens from attempts abandoned after a failure or cancel |
| `reused_tokens` | Tokens served from a worker cache |
| `hit_rate` | Fraction of completed requests with any reuse |
| `token_hit_rate` | Reused tokens divided by reused plus recomputed tokens |
| `p50_ns` / `p95_ns` / `p99_ns` | Client elapsed-time percentiles |
| `joins` | Requests that waited for an in-flight prefix and then reused it |
| `replicas` | Extra copies approved for a shared prefix |
| `events` / `batches` | Cache events and sync batches seen by the router |
| `recoveries` | Repair counts by mode: `replay`, `merkle`, `snapshot` |
| `recovery_ns` / `recovery_rpcs` | Repair time and RPCs |
| tree `makespan_ns` | Time from a tree's first submit to its last finish |

`cmd/sweep` writes `results/sweep/runs.csv` with one row per policy, setting,
seed, and repetition. Settings are `fanout={2,4,8,16},per_seq={1ms,4ms,8ms}`
and `arrival={low,medium,high}`. Flags `-fanouts`, `-policies`, `-per-seq`,
`-arrivals`, and `-append` select subsets. It prints mean and min-max across
all seeds and repetitions. `scripts/run_practical_sweep.sh` runs the recommended
subset (fan-out 16 only for `full`). `scripts/plot_sweep.py` draws duplicate
prefill, p99 latency, and mean tree makespan against fan-out.

## Router and worker changes

`worker/` is unchanged. Scenario `time_scale` is applied by the harness when it
builds worker flush, heartbeat, and timeout values.

`router/server.go`:

- Added `Config.Policy` with default `"full"`.
- Unknown policies are rejected.
- Baseline policies (`prefix-only`, `least-loaded`, `round-robin`) place one
  request at a time and skip the collection window.

`cmd/router/main.go` gained a `-policy` flag so the same switch is available
outside the simulator.
