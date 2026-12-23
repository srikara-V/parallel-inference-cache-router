# Parallel Inference Cache Router

A cache-aware router for parallel AI agents. Agents that share a long context
(e.g. a 64K-token codebase) send requests to a cluster of GPU workers. The
router decides whether each request should reuse a cached prefix, wait for a
worker that is already computing it, or recompute it on another worker. Workers
are simulated in Go, so everything runs on a laptop. See report.pdf for the
design and results.

## Group work

### Srikara Vishnubhatla (ssv23)

* Wrote the design proposal for the router and cache management
* Implemented the global radix tree index and worker event synchronization
* Implemented cache repair (replay, Merkle, snapshot) and worker epochs
* Implemented reservations, replication, the packing scheduler, and eviction

### Sid Kancharapu (snk32)

* Implemented the simulated GPU worker and the in-process cluster harness
* Built the branching agent workload generator, client, and metrics
* Implemented fault injection (worker kill/restart, dropped events, long disconnects, stalled prefills, router restart)
* Added baseline and ablation policies and ran the experiments

## AI Acknowledgment

We used AI tools (Cursor/Codex) to help write code for core parts of the project, as allowed by the course policy. We used Grammarly/Claude to provide editing suggestions for the report. We reviewed every line and tested all generated code, and ran every experiment ourselves.

We would specifically like to acknowledge the following Go features and programming idioms that AI introduced or recommended and that we subsequently studied and implemented:

- Iterator-based map and slice operations (`maps.Keys()`, `slices.Sorted()`).
- Non-blocking channel notifications using empty structs and `select` statements.
- Direct conversions between byte slices and fixed-size arrays.
- Direct expansion of strings into byte slices using `append()`.
- Generic gRPC interfaces for bidirectional streaming.
- Higher-order functions and callback-based execution.
- Function-valued configuration fields for clock injection.
- Generic slice utilities with custom predicates and comparators (`slices.DeleteFunc()`, `slices.SortStableFunc()`).
- Binary serialization utilities (`binary.BigEndian.AppendUint32()`, `AppendUint64()`).
- Fixed-size arrays as map keys for cache indexing. 

## Program Structure

- `cmd/` — entry points
  - `router/`, `worker/` — run the router and workers as separate processes
  - `simulate/` — runs one scenario in a single process
  - `sweep/` — runs the experiment sweeps and writes CSV results
- `router/` — router server: request handling, dispatch, membership
- `worker/` — worker server: local KV cache, event streaming, heartbeats, epochs
- `internal/`
  - `cache/` — block hashing and the worker's local radix cache with leaf-first LRU eviction
  - `index/` — global radix tree of which workers hold which prefixes
  - `scheduler/` — cache-aware placement, in-flight reservations, replication, packing
  - `syncer/` — event batching, replay, Merkle repair and snapshots
  - `cluster/` — starts a router and workers together for tests and simulation
- `sim/` — simulation layer: simulated GPU, agent-tree workload generator, client with retries, metrics, fault injection, test harness
- `api/` — gRPC protobuf definitions and generated code
- `tools/` — `splitproto`, which groups generated protobuf code by API concern
- `scenarios/` — YAML scenario configs (e.g. `realistic.yaml`)
- `scripts/` — scripts to run the sweeps and summarize results
- `results/` — experiment CSVs used in the report

## Instructions

Requires Go 1.27 or newer. No GPU is needed.

```
go build ./...
go test -race ./...
```
You should see all tests passing.

### Running a single scenario

Each scenario is one YAML file in `scenarios/`. For example,
```
go run ./cmd/simulate -config scenarios/basic.yaml
```
runs one agent tree and shows requests reusing the shared prefix. Results are
written to `results/<scenario>/` (`summary.txt`, `summary.json`,
`requests.csv`, `trees.csv`).

Other useful scenarios:

* `demo_cold_burst.yaml`: 6 simultaneous requests for a cold prefix; only one prefill runs
* `demo_cold_burst_kill.yaml`: same burst, but the worker computing the prefix is killed mid-prefill
* `demo_packing.yaml`: the A/B/C placement example from our proposal
* `demo_reconnect.yaml` / `demo_reconnect_expired.yaml`: a worker disconnects and the router repairs its view (replay, then Merkle/snapshot)
* `kill_worker.yaml`, `restart_worker.yaml`, `drop_events.yaml`, `long_disconnect.yaml`, `stall_prefill.yaml`, `restart_router.yaml`: one fault each
* `compare.yaml`: the same workload under every routing policy

### Reproducing our results

All experiments use `scenarios/realistic.yaml` with 10 trees, seeds 1–3, and a
0.1× time scale. Main comparison (all policies, max fan-out 2/4/8/16):
```
go run ./cmd/sweep -config scenarios/realistic.yaml -only fanout \
  -fanouts 2,4,8,16 -per-seq 4ms -seeds 1,2,3 -reps 1 -trees 10 -time-scale 0.1 \
  -policies full,prefix-only,least-loaded,round-robin
```
Ablations:
```
go run ./cmd/sweep -config scenarios/realistic.yaml -only fanout -append \
  -fanouts 2,4,8,16 -per-seq 4ms -seeds 1,2,3 -reps 1 -trees 10 -time-scale 0.1 \
  -policies full-no-replication,full-no-packing
```
Fan-out 16 is slow and memory-heavy; run it with `-parallel 1`. Our final
results are in `results/sweep/final_runs.csv` and `final_summary.md`, and the
plots are in `results/sweep/final_plots/`.
To plot a CSV:
```
python3 scripts/plot_sweep.py results/sweep/final_runs.csv results/sweep/final_plots
```

### Running the router and workers as separate processes

```
go run ./cmd/router -listen 127.0.0.1:50051 -policy full
go run ./cmd/worker -id 1 -listen 127.0.0.1:50052 -router 127.0.0.1:50051 -epoch-file /tmp/worker1.epoch
```
