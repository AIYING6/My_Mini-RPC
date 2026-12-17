# Benchmark plan

No performance number should be quoted until it has a matched baseline, a
reproducible configuration and a dispersion attached to it.

## What is measured

| Benchmark | Question it answers | Script |
| --- | --- | --- |
| Loop scalability | Does `EventLoopThreadPool` actually spread connections across IO loops? | `scripts/run_mmrpc_loop_bench.sh` |
| Pool / retry | What does idempotent retry cost under repeated connection kills, and does it ever lose a call? | `scripts/run_mmrpc_pool_bench.sh` |
| Soak | Does the pool/retry path survive 30 minutes of fault injection without leaking or failing? | `scripts/run_mmrpc_soak.sh` |

## Loop scalability

Variable: `RpcServer::setThreadCount` (0 / 1 / 2 / 4 IO EventLoop threads).
Everything else is fixed: one worker thread, 4 client loop threads × 8
connections, 4 in-flight per connection, 64-byte payloads.

Matrix if extending:

- IO threads: 0, 1, 2, 4, 8 (`LOOP_BENCH_IO_THREADS`)
- connections per client loop: 1, 8, 32
- payload bytes: 64, 1024, 65536
- in-flight per connection: 1, 4, 16

Record: throughput, p50/p99, per-arm spread (median over ≥5 runs). The claim
to quote is the **cross-arm ratio**, not the absolute req/s, because the
recorded host is shared and absolute numbers move 20-40% between sweeps.

## Pool and retry

Arms: steady-state pool; injected kills without retry; injected kills with
idempotent retry. Kills are produced by making the server return a payload
over its limit every N calls, which forces `forceClose` on that connection.

Matrix if extending:

- `POOL_BENCH_KICK_EVERY`: 50, 200, 1000
- `POOL_BENCH_CLIENT_THREADS`: 1, 4, 16
- retry backoff: fixed vs jittered; `max_attempts` 1 / 3 / 10
- token bucket: off / `token_ratio` 0.02 / 0.05 / 0.2

Record: throughput, client p50/p90/p99, pool p50/p99, connections used,
`retry_throttled`, `evicted_slots`. The claim to quote is the **idempotent-arm
success count (must be 100%)** and the latency cost during churn.

## Soak

Fixed: 4 caller threads, idempotent synchronous calls, one kill every 200
calls, 30 s warmup, 30 s sampling.

Matrix if extending:

- duration: 30 min (default), 60 min (`SOAK_SECONDS=3600`), 4 h (CI max)
- `SOAK_KICK_EVERY`: 50, 200, 1000
- `SOAK_CLIENT_THREADS`: 2, 4, 8
- `SOAK_MAX_RSS_GROWTH_MB` / `SOAK_MAX_FD_GROWTH`: tighten once a baseline exists

Record: `ok`, `failed`, `kicks`, `retry_attempts`, `retry_throttled`,
`evicted_slots`, `rss_growth_kb`, `fd_growth`, `pass`. A run **passes** only
if `failed == 0 && kicks > 0 && active_calls == 0 && rss/fd growth within
limits`. The pre-fix failure run is kept as evidence of what the harness
catches.

## Reliability campaign tiers

| Tier | Duration | Where | Purpose |
| --- | --- | --- | --- |
| smoke | 15 s | every push (`reliability-smoke`) | harness wiring, binary starts |
| trend | 30 min | weekly (`weekly-soak`) | RSS/FD growth, retry-rate drift |
| evidence | 30–60 min | manual, recorded under `docs/evidence/` | resume-grade claim with raw samples |
| campaign | 4 h+ | manual `workflow_dispatch` or local | multi-hour stability; not yet recorded |

A short smoke is not a 6h/24h claim. Each tier is labelled as what it is.

## Interpretation rules

- A single run is one sample. Use `scripts/bench_stats.py` to attach a
  spread before citing a number.
- Throughput and latency are loopback on a shared host; the ratio between
  arms survives, absolute values do not.
- Soak pass/fail is binary and tied to explicit thresholds; report the
  thresholds with the result.
- Do not compare against another framework's numbers unless the workload,
  payload, connection model and host are matched.
