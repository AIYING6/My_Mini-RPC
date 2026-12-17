# My_Mini_RPC

A Linux C++20 RPC framework built on an epoll Reactor: multiplexed binary
protocol, connection pooling, idempotent retry with jitter and throttling,
server-side overload protection, and graceful GOAWAY drain. Verified with
ASan/UBSan/TSan, libFuzzer and a 30-minute fault-injected soak.

```
caller thread
  └─ RpcConnectionPool ── least-in-flight ──▶ RpcChannel ──▶ RpcCodec ──▶ TcpConnection ──▶ EventLoop ──▶ epoll
                                                  ▲                                       
                                                  └──────── RESPONSE (request_id) ─────────┘
```

## Why this exists

Most C++ RPC projects stop at "framing works". My_Mini_RPC is about the parts
that fail under load and under churn: what happens to a pending call when the
connection dies mid-backoff, how a retry storm is prevented, how a slow client
is pushed back without growing server memory, and how a server drains without
dropping accepted work. Each of those has a test, a benchmark, or a recorded
soak artifact behind it.

## Quick start

Requires Linux (or WSL2), CMake >= 3.28, Ninja, a C++20 compiler and Python 3
(`python3` on the command line). No third-party runtime dependencies.

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DMMRPC_WARNINGS_AS_ERRORS=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure          # 26 tests
```

Run the examples:

```bash
build/bin/mmrpc_rpc_server 18892 &                 # starts on 127.0.0.1:18892
build/bin/mmrpc_rpc_client 127.0.0.1 18892         # sync, deadline, NOT_FOUND, concurrent calls
kill -INT %1                                        # GOAWAY drain
```

Or with presets: `cmake --preset debug && cmake --build --preset debug && ctest --preset debug`.

## What is in the box

| Layer | Components |
| --- | --- |
| `net` | `EventLoop` / `Channel` / `Poller` (epoll), `eventfd` wakeup, `timerfd` timers, `TcpServer` / `TcpClient` / `TcpConnection`, `Acceptor`, `Connector`, `Buffer` (readv + stack tail), `EventLoopThreadPool` |
| `rpc` | 32-byte fixed-header frame + metadata + payload, `RpcCodec` (incremental decode, partial frames kept), `MetadataCodec` (generated schema constants from `.proto`, no protobuf runtime), `PendingCallTable`, `RpcChannel` (sync / async / `Task<T>`), `RpcServer` (dispatch, admission, cancellation, drain), `RpcConnectionPool`, snapshot-based service discovery, admin/metrics endpoint |
| `base` | `Status` / `Result<T>`, bounded `WorkerPool`, jitter helper |
| `coroutine` | Header-only C++20 `Task<T>` for composing RPC completion |

### Reliability features

- **Idempotent retry**: opt-in per call, transport-failure only, exponential
  backoff with ±20% jitter, bounded by the call deadline.
- **Retry throttling**: gRPC-style token bucket (`RetryThrottler`), per-channel
  or shared per-pool, so a flapping endpoint cannot turn into a retry storm.
- **Connection pool**: least-in-flight selection, bounded wait queue
  (`RESOURCE_EXHAUSTED` on overflow), health eviction, background reconnect,
  per-slot latency statistics.
- **Overload protection**: `RpcServer::setMaxConcurrentCalls` rejects excess
  requests with `RESOURCE_EXHAUSTED` before dispatch, and the bounded
  `WorkerPool` queue rejects when full; per-connection high-water-mark pauses
  reads from slow clients.
- **Graceful drain**: `SIGTERM` → stop accepting → `GOAWAY` → in-flight finish
  → stop. `/readyz` returns 503 while draining.
- **Cancellation and deadlines**: server-side cooperative cancellation at
  handler checkpoints; client-side cancel and deadline always reach the pending
  table.

### Observability

- `RpcServer::stats()` / `metricsText()`: per-method call/error counts,
  handler latency histogram, active calls, GOAWAY state.
- `RpcConnectionPool::stats()`: per-slot calls, failures, in-flight, latency
  p50/p99/mean.
- Optional admin port (`setAdminPort`): `GET /metrics` (Prometheus text),
  `GET /readyz`, `GET /status` (JSON). Loopback-only by default.

## Evidence

| Claim | Evidence |
| --- | --- |
| Loop-thread scalability | 0 → 4 IO loops: **2.83x–3.20x** throughput, p50 2.11 → 0.56 ms (`scripts/run_mmrpc_loop_bench.sh`, 5–7 runs per arm) |
| Idempotent retry under churn | 20,000 calls with a connection killed every 200: **20,000 / 0 failed** in 5/5 runs at 6.7k req/s; non-idempotent arm fails 110 and does not retry (`scripts/run_mmrpc_pool_bench.sh`) |
| 30-minute fault-injected soak | **16,074,260 calls, 0 failed**, 80,926 injected kills (~45/s), 250,591 retry attempts, `retry_throttled = 0`, RSS +124 KiB, FDs +2 (`docs/evidence/mmrpc-soak-20261217/`) |
| Sanitizer matrix | Debug / ASan+UBSan / TSan all 26/26; libFuzzer codec 5.28M execs, 0 reports (`docs/evidence/mmrpc-verification-2026-12-17.md`) |
| Production coverage | lines **73.4%**, functions **85.2%**, branches **56.4%** (Clang source-based gate) |

All numbers are single-host loopback on a shared WSL2 box; the dispersion is
reported next to each figure in [`docs/BENCHMARK_RESULTS.md`](docs/BENCHMARK_RESULTS.md).
Quote ratios, not absolute values.

## Seven defects the harnesses found

The verification snapshot records seven concurrency and robustness defects
that were found by TSan, the retry benchmark, or the soak — and fixed with
regression tests. Two examples:

- **Duplicate retry timer during backoff** — a connection close during retry
  backoff armed a second timer, so the same `request_id` was sent twice and
  the server rejected it. Found by the first 30-minute soak (6 failures in
  16.3M calls); fixed with `RetryContext::retry_scheduled` and a regression
  case.
- **Sync call wait raced a flapping connection** — `call()`'s `wait_until`
  predicate could observe a connected socket that closed before the recheck
  and return `UNAVAILABLE` without retrying. Fixed by looping until the
  connection is stable, draining/stopped, or the deadline expires.

Full list with root cause and fix: [`docs/evidence/mmrpc-verification-2026-12-17.md`](docs/evidence/mmrpc-verification-2026-12-17.md).

## Repository layout

```
include/mmrpc/{base,net,rpc,coroutine}   public headers
src/{base,net,rpc}                        implementation
proto/rpc_metadata.proto                  metadata field-number source of truth
tools/generate_rpc_metadata_schema.py     .proto -> C++ constants (build time)
examples/                                 echo, framed echo, sync/async/pool/reconnect clients & servers
tests/                                    19 unit + 7 integration tests
fuzz/                                     libFuzzer target for the frame codec
benchmarks/                               loop scalability, pool/retry, 30-min soak
scripts/                                  build/bench/soak/coverage runners
docs/                                     architecture, design, protocol, evidence
.github/workflows/ci.yml                  GCC/Clang, ASan+UBSan, TSan, fuzz, clang-tidy, coverage, weekly soak
```

## Documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — layering, request lifecycle, retry flow, server protection
- [`docs/PROTOCOL.md`](docs/PROTOCOL.md) — wire format, frame types, metadata fields, error codes
- [`docs/DESIGN.md`](docs/DESIGN.md) — why each mechanism exists and what was rejected
- [`docs/CODE_TOUR.md`](docs/CODE_TOUR.md) — 10-minute reading path
- [`docs/ENGINEERING_WALKTHROUGH.md`](docs/ENGINEERING_WALKTHROUGH.md) — problem → diagnosis → mechanism → trade-off
- [`docs/BENCHMARK_RESULTS.md`](docs/BENCHMARK_RESULTS.md) — measured numbers with dispersion
- [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md) — scope and claim boundaries
- [`docs/REPRODUCIBILITY.md`](docs/REPRODUCIBILITY.md) — exact commands for every number
- [`docs/REFERENCES.md`](docs/REFERENCES.md) — what was borrowed from muduo / gRPC / brpc and what was not
- [`docs/evidence/`](docs/evidence/README.md) — recorded verification and soak artifacts

## CI

Every push: GCC and Clang `-Werror` build + full `ctest`, ASan+UBSan, TSan
(concurrency subset), libFuzzer smoke, clang-tidy over `src/`, a 15 s soak
smoke, and a production-library coverage gate. Weekly: a 30-minute Release soak with
artifact upload. `workflow_dispatch` runs a custom-length soak (up to 4 h).

## Boundaries

Linux only. Request/response RPC, no streaming. No TLS (terminate at an
ingress). Snapshot-based service discovery, no control plane. The soak is a
single-host 30-minute loopback run, not a multi-hour or multi-node claim. See
[`docs/LIMITATIONS.md`](docs/LIMITATIONS.md).

## Attribution

The low-level Reactor/networking layer has explicit muduo lineage; it is
described as an adaptation, not a novel design. See
[`docs/PROJECT_PROVENANCE.md`](docs/PROJECT_PROVENANCE.md) and
[`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md).

## License

MIT — see [`LICENSE`](LICENSE).
