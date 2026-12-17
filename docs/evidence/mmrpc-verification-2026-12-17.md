# My_Mini_RPC verification snapshot (2026-12-17)

Scope: My_Mini_RPC only. Host: WSL2 Ubuntu 24.04, 8 vCPU shared Windows host,
GCC 13.3.0, Debug builds (`-Werror`). These are snapshot results, not a soak or a
production-stability claim.

## Test and sanitizer matrix

| Check | Build tree | Command | Result |
|---|---|---|---|
| Full ctest (Debug, `-Werror`) | `build` | `ctest --output-on-failure` | 26/26 passed (19 unit + 7 integration) |
| ASan + UBSan (Debug, `-Werror`) | `build-asan` (`MMRPC_ENABLE_ASAN=ON`, `MMRPC_ENABLE_UBSAN=ON`) | `ASAN_OPTIONS=detect_leaks=1:abort_on_error=1 UBSAN_OPTIONS=halt_on_error=1 ctest --output-on-failure` | 26/26 passed |
| TSan (Debug, `-Werror`) | `build-tsan` (`MMRPC_ENABLE_TSAN=ON`) | `TSAN_OPTIONS=halt_on_error=1:history_size=7 setarch $(uname -m) -R ctest --output-on-failure` | 26/26 passed (full suite, stricter than the CI subset) |
| Soak smoke (Debug) | `build` | `SOAK_SECONDS=60 SOAK_WARMUP_SECONDS=10 scripts/run_mmrpc_soak.sh` | 430,128 calls, 0 failed, 2,164 kicks, RSS +72 KiB, FD +0 |
| Loop bench smoke (Debug) | `build` | `LOOP_BENCH_RUNS=2 scripts/run_mmrpc_loop_bench.sh` | 0/1/2/4 loops: 16,028 / 16,549 / 28,418 / 45,344 req/s (2.83x at 4) |
| Pool bench smoke (Debug) | `build` | `POOL_BENCH_RUNS=2 scripts/run_mmrpc_pool_bench.sh` | 20,000 calls per arm, 101 kicks, harness OK |
| Repeated sanitizer stress | `build`, `build-asan`, `build-tsan` | 5–10 repeated runs of retry/observability/protection/graceful/pool under Debug / ASan+UBSan / TSan | 50/50 Debug, 15/15 ASan, 25/25 + 30/30 TSan |
| Sanitizer soak smoke | `build-asan`, `build-tsan` | 15 s `mmrpc_soak --client-threads 2 --kick-every 100 --max-rss-growth-mb 4096` | ASan 31,809 calls / TSan 17,634 calls, 0 reports |
| libFuzzer codec (2026-12-16 run) | Clang `-fsanitize=fuzzer,address,undefined` | `mmrpc_rpc_codec_fuzz <corpus> -max_total_time=60 -rss_limit_mb=1024` | 5,280,073 executions, ~86.5k exec/s, peak RSS 490 MB, 0 crashes / 0 sanitizer reports |

Notes:

- The standalone My_Mini_RPC tree registers 26 ctest entries: 19 unit-test
  binaries and 7 integration paths (6 script-driven TCP demos plus the
  in-process `mmrpc_rpc_integration_test`). All three sanitizer/sanitizer-free
  Debug trees pass the full 26 on the recorded host.
- Robustness features under test: ±20% retry/reconnect jitter
  (`base::applyJitter`), gRPC-style retry token-bucket throttling
  (`RetryThrottler`, pooled via `RpcConnectionPool::setRetryThrottling`) with
  retry counters, server-side per-method metrics + Prometheus text
  (`RpcServer::stats()` / `metricsText()`), a minimal read-only admin HTTP
  endpoint (`/metrics`, `/readyz`, `/status`), server-wide max-concurrent-call
  overload rejection, and per-connection high-water-mark read pausing with
  automatic resume. The 30-minute fault-injected `mmrpc_soak` run exposed two
  further defects in the retry/connect wait paths (items 6 and 7 below); both
  are fixed and the post-fix 30-minute soak is recorded in
  [`mmrpc-soak-20261217/EVIDENCE_REPORT.md`](mmrpc-soak-20261217/EVIDENCE_REPORT.md).
  The seven defects below are the complete list.
- `setarch -R` is needed on this WSL2 host to avoid TSan's ASLR mapping error;
  it does not change test behavior.
- Benchmarks: `mmrpc_loop_bench` + `scripts/run_mmrpc_loop_bench.sh`
  and `mmrpc_pool_bench` + `scripts/run_mmrpc_pool_bench.sh` (Release,
  `MMRPC_BUILD_BENCHMARKS=ON`); both were run with ±20% jitter enabled and
  5-run medians are in [`../BENCHMARK_RESULTS.md`](../BENCHMARK_RESULTS.md).
- Long-running soak: `mmrpc_soak` + `scripts/run_mmrpc_soak.sh` (30 minutes
  by default, `SOAK_SECONDS=3600` for 60 minutes). The pre-fix run
  (16,336,472 calls, 6 failures) exposed defects 6 and 7; the post-fix run
  (16,074,260 calls, 80,926 injected connection kills, 0 failures, RSS +124 KiB
  / FDs +2 over the 30 s baseline) is recorded in
  [`mmrpc-soak-20261217/EVIDENCE_REPORT.md`](mmrpc-soak-20261217/EVIDENCE_REPORT.md).

## Concurrency and robustness defects found by the tests and benchmarks

1. **TcpClient close-callback lifetime race** (`src/net/tcp_client.cpp`):
   releasing the last `shared_ptr<RpcChannel>` inside `connection_callback_`
   could destroy `TcpClient` before the close callback ran. The callback now
   queues `connectDestroyed()` directly when the owner weak pointer expired, so
   the poller never keeps a stale fd-to-Channel entry.
2. **RpcConnectionPool lost wakeup** (`src/rpc/connection_pool.cpp`):
   `notify_all()` without holding `mutex_` could be lost between a waiter's
   state check and blocking. `state_generation_` is now incremented under
   `mutex_` on release / connection state change / stop, and waiters use a
   predicate `wait_until` on the snapshotted generation.
3. **TcpClient reconnect-option data race** (`src/net/tcp_client.cpp, found by TSan`):
   `setReconnectOptions()` wrote `reconnect_options_` / `next_reconnect_delay_`
   while the EventLoop read them during reconnect scheduling. Both fields are
   guarded by `mutex_`, with option/delay snapshotted in the lock and the
   reconnect callback invoked outside it.
4. **RpcChannel retry-context startup race** (`src/rpc/rpc_channel.cpp, found by
   the `retry_idempotent` arm of `mmrpc_pool_bench`): an idempotent call
   intermittently failed with `UNAVAILABLE: RPC TCP connection closed` (about one
   in a few thousand calls, roughly one benchmark run in nine) even though
   `idempotent = true`. `beginCall()` inserts the `PendingCall` from the caller
   thread and queues `startCallInLoop()`, which is what creates the entry in
   `retry_contexts_`. If the loop thread ran the connection-close path first,
   `failAllPending()` called `handleTransportFailure()`, found no retry context
   for that request id, and completed the call terminally. The fix leaves the
   pending call in `pending_calls_` when the context is absent and returns;
   `startCallInLoop()` then runs against an unavailable connection and follows
   the retry/terminal logic itself. After the fix a 12-run stress loop was
   clean, and the 5/5 formal benchmark sweep recorded `failed = 0` in the
   idempotent arm (20,000 calls per run).
5. **SIGPIPE on peer reset** (`src/net/socket.cpp`, `src/net/buffer.cpp`,
   `src/net/tcp_connection.cpp`, found by `mmrpc_pool_bench` under reconnect
   churn): socket writes used `::write()`. When a peer closed or reset the
   connection while the process was writing (common in the retry benchmark, where
   connections are killed every 200 requests), the kernel raised `SIGPIPE` and
   terminated the benchmark process (exit code -13) before the existing
   `EPIPE`/`ECONNRESET` handling in `TcpConnection::sendInLoop` could run. All
   socket writes now go through `net::sendNoSigPipe()` (`::send(..., MSG_NOSIGNAL)`
   in `src/net/socket.cpp`), which turns the condition into `-1`/`EPIPE`;
   regression coverage in `tests/buffer_test.cpp` writes to a socketpair whose
   peer is already closed and asserts `EPIPE` without process termination.
6. **Duplicate retry timer for a call waiting in backoff**
   (`src/rpc/rpc_channel.cpp`, found by the first 30-minute `mmrpc_soak` run):
   of 16,336,472 calls, 6 failed; the logged failures were 4 x
   `PROTOCOL_ERROR: Duplicate request_id received on one connection` and 1 x
   `UNAVAILABLE: RPC connection is unavailable`. Root cause of the duplicate:
   a call waiting in retry backoff stays in `pending_calls_` so `cancel()` and
   the deadline timer still work. If the replacement connection was also
   closed before the backoff timer fired, `failAllPending()` took the
   backoff-waiting call and passed it to `handleTransportFailure()` again,
   which armed a second retry timer. Both timers then fired and sent the same
   `request_id` twice on the next connection; the server's active-call key
   (`connection pointer + request_id`) rejected the second REQUEST with
   `PROTOCOL_ERROR`. `RetryContext::retry_scheduled` now tracks the single
   armed timer: `handleTransportFailure()` re-inserts a backoff-waiting call
   without treating the unrelated connection close as a new failure,
   `retryAttemptInLoop()` clears the flag before sending, and an old timer
   never sends. Regression case in `tests/retry_throttle_test.cpp`:
   "a connection close during retry backoff does not arm a second retry".
7. **Synchronous call wait raced a flapping connection**
   (`RpcChannel::call()`, `src/rpc/rpc_channel.cpp`, found by the same soak
   run): the initial `wait_until` predicate combined `connection_` (read under
   `connection_mutex_`) with `connection_->connected()` (updated on the loop
   thread). If the connection closed between the predicate evaluating true and
   the post-wait check, the call returned `UNAVAILABLE` immediately instead of
   waiting for the reconnect within its deadline (1 failure in 16.3M calls).
   The wait now loops: a connection that flaps before the post-check sends the
   caller back to `wait_until` until the connection is stable, the channel is
   draining/stopped, or the deadline expires.

A test-only TSan finding was also fixed: the stack-allocated `HoldGate` in
`tests/connection_pool_test.cpp` now waits for server-side handlers to exit
before destruction.

## Benchmark reference

My_Mini_RPC loop-scalability numbers (0/1/2/4 IO EventLoops, 200k requests per
run, five runs per arm) are recorded in
[`../BENCHMARK_RESULTS.md`](../BENCHMARK_RESULTS.md). One sweep with the
0/1/2/4-loop arms reached 208-209k req/s at 4 IO loops vs 52-60k at 0 loops
(p99 2.3-2.6 ms vs 4.2-9.1 ms); a second sweep on the same shared host (busier
at the time) measured 48,204 / 51,499 / 96,690 / 154,204 req/s for 0/1/2/4
loops — 2.01x at 2 loops and 3.20x at 4 loops, with p50 falling from 2.11 ms
to 0.56 ms. Absolute req/s moved down uniformly with host load (4-loop spread
40%); the cross-arm ratio is the stable signal.

Pool/retry numbers (Release, 5 runs per arm, 20k requests per run, 4 caller
threads, default ±20% retry/reconnect jitter) are in the same file: steady-state pool 16,011 req/s median with 0 failures; injected
connection kills (every 200th request) with non-idempotent calls fail 110 calls
(108-119) fast with `kUnavailable`; the same kills with idempotent calls recover
all 20,000 calls (0 failures in 5/5) at 6,731 req/s median with client p99
~11.6 ms / pool p99 25 ms, versus 4,598 req/s and ~30.7 ms in the earlier
fixed-backoff sweep. Absolute values were measured on a shared WSL2 host with
14-36% spread and are directional.
