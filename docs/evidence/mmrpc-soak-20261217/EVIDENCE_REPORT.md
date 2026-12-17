# My_Mini_RPC 30-minute fault-injected soak (2026-12-17)

Scope: My_Mini_RPC only. Host: WSL2 Ubuntu 24.04, 8 vCPU shared Windows host,
GCC 14.2.0, Release build (`MMRPC_BUILD_BENCHMARKS=ON`).

This is one 30-minute loopback run with deterministic transport-failure
injection. It is a stability snapshot of the client pool/retry path, not a
multi-hour or multi-node production-stability claim.

## What the harness does

`mmrpc_soak` (`My_Mini_RPC/benchmarks/soak.cpp`) runs one `RpcServer` (2 IO
EventLoop threads, 4 worker threads, 1 KiB max response payload) and one shared
`RpcConnectionPool` (min/max connections 1/4, `max_inflight_per_connection = 16`,
wait queue 256, call timeout 5 s, reconnect backoff 10..100 ms, ±20% reconnect
and retry jitter, retry options `max_attempts = 10`, `initial_delay = 10 ms`,
`maximum_delay = 100 ms`, multiplier 2.0, retry token bucket `max_tokens = 100`,
`token_ratio = 0.05`). Four caller threads run synchronous idempotent
`pool->call()` in a loop.

Every 200th server call to `Soak/MaybeKick` returns a 4096-byte string, which
exceeds the 1 KiB response limit, so the server fails response encoding and
force-closes that connection. The client sees a transport failure and must
recover the call through `RpcChannel` retry. Retries reuse the call's request id
on the replacement connection.

The driver samples `/proc/self/status` (VmRSS), `/proc/self/fd` count, pool
counters and server counters every 30 s. A baseline is taken at the first
sample at/after the 30 s warmup, so one-time startup allocations are not
counted as growth. The run passes only if:

- every logical call succeeded (`failed == 0`);
- at least one fault was injected (`kicks > 0`);
- server-side `active_calls == 0` after all callers joined;
- RSS growth from the warmup baseline <= 16 MiB and FD growth <= 8.

Reproduce:

```bash
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DMMRPC_BUILD_TESTS=OFF -DMMRPC_BUILD_EXAMPLES=OFF
ninja -C build/release mmrpc_soak
bash scripts/run_mmrpc_soak.sh build/release benchmark-output/mmrpc-soak
```

`SOAK_SECONDS=3600` runs 60 minutes; `SOAK_CLIENT_THREADS`,
`SOAK_KICK_EVERY`, `SOAK_SAMPLE_INTERVAL_SECONDS`, `SOAK_WARMUP_SECONDS`,
`SOAK_MAX_RSS_GROWTH_MB` and `SOAK_MAX_FD_GROWTH` are configurable.

## Run 1 (pre-fix): 6 failures in 16.3M calls, two defects found

Command: `bash scripts/run_mmrpc_soak.sh build/release benchmark-output/mmrpc-soak-30m`
(default options: 1800 s, 4 caller threads, kick every 200 server calls).

Artifacts kept here: `prefix_failure_summary.json` (the `MMRPC_SOAK_DONE`
payload) and `prefix_failure_messages.txt` (the first five logged failures; the
harness logs only the first five).

| Metric | Value |
| --- | ---: |
| Requests | 16,336,472 |
| OK / failed | 16,336,466 / **6** |
| Throughput | 9,075.8 req/s |
| Injected connection kills | 82,249 |
| Retry attempts / retry successes | 265,556 / 153,632 |
| Retry throttled / evicted slots | 0 / 0 |
| RSS growth over 30 s baseline | +116 KiB |
| FD growth over 30 s baseline | 0 |
| Result | `pass: false` (`failed=6`) |

Logged failure messages: 4 x `PROTOCOL_ERROR: Duplicate request_id received on
one connection`, 1 x `UNAVAILABLE: RPC connection is unavailable` (the sixth
failure was not printed by the five-message cap).

Both failure modes were traced to defects in `src/rpc/rpc_channel.cpp`:

1. **Duplicate retry timer while a call waits in backoff.** A backoff-waiting
   call stays in `pending_calls_` so `cancel()`/deadline still work. When the
   replacement connection was also closed before that timer fired,
   `failAllPending()` took the backoff-waiting call and passed it to
   `handleTransportFailure()` again, arming a second timer. Both timers then
   sent the same `request_id` on the next connection and the server's
   duplicate-request-id guard answered with `PROTOCOL_ERROR`.
   Fixed with `RetryContext::retry_scheduled`: a connection close while a
   retry is already scheduled re-inserts the call without arming another timer,
   and a stale timer never sends. Regression case: `tests/retry_throttle_test.cpp`
   "a connection close during retry backoff does not arm a second retry".
2. **Synchronous call wait raced a flapping connection.** The initial
   `RpcChannel::call()` wait combined `connection_` (under `connection_mutex_`)
   with `connection_->connected()` (updated on the loop thread); if the
   connection dropped between the predicate and the post-wait check, the call
   returned `UNAVAILABLE` immediately instead of waiting for reconnect within
   its deadline. The wait now loops until the connection is stable, the channel
   is draining/stopped, or the deadline expires.

Full root-cause write-ups are in
[`../mmrpc-verification-2026-12-17.md`](../mmrpc-verification-2026-12-17.md)
(items 6 and 7).

## Run 2 (post-fix): 0 failures in 16.1M calls

Command: same options, after the two fixes above, output directory
`benchmark-output/mmrpc-soak-30m-fixed`. Artifacts here: `summary.json` and
`samples.jsonl` (61 samples, 30 s apart, including the final sample).

| Metric | Value |
| --- | ---: |
| Requests | 16,074,260 |
| OK / failed | 16,074,260 / **0** |
| Throughput | 8,930.0 req/s |
| Injected connection kills | 80,926 |
| Retry attempts / retry successes | 250,591 / 150,853 |
| Retry throttled / evicted slots | 0 / 0 |
| Pool p50 / p99 / mean | 0.25 ms / 5.0 ms / 0.447 ms |
| Pool connections at end | 2 (both connected) |
| Server total calls / total errors | 16,185,366 / 30,180 |
| Server active calls at end | 0 |
| RSS initial / 30 s baseline / final / max | 4,568 / 5,196 / 5,320 / 5,320 KiB |
| RSS growth over baseline | **+124 KiB** (limit 16 MiB) |
| FDs initial / baseline / final / max | 20 / 20 / 22 / 22 |
| FD growth over baseline | **+2** (limit 8) |
| Samples | 61 |
| Result | `pass: true` |

Reading the result:

- 16.07M logical calls completed with zero client-visible failures while
  80,926 connections were force-closed (about 45 kills/s). 150,853 calls
  (~0.94%) needed at least one retry; 250,591 retry attempts were scheduled in
  total, so some calls were hit by more than one kill during churn. The retry
  token bucket never throttled (wide bucket: each kill spends 1 token and the
  following successes recover 200 x 0.05 = 10 tokens).
- The client pool stayed at 1-2 slots and never evicted a slot
  (`evicted_slots = 0`): transport failures were recovered before the
  `max_slot_failures = 1000` threshold.
- Memory and descriptors were flat after warmup: RSS stayed in a 5.2-5.3 MiB
  band across 61 samples (+124 KiB from the 30 s baseline to the maximum) and
  the process held 20-22 FDs with 2 live connections.
- `server_total_errors = 30,180` is not a client failure count. When the server
  force-closes a connection, other in-flight calls on that connection are
  cancelled server-side and recorded as errors (`cancelConnectionCalls`); their
  clients treat that as a transport failure and retry successfully. Likewise
  `server_total_calls` exceeds logical calls by the retried handler executions.
- Latency comes from the pool histogram and is bucket-quantized (0.25 / 5.0 ms
  are bucket upper bounds), not a sub-millisecond percentile claim.

## Sanitizer soak smokes (post-fix)

The same binary was smoke-tested for 15 s under the sanitizer trees (2 caller
threads, kick every 100 calls, `--max-rss-growth-mb 4096` because the sanitizer
allocator/quarantine dominates RSS):

| Build | Duration | Requests / failed | Kicks | Result |
| --- | ---: | ---: | ---: | --- |
| ASan + UBSan (`build-asan`, leak detection on) | 15 s | 31,809 / 0 | 321 | `pass: true`, 0 sanitizer reports |
| TSan (`build-tsan`) | 15 s | 17,634 / 0 | 178 | `pass: true`, 0 ThreadSanitizer warnings |

## Scope and limits

- One run on a shared WSL2 host, loopback only, single process (server, pool
  and callers in the same binary); absolute throughput is host-dependent.
- The soak covers the pool/retry/connection-churn path and the server-side
  call lifecycle it exercises. It does not cover every server feature (drain,
  overload guard, backpressure, admin endpoint) and is not a 6h/24h campaign.
- Raw stdout logs (`soak.log`, ~11 MB each because every injected kill logs the
  expected encode-failure / connection-reset warnings) stay outside the
  repository; only the curated `summary.json`, `samples.jsonl` and the pre-fix
  summary/failure messages are committed here.
