# Code tour

The shortest path through the repository, organized by request flow rather
than by directory listing.

## If you only have 10 minutes

Read these in order:

1. `src/net/event_loop.cpp` + `include/mmrpc/net/event_loop.h` — the Reactor
   core: `loop()`, `runInLoop`, `queueInLoop`, the `eventfd` wakeup, and the
   channel list that makes lifetime explicit.
2. `src/net/tcp_connection.cpp` — read path (`handleRead`/`Buffer`), write
   path (`sendInLoop`, high-water-mark backpressure), and the tied-object
   lifetime that keeps the connection alive during a callback.
3. `src/rpc/rpc_channel.cpp` — the client side: `PendingCallTable`, how
   `request_id` is allocated, how a RESPONSE completes a call, how transport
   failure drains the table, and the retry path with `retry_scheduled`.
4. `src/rpc/rpc_server.cpp` — the server side: dispatch, bounded admission,
   cancellation propagation, `startDrain`/GOAWAY, and metrics.
5. `src/rpc/connection_pool.cpp` — least-in-flight selection, bounded wait
   queue, health eviction, and per-slot statistics.

## Request path

```text
application
  -> RpcConnectionPool (least-in-flight, bounded wait)
  -> RpcChannel (allocate request_id, register PendingCall)
  -> RpcCodec (frame: header | metadata | payload)
  -> TcpClient / TcpConnection
  -> Channel -> EventLoop -> epoll

server epoll readiness
  -> TcpConnection -> Buffer
  -> RpcCodec (incremental decode, partial frames kept)
  -> RpcServer (admission check, dispatch)
  -> bounded WorkerPool (if handler is async)
  -> registered handler
  -> response framing -> TcpConnection::send
```

## Files by concern

| Concern | Files |
| --- | --- |
| Reactor core | `src/net/event_loop.cpp`, `src/net/channel.cpp`, `src/net/epoll_poller.cpp`, `src/net/poller.cpp` |
| Sockets and connections | `src/net/socket.cpp`, `src/net/acceptor.cpp`, `src/net/connector.cpp`, `src/net/tcp_connection.cpp`, `src/net/tcp_client.cpp`, `src/net/tcp_server.cpp`, `src/net/buffer.cpp` |
| Timers | `src/net/timer.cpp`, `src/net/timer_queue.cpp` |
| Threads | `src/net/event_loop_thread.cpp`, `src/net/event_loop_thread_pool.cpp`, `src/base/worker_pool.cpp` |
| Wire protocol | `proto/rpc_metadata.proto`, `tools/generate_rpc_metadata_schema.py`, `src/rpc/wire_protocol.cpp`, `src/rpc/rpc_codec.cpp`, `src/rpc/metadata_codec.cpp` |
| Client call lifecycle | `src/rpc/pending_call.cpp`, `src/rpc/rpc_channel.cpp` |
| Server lifecycle | `src/rpc/rpc_server.cpp`, `src/rpc/rpc_service_registry.cpp` |
| Pooling and discovery | `src/rpc/connection_pool.cpp`, `src/rpc/service_discovery.cpp` |
| Observability | `src/rpc/admin_server.cpp`, `RpcServer::metricsText()`, `include/mmrpc/rpc/latency_histogram.h` |
| Coroutine composition | `include/mmrpc/coroutine/task.h` (header-only) |
| Status and Result | `src/base/status.cpp`, `include/mmrpc/base/status.h`, `include/mmrpc/base/result.h` |

## Questions this path answers

- Why are socket readiness callbacks kept on the Reactor while user handlers
  are offloaded?
- How are multiple in-flight RPC calls multiplexed on one connection?
- What happens to a pending call on timeout, disconnect, reconnect or server
  shutdown?
- Where is backpressure applied when workers or connections are saturated?
- How does GOAWAY keep in-flight calls alive while refusing new ones?

## Where the tests live

- `tests/rpc_integration_test.cpp` — real `RpcServer` + `RpcChannel` over
  127.0.0.1: timeout, cancel, disconnect, reconnect, multiplexing, late
  response, GOAWAY.
- `tests/retry_throttle_test.cpp` — jitter bounds, token bucket, throttle
  storm/recovery, double-timer regression.
- `tests/connection_pool_test.cpp` — least-in-flight, bounded wait queue,
  eviction, slot statistics.
- `tests/server_protection_test.cpp` / `tests/server_observability_test.cpp`
  — admission limits, high-water-mark, metrics text.
- `tests/graceful_shutdown_test.cpp` — drain, GOAWAY, deadline expiry.
- `tests/rpc_codec*_test.cpp`, `tests/metadata_codec_test.cpp` — framing,
  partial frames, error frames, schema constants.
- `fuzz/rpc_codec_fuzz.cpp` — libFuzzer target over the frame decoder.
- `benchmarks/soak.cpp` — the fault-injected soak harness.

## Evidence entry points

- `docs/evidence/README.md` — index of recorded verification and soak evidence.
- `docs/BENCHMARK_RESULTS.md` — completed measurements with dispersion.
- `docs/BENCHMARK_PLAN.md` — matched-baseline rules.
- `docs/LIMITATIONS.md` — explicit non-goals and failure boundaries.
- `scripts/run_mmrpc_soak.sh` — fault-injected soak (30 min default, 60 min
  via `SOAK_SECONDS=3600`).
- `scripts/run_mmrpc_loop_bench.sh` — Reactor thread scalability sweep.
- `scripts/run_mmrpc_pool_bench.sh` — pool/retry latency under injected
  disconnects.
