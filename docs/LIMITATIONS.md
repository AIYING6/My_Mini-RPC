# Limitations and claim boundaries

## Transport and platform

- Linux-native Reactor (epoll/eventfd/timerfd); no Windows or macOS backend.
- Request/response RPC only; no streaming or bidirectional streaming API.
- No TLS or authentication; the transport is plaintext TCP and the deployment
  model terminates TLS at an ingress in front.
- Service discovery is file/snapshot based rather than a production control
  plane; there is no cross-endpoint global load balancer.

## Retry semantics

Client-side retry is opt-in via `RpcCallOptions::idempotent` and limited to
transport-layer failures (no connection at send time, or connection closed
before RESPONSE), with exponential backoff bounded by `RpcRetryOptions` and
the call deadline. Retry and reconnect delays carry ±20% symmetric jitter by
default (`jitter_ratio`), and an optional gRPC-style token bucket
(`RetryThrottler`; per-channel or shared per-pool via `setRetryThrottling`)
stops retries when failures outpace successes.

Server-returned errors, deadline expiry, explicit cancellation and protocol
errors are terminal. There is no hedging across connections and no server-side
deduplication, so an idempotent handler may run more than once.

## Observability

Observability is pull-based and in-process: counters plus fixed-bucket latency
histograms whose quantiles are bucket-upper-bound estimates
(`RpcConnectionPool::stats()`, per-slot stats, `RpcServer::stats()` /
`metricsText()` with per-method call/error counts and handler latency,
`RpcChannel::heartbeatPingCount()`, stderr logs).

The optional admin port (`RpcServer::setAdminPort`, separate loop,
127.0.0.1 by default) exposes read-only minimal HTTP endpoints `GET /metrics`
(Prometheus text), `GET /readyz` and `GET /status` (JSON): GET only, one
request per connection, no auth/TLS, no keep-alive, no request headers
interpreted. There is no Prometheus scrape/retention pipeline, dashboard,
alerting, quantile-sketch interpolation or distributed tracing; the admin
endpoint is a diagnostic surface rather than a general HTTP server.

## Overload handling

Overload handling is coarse: `RpcServer::setMaxConcurrentCalls(n)` returns
`kResourceExhausted` before dispatch for excess requests, and
`setConnectionHighWaterMark(bytes)` pauses reading a connection whose output
buffer grows past the mark, resuming once drained. There is no per-method or
per-tenant admission control, no rate limiting or circuit breaker, and
rejected overload requests are not queued server-side.

## Graceful drain

Graceful drain (`RpcServer::startDrain()` / `drain(timeout)`) is in-process:
it stops accepting, sends GOAWAY on live connections, rejects new requests
with `kUnavailable`, waits for in-flight calls, half-closes idle connections
and on timeout cancels handlers then force-closes. `/readyz` on the admin port
returns 503 while draining.

GOAWAY has no payload (no last-stream-id or retry hint), and there is no
service-registry deregistration or external load-balancer coordination. On
the client, GOAWAY makes new calls fail fast (or, for idempotent async calls,
fail as a transport error eligible for retry); in-flight calls already
accepted by the server still await their responses until completion or
deadline.

## Stability evidence

`scripts/run_mmrpc_soak.sh` runs a single-host loopback pool/retry soak with
repeated transport failures for 30 minutes by default (60 minutes via
`SOAK_SECONDS=3600`). The recorded 2026-12-17 run is in
`docs/evidence/mmrpc-soak-20261217/`. It is not a multi-hour or
multi-node production-stability claim, and the soak covers the pool/retry
workload rather than every server feature.

## Test coverage boundary

The sanitizer matrix (ASan+UBSan, TSan) covers the unit and integration
suites on one host. The TSan job runs the concurrency-sensitive subset; it
is not a proof that every interleaving is race-free. Latency and throughput
numbers in `BENCHMARK_RESULTS.md` are single-host loopback measurements and
carry the dispersion reported alongside them.
