# Engineering walkthrough

A problem-first walkthrough of My_Mini_RPC. It intentionally avoids a feature
checklist: each section states the symptom or invariant, the mechanism, the
evidence, and the trade-off.

## 1. Multiplexing many calls on one connection without aliasing them

### Invariant

A response must complete exactly the call it was sent for, and no other.
After a timeout or cancellation, a late response must not be matched to a
newer call that reused the connection.

### Mechanism

`PendingCallTable` owns every in-flight `PendingCall` under one mutex, keyed by
a per-connection `request_id`. When a call is completed, cancelled or timed
out, its entry is removed; a RESPONSE whose `request_id` is not in the table
is dropped. On transport failure the table is drained once, so no call is left
waiting on a dead socket.

### Evidence

`tests/rpc_integration_test.cpp` includes a late-response case (a fake server
sends a RESPONSE for an already-cancelled id and the next call must still
receive its own response) and a multiplexing case with concurrent calls on one
connection.

### Trade-off

The table is per-connection and the lock is per-table. A single connection
therefore serialises registration and completion, which is fine for the
current per-connection multiplexing but would need sharding if one connection
carried tens of thousands of in-flight calls.

## 2. Retry without a retry storm

### Problem

A flapping endpoint fails a batch of calls. Naive retry resends all of them at
the same instant, hits the endpoint again before it has recovered, and turns
one failure into an outage.

### Mechanism

Three controls, each following gRPC's model:

- **Idempotency gate**: only calls flagged `idempotent` are retried, and only
  on transport-layer failures. Server errors, deadline and cancellation are
  terminal.
- **Jittered exponential backoff**: `min(cap, base * 2^attempt)` plus a random
  fraction of the delay (±20% by default) so a cohort does not retry in
  lockstep.
- **Token-bucket throttle** (`RetryThrottler`): every successful call adds a
  token, every failed one removes one; retries are admitted only above a
  threshold. The bucket is per-channel or shared per-pool.

### Evidence

`tests/retry_throttle_test.cpp` covers backoff bounds, throttle admission and
the interaction between the two. The 30-minute soak records 250,591 retry
attempts across 150,853 calls (0.94% of 16.07M) with `retry_throttled = 0` and
zero failures.

### Trade-off

Throttled retries fail fast with `UNAVAILABLE` instead of waiting. That is the
intended behaviour — the caller sees the overload immediately — but it means
the throttle threshold is a tuning parameter that depends on the endpoint's
error budget.

## 3. A connection that closes during retry backoff

### Symptom

The first 30-minute soak run failed 6 calls out of 16.3M with
`Duplicate request_id received on one connection` on the server. The failure
was not reproducible in any unit test.

### Diagnosis

During backoff, a pending call stays in `pending_calls_` so that cancel and
deadline can still reach it. If the replacement connection is closed by the
server (the soak kicks one every 200 calls), `failAllPending()` re-enters
`handleTransportFailure()` for that call and arms a **second** retry timer.
Both timers fire; the second one resends a `request_id` that has already been
used on the connection, and the server rejects it.

A second, smaller defect sat next to it: `RpcChannel::call()` waited for a
connection with a `wait_until` whose predicate was
`connection_ && connection_->connected()`. If the connection dropped between
the predicate evaluating true and the recheck, `call()` returned
`UNAVAILABLE` without ever trying.

### Fix

- `RetryContext::retry_scheduled` is set when a timer is armed. A connection
  close during backoff only puts the call back into the table; it does not
  arm another timer. The original timer resends once.
- `call()` now loops until the connection is stable, the channel is draining
  or stopped, or the deadline expires.

### Evidence

`tests/retry_throttle_test.cpp` case 4 ("a connection close during retry
backoff does not arm a second retry") reproduces the double-timer path. The
post-fix soak completed 16,074,260 calls with 80,926 injected connection kills
and 0 failures. The pre-fix failure artifacts are kept in
`docs/evidence/mmrpc-soak-20261217/prefix_failure_*`.

### Trade-off

The flag is a per-call boolean guarded by the channel mutex. It is cheap, but
it means the retry path now has explicit state that must be reset when a call
is finally sent; the regression test pins that reset.

## 4. Keeping the Reactor thread free

### Symptom

A handler that blocks (or a slow client that does not read) stalls every
other connection on the same `EventLoop`.

### Mechanism

- User handlers are dispatched to a bounded `WorkerPool`; the Reactor thread
  only frames and writes responses.
- Each connection has a high-water mark on its write buffer. Past the mark,
  the server stops reading from that connection until the buffer drains, so a
  slow client cannot grow server memory without bound.
- Admission is bounded by `RpcServer::setMaxConcurrentCalls` and the
  `WorkerPool` queue capacity; excess requests are rejected with
  `RESOURCE_EXHAUSTED` before dispatch.

### Evidence

`tests/server_protection_test.cpp` asserts that excess requests are rejected
and that a slow-reader connection stops being read past the high-water mark.
`scripts/run_mmrpc_loop_bench.sh` shows loop-thread scalability
(1 → 2 → 4 threads: 1.07x → 2.01x → 3.20x at the 4-loop arm on the recorded
sweep; see `BENCHMARK_RESULTS.md` for dispersion).

### Trade-off

Bounded admission means overload is visible as errors, not as latency. That
is deliberate for a framework that wants to push backpressure to the caller,
but an operator must size the limits for the workload.

## 5. Draining without dropping in-flight work

### Invariant

On `SIGTERM`, new requests must be refused promptly, but requests already
accepted must finish.

### Mechanism

`startDrain()` stops accepting, sends `GOAWAY` on every live connection, and
rejects new requests with `UNAVAILABLE`. Idle connections are half-closed;
in-flight calls are awaited until the drain deadline, after which handlers are
cancelled and connections force-closed. `/readyz` on the admin port returns
503 for the duration.

On the client, `GOAWAY` marks the connection draining so new calls fail fast
or, if idempotent, retry on another connection.

### Evidence

`tests/graceful_shutdown_test.cpp` covers the drain sequence, the deadline
path and the client-side `GOAWAY` handling.

### Trade-off

`GOAWAY` carries no payload (no last-stream-id), and there is no
service-registry deregistration. A deployment that needs zero-refusal drains
needs an external load balancer that stops sending before `SIGTERM`.

## 6. What this project deliberately does not claim

- My_Mini_RPC does not claim a novel Reactor design; the low-level networking
  structure has explicit muduo lineage.
- The soak is a single-host, 30-minute, loopback pool/retry workload, not a
  multi-hour or multi-node stability proof.
- Latency and throughput numbers are single-host loopback measurements with
  the dispersion reported alongside them, not production figures.

The strongest claims are narrower: specific failure modes were reproduced,
mechanisms were changed or fixed, and the same workload was rerun with
correctness gates intact.
