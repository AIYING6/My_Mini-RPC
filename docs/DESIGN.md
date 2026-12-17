# Design decisions and trade-offs

This document records the decisions that are most useful to discuss in a code
review. It focuses on why a mechanism exists, what was rejected, and where the
current boundary is.

## 1. epoll Reactor rather than an io_uring abstraction

My_Mini_RPC targets Linux and uses an epoll/eventfd/timerfd Reactor because the
project goal is to make connection lifetime, readiness notification,
backpressure, timers and cross-thread wakeups explicit. The low-level shape is
informed by muduo; see `PROJECT_PROVENANCE.md`.

An io_uring backend was not added because it would create a second asynchronous
lifetime model without improving the current evidence. If a measurement shows
syscall submission/completion is the limiting factor, an io_uring experiment
can be added behind the `Poller` interface rather than mixed into it.

## 2. Generated metadata schema constants without a protobuf runtime

`proto/rpc_metadata.proto` is the field-number source of truth. CMake runs
`tools/generate_rpc_metadata_schema.py`, which emits the C++ constants consumed
by `MetadataCodec`. The frame codec sees metadata as opaque bytes.

Framing therefore stays independent of metadata semantics, and field-number
drift is impossible without pulling the protobuf runtime into a small binary
protocol implementation.

## 3. Coroutine boundary

`Task<T>` is a single-consumer composition primitive for asynchronous RPC
completion. Network readiness itself remains Reactor/callback driven; `Task<T>`
is not presented as a general coroutine I/O runtime.

A socket/timer awaiter was considered and rejected: correct cancellation,
connection teardown, thread affinity and double-resume prevention would need a
second lifetime framework. The callback/Reactor path is the actual scheduling
mechanism and is what the tests cover.

## 4. One `EventLoop` per connection, no shared socket state

Every `TcpConnection` is owned by one `EventLoop` thread. Cross-thread
interaction goes through `runInLoop`, and the loop wakes with `eventfd`.
Nothing about a socket is touched from two threads at once, so most of the
networking layer has no locks at all.

The alternative, a shared epoll set with per-connection mutexes, was rejected
because it moves the hard problem (lifecycle vs. callback reentrancy) into
every callback instead of solving it once in the loop.

## 5. Pending-call table as the single owner of in-flight state

`PendingCallTable` maps `request_id → PendingCall` under one mutex. On
transport failure it is drained exactly once; callers are completed with
`UNAVAILABLE`, and calls that are eligible for retry are handed back to the
retry path rather than silently resent.

A response that arrives after its call was cancelled or timed out is dropped.
This is the invariant that prevents a late response from polluting the next
call on the same connection; it is tested directly in `rpc_integration_test`.

## 6. Retry: opt-in, idempotent-only, jittered, throttled

- **Opt-in per call** (`RetryOptions`): a read can retry, a non-idempotent
  write must not.
- **Exponential backoff with jitter**: `min(cap, base * 2^attempt)` plus a
  random fraction of the delay, so a cohort of failed calls does not retry in
  lockstep.
- **Token-bucket throttle**: a shared bucket bounds retry admissions per
  endpoint; a flapping endpoint cannot amplify into a retry storm. Throttled
  retries fail fast with `UNAVAILABLE` instead of waiting.
- **One scheduled retry per logical call**: `RetryContext::retry_scheduled`
  guarantees that a connection closing during backoff does not arm a second
  timer, which would otherwise send the same `request_id` twice on one
  connection.

The 30-minute soak found two defects in exactly this path: a double retry timer
when the replacement connection also closed during backoff (regression test in
`tests/retry_throttle_test.cpp`), and a `wait_until` predicate race when the
connection dropped between the predicate and the recheck (covered by the soak
and the full sanitizer suite).

## 7. Connection pool: least-in-flight, bounded wait queue

The pool selects the connection with the fewest in-flight requests rather
than round-robin, because a slow handler on one connection would otherwise
make round-robin pile up behind it. The wait queue is bounded; overflow
returns `RESOURCE_EXHAUSTED` immediately instead of growing without limit.

Connections are created lazily up to `max_connections` and validated by a
health probe on acquire. A failed connection is evicted and reconnected in the
background; callers never wait on the reconnect unless no healthy connection
exists.

## 8. Server-side overload protection

Admission control is explicit: `RpcServer::setMaxConcurrentCalls` bounds
concurrent handlers (0 = unlimited by default) and the bounded `WorkerPool`
queue (`setWorkerQueueCapacity`) bounds the dispatch backlog. Beyond either
limit the server rejects with `RESOURCE_EXHAUSTED`. This keeps overload
behaviour observable and testable instead of relying on queue latency as an
implicit signal.

Slow-client backpressure uses a high-water mark on the write buffer: when
exceeded, the server stops reading from that connection until the client
drains. This bounds memory per connection and pushes backpressure to the
client instead of growing the buffer.

## 9. Graceful drain (GOAWAY)

`SIGTERM` stops accepting, sends a `GOAWAY` frame on every live connection,
lets in-flight handlers finish, and stops the loop once the last connection
closes or the drain deadline expires. Clients that receive `GOAWAY` mark the
connection draining and do not open new calls on it.

## 10. What was deliberately not added

TLS termination (expected at an ingress), HTTP/2, streaming RPC, a cross-
endpoint global load balancer, a service registry/control plane, and a general
coroutine scheduler. Those are substantial independent systems; the project
prefers measured depth in framing, lifecycle, pooling, retry and drain.
