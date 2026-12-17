# Reference projects and borrowed ideas

This file records the external projects My_Mini_RPC was compared against, what
was borrowed, and — equally important — what was deliberately **not**
borrowed. The boundary style follows `LIMITATIONS.md`: name the mechanism,
name the source, keep the claim narrow.

## Reference projects

| Project | What it is | Why it was studied |
| --- | --- | --- |
| [chenshuo/muduo](https://github.com/chenshuo/muduo) | Linux C++ Reactor networking library | The direct architectural reference for the networking layer (see `PROJECT_PROVENANCE.md`) |
| [grpc/grpc](https://github.com/grpc/grpc) | Cross-platform RPC framework | Retry throttling (token bucket), deadline propagation, GOAWAY drain semantics, status-code taxonomy |
| [apache/brpc](https://github.com/apache/brpc) | Industrial C++ RPC framework | Connection pooling, multiplexed pending calls, server-side overload protection |
| [etcd-io/etcd](https://github.com/etcd-io/etcd) | Distributed KV (Go) | GOAWAY/drain handling in a control-plane client and server pair |
| [tailordev/reactor-pattern](https://github.com/tailordev/reactor-pattern) | Small Reactor write-ups | Cross-checking the minimal set of Reactor responsibilities |

## Borrowed and implemented

### Reactor shape (from muduo)

`EventLoop`/`Channel` split, channel lifetime tying (`tie()` and the
`shared_ptr` guard held across callbacks), epoll bookkeeping, `Buffer`
layout with `readv` and the 64 KiB stack tail, and the EMFILE idle-fd
pattern. These are documented in `PROJECT_PROVENANCE.md` and are described as
an adaptation, not a novel Reactor design.

### Retry throttling (from gRPC)

gRPC's `RetryThrottler` is a token bucket: every successful RPC adds a token,
every failed one removes one, and retries are only admitted while tokens are
above a threshold. My_Mini_RPC's `RetryThrottler` follows the same policy so a
flapping endpoint cannot amplify into a retry storm. It can be per-channel or
shared per-pool.

### Jittered exponential backoff (from gRPC / AWS architecture guidance)

`min(cap, base * 2^attempt)` plus a random fraction of the delay, so a cohort
of failed calls does not retry in lockstep. The ±20% default is configurable
through `jitter_ratio`.

### GOAWAY drain (from HTTP/2 / gRPC / etcd)

HTTP/2's `GOAWAY` tells the peer to stop opening new streams while existing
ones finish. My_Mini_RPC's `startDrain()` applies the same idea: stop
accepting, send GOAWAY, reject new requests with `UNAVAILABLE`, let in-flight
calls finish, then stop. Unlike HTTP/2 there is no last-stream-id payload.

### Idempotency-gated retry (from gRPC `retryable_codes` / `idempotency`)

Only calls flagged `idempotent` are retried, and only on transport-layer
failures. Server-returned errors, deadline and cancellation are terminal.
This mirrors gRPC's split between retryable status codes and the
`retryable-threshold` policy.

## Studied and deliberately not borrowed

| Idea | Source | Why not (for this repository) |
| --- | --- | --- |
| Full protobuf / FlatBuffers runtime | gRPC / brpc | Metadata uses a generated C++ header from a `.proto` field-number file; the frame codec treats metadata as opaque bytes. Pulling in a serialization runtime would outweigh the benefit for a fixed schema. |
| HTTP/2 framing and HPACK | gRPC | The wire protocol is a 32-byte fixed header + metadata + payload. HTTP/2 multiplexing, flow-control windows and HPACK are substantial subsystems that do not serve the lifecycle/pooling/retry focus. |
| bthread / M:N coroutine scheduling | brpc | brpc's bthread context-switches inside syscalls to keep worker threads busy. My_Mini_RPC keeps a bounded `WorkerPool` and a single-consumer `Task<T>`; the callback/Reactor path is the scheduling mechanism and is what the tests cover. |
| io_uring backend | Several modern networking libraries | See `DESIGN.md` section 1: a second async lifetime model without evidence that submission/completion is the bottleneck. |
| Global load balancer / naming service | brpc `NamingService`, etcd | Service discovery is a snapshot file; there is no control plane. The pool is per-process. |
| Hedged requests | gRPC hedging | Requires duplicating a call across connections and a deduplication contract; out of scope with no measured tail-latency problem to solve. |
| Coalescing / batching of small frames | brpc `pipelined` + `combined` | The pool multiplexes on one connection but does not coalesce frames into one write. Not needed at current throughput; revisit under a small-payload workload. |

## What My_Mini_RPC does that these references do not emphasise

Kept as differentiators, not accidentally:

- one `EventLoop` per connection with zero shared socket state, so most of
  the networking layer is lock-free;
- `PendingCallTable` as the single owner of in-flight state, drained exactly
  once on transport failure;
- explicit server-side admission (`RpcServer::setMaxConcurrentCalls`, bounded
  `WorkerPool` queue) that rejects with `RESOURCE_EXHAUSTED` instead of
  queueing without bound;
- a fault-injected soak that kills a connection every N calls and verifies
  that every call is recovered through the retry path;
- measured before/after evidence with explicit interpretation rules
  (`BENCHMARK_RESULTS.md`).

## Maintenance rule

When a borrowed idea is implemented, add it here with the source and the
adaptation note. When a studied idea is rejected, record why — so the next
reviewer can tell the difference between "not yet" and "considered and
declined".
