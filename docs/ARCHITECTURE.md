# Architecture

## Layering

```mermaid
flowchart TD
    APP[RPC caller / server handler]
    POOL[RpcConnectionPool / service discovery]
    RPC[RpcChannel / RpcServer / RpcCodec]
    TCP[TcpClient / TcpServer / TcpConnection]
    REACTOR[EventLoop / Channel / epoll]
    KERNEL[Linux sockets / eventfd / timerfd]

    APP --> POOL
    APP --> RPC
    POOL --> RPC
    RPC --> TCP
    TCP --> REACTOR
    REACTOR --> KERNEL
```

Readiness-driven socket work stays on Reactor threads. Each `TcpConnection`
belongs to exactly one `EventLoop`; cross-thread handoffs go through
`runInLoop` and are woken with `eventfd`. Potentially blocking application
work is offloaded to a bounded `WorkerPool`, never run on the Reactor thread.

## Libraries

| Target | Role |
| --- | --- |
| `MMRPC::base` | `Status`/`Result`, bounded `WorkerPool` |
| `MMRPC::json` | Minimal JSON value/parser for metadata and admin output |
| `MMRPC::net` | Reactor: `EventLoop`, `Channel`, `Poller`, `Buffer`, `Socket`, `Acceptor`, `Connector`, `TcpClient`, `TcpServer`, `TimerQueue` |
| `MMRPC::coroutine` | Header-only C++20 `Task<T>` for composing RPC completion |
| `MMRPC::rpc` | Wire protocol, `RpcCodec`, `MetadataCodec`, `PendingCallTable`, `RpcChannel`, `RpcServer`, `RpcConnectionPool`, service discovery, admin/metrics endpoint |

## Request lifecycle

```mermaid
sequenceDiagram
    participant C as Caller thread
    participant P as RpcConnectionPool
    participant CH as RpcChannel (loop thread)
    participant S as RpcServer
    participant W as WorkerPool

    C->>P: call(method, request, deadline)
    P->>CH: acquire least-in-flight connection
    CH->>S: REQUEST frame (request_id, metadata, payload)
    S->>W: dispatch handler (if async)
    W-->>S: response
    S-->>CH: RESPONSE frame (same request_id)
    CH-->>C: complete PendingCall
    C->>C: Result<T>
```

Key invariants:

- `request_id` is unique per connection; `PendingCallTable` is the only owner
  of in-flight state and is drained on transport failure.
- A response that arrives after its deadline or cancellation is dropped, never
  matched to another call.
- The channel serialises everything on its owning `EventLoop`; caller threads
  only touch the pending table through its mutex.

## Transport failure and retry

```mermaid
flowchart LR
    F[Transport failure detected] --> D[Fail all pending calls]
    D --> R{Idempotent and attempts left?}
    R -->|yes| B[Schedule retry with exponential backoff + jitter]
    R -->|no| E[Return UNAVAILABLE]
    B --> T[Token-bucket retry throttle]
    T -->|admitted| P[Re-acquire connection, resend with the same request_id]
    T -->|throttled| E
    P --> F
```

Retries are opt-in per call (`RetryOptions`). Backoff is exponential with
jitter, capped by `retry_maximum_delay`, and gated by a shared token bucket so
that a flapping endpoint cannot turn into a retry storm. Only calls marked
idempotent are retried; the pool evicts a connection that fails the health
probe and reconnects in the background.

## Server-side protection

- **Bounded admission**: `RpcServer::setMaxConcurrentCalls` and the bounded
  `WorkerPool` queue (`setWorkerQueueCapacity`) reject with
  `RESOURCE_EXHAUSTED` instead of queueing without bound.
- **Slow-client backpressure**: if the write buffer exceeds `high_water_mark`,
  the server stops reading from that connection until it drains.
- **Graceful drain (GOAWAY)**: `SIGTERM` → stop accepting, send `GOAWAY` on
  every connection, finish in-flight handlers, stop the loop when the last
  connection closes or the drain deadline expires.
- **Metrics**: `GET /metrics` (Prometheus text), `GET /readyz`, and a
  snapshot of pool/server counters on the admin endpoint.
