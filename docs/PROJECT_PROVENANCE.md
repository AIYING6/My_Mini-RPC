# Project provenance and attribution policy

## My_Mini_RPC networking lineage

My_Mini_RPC's low-level Reactor/networking layer was implemented while studying
the architecture and public interfaces of **muduo**, Shuo Chen's Linux C++
Reactor library. Concepts with clear muduo lineage include the
`EventLoop`/`Channel` split, channel lifetime tying, epoll bookkeeping, buffer
layout/readv strategy and the EMFILE idle-file-descriptor pattern.

The networking layer should therefore be described as a reimplementation or
adaptation informed by muduo rather than as a novel Reactor design. The RPC
wire format, request lifecycle, deadline/cancellation handling, retry and
throttling, connection-pool behavior, service discovery, graceful drain and
the soak/benchmark harnesses are separate project work.

When code copied or modified from a third-party project is distributed,
preserve the applicable upstream copyright and license notices. See
`THIRD_PARTY_NOTICES.md`.
