# Third-party dependencies and design lineage

This file records runtime/build dependencies and important design lineage. It
is not a replacement for the license files shipped by the corresponding third
parties.

## Runtime and build dependencies

My_Mini_RPC has no third-party runtime dependencies beyond the C++20 standard
library and POSIX threads (`Threads::Threads`). The build requires CMake >=
3.28, Ninja, a C++20 compiler and Python 3 (for the metadata schema generator).
The optional libFuzzer and coverage targets require Clang/LLVM.

## pthread / Linux system interfaces

The project uses the C++20 standard library, POSIX threads through CMake
`Threads::Threads`, and Linux interfaces including epoll/eventfd/timerfd.

## muduo

My_Mini_RPC's low-level Reactor/networking design was implemented while studying
and referencing muduo, a Reactor-based C++ network library by Shuo Chen. The
source tree documents this lineage in `README.md` and
`docs/PROJECT_PROVENANCE.md` instead of presenting the Reactor architecture as
a novel design.

muduo is distributed under a BSD-style three-clause license. If any copied or
modified muduo source is redistributed, the upstream copyright notice,
conditions and disclaimer must be retained as required by that license.
Upstream project: https://github.com/chenshuo/muduo

## Design references

Retry throttling, jittered backoff, GOAWAY drain and idempotency-gated retry
follow policies documented by gRPC, HTTP/2 and etcd; see `REFERENCES.md` for
what was borrowed and what was deliberately not borrowed. No source from those
projects is included.
