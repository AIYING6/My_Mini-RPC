# Reproducibility guide

Every number in `BENCHMARK_RESULTS.md` and every artifact under
`docs/evidence/` is produced by a script in this repository on a named host.
This guide is the exact command sequence.

## 1. Clean build and regression

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DMMRPC_WARNINGS_AS_ERRORS=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Or with presets:

```bash
cmake --preset debug && cmake --build --preset debug && ctest --preset debug
```

Expected on the recorded host: 26/26 tests (19 unit + 7 integration).

## 2. Sanitizers

ASan + UBSan (leak detection on, abort on first error):

```bash
cmake -S . -B build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DMMRPC_ENABLE_ASAN=ON -DMMRPC_ENABLE_UBSAN=ON -DMMRPC_WARNINGS_AS_ERRORS=ON
cmake --build build-asan --parallel
ASAN_OPTIONS=detect_leaks=1:abort_on_error=1 UBSAN_OPTIONS=halt_on_error=1 \
    ctest --test-dir build-asan --output-on-failure
```

TSan (`setarch -R` disables ASLR so TSan's address mapping is stable):

```bash
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DMMRPC_ENABLE_TSAN=ON -DMMRPC_WARNINGS_AS_ERRORS=ON
cmake --build build-tsan --parallel
TSAN_OPTIONS=halt_on_error=1:history_size=7 \
    setarch "$(uname -m)" -R ctest --test-dir build-tsan --output-on-failure
```

The CI TSan job runs the concurrency-sensitive subset
(`event_loop|pending_call|cancellation|worker_pool|task|service_discovery|connection_pool|graceful_shutdown|retry_throttle|server_observability|server_protection|rpc_integration`).
Running the full suite under TSan locally is stricter and also passes on the
recorded host.

## 3. Fuzzer smoke

Requires Clang:

```bash
cmake -S . -B build-fuzz -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_COMPILER=clang++ -DMMRPC_BUILD_TESTS=OFF \
      -DMMRPC_BUILD_EXAMPLES=OFF -DMMRPC_BUILD_FUZZERS=ON \
      -DMMRPC_WARNINGS_AS_ERRORS=ON
cmake --build build-fuzz --parallel --target mmrpc_rpc_codec_fuzz
build-fuzz/bin/mmrpc_rpc_codec_fuzz -runs=100000
```

## 4. Static analysis

```bash
cmake -S . -B build-tidy -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
cmake --build build-tidy --parallel --target mmrpc_rpc
find src -type f -name '*.cpp' -print0 | xargs -0 clang-tidy -p build-tidy
```

## 5. Coverage gate

Requires Clang + LLVM:

```bash
cmake -S . -B build-coverage -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_COMPILER=clang++ -DMMRPC_ENABLE_COVERAGE=ON \
      -DMMRPC_WARNINGS_AS_ERRORS=ON
bash scripts/run_coverage.sh build-coverage
```

Thresholds (CI minimums): lines 70%, functions 80%, branches 50%. The gate
measures production library code linked into the test binaries, not the whole
repository.

## 6. Loop scalability benchmark

```bash
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DMMRPC_BUILD_TESTS=OFF -DMMRPC_BUILD_EXAMPLES=OFF
ninja -C build/release mmrpc_loop_bench
bash scripts/run_mmrpc_loop_bench.sh build/release benchmark-output/mmrpc-loop-bench
```

Knobs: `LOOP_BENCH_RUNS` (default 5), `LOOP_BENCH_IO_THREADS` (default
`0 1 2 4`), `LOOP_BENCH_REQUESTS`. Each arm is wrapped in `bench_stats.py`
and reported as median / min / max / spread.

## 7. Pool / retry benchmark

```bash
ninja -C build/release mmrpc_pool_bench
bash scripts/run_mmrpc_pool_bench.sh build/release benchmark-output/mmrpc-pool-bench
```

Knobs: `POOL_BENCH_RUNS` (default 5), `POOL_BENCH_REQUESTS` (20000),
`POOL_BENCH_CLIENT_THREADS` (4), `POOL_BENCH_KICK_EVERY` (200).

## 8. Soak

Short smoke (validates the harness only):

```bash
SOAK_SECONDS=60 SOAK_WARMUP_SECONDS=10 bash scripts/run_mmrpc_soak.sh build/release benchmark-output/soak-60s
```

Recorded evidence tier (30 min default, 60 min with `SOAK_SECONDS=3600`):

```bash
bash scripts/run_mmrpc_soak.sh build/release benchmark-output/mmrpc-soak
SOAK_SECONDS=3600 bash scripts/run_mmrpc_soak.sh build/release benchmark-output/mmrpc-soak-60m
```

Knobs: `SOAK_SAMPLE_INTERVAL_SECONDS` (30), `SOAK_WARMUP_SECONDS` (30),
`SOAK_CLIENT_THREADS` (4), `SOAK_KICK_EVERY` (200), `SOAK_MAX_RSS_GROWTH_MB`
(16), `SOAK_MAX_FD_GROWTH` (8), `SOAK_PORT_BASE`, `SOAK_QUIET`.

Outputs: `soak.log`, `summary.json` (the `MMRPC_SOAK_DONE` payload),
`samples.jsonl` (one `MMRPC_SOAK_SAMPLE` per interval). The script exits
non-zero unless `MMRPC_SOAK_OK` is printed.

Under sanitizers, pass `--max-rss-growth-mb 4096`: shadow memory makes the
RSS gate meaningless as a leak detector. Use LSAN for leaks instead.

## 9. Recording an evidence run

1. Run on a quiet host; note `uname -r`, `nproc`, compiler version.
2. Run the soak (or benchmark) with the default knobs; do not cherry-pick.
3. Copy `summary.json`, `samples.jsonl` and the log into
   `docs/evidence/<name>-<date>/`.
4. Write an `EVIDENCE_REPORT.md` that states the host, the knobs, the result
   and the claim boundary (what this run does **not** prove).
5. Add a row to `docs/evidence/README.md`.

## 10. Shell-script executable bits

The `scripts/*.sh` runners are committed with mode `100755`; CI and the demo
scripts execute them directly. If a Windows round-trip strips the bit, restore
it in the index without touching the working tree:

```bash
git update-index --chmod=+x scripts/<script>.sh
```
