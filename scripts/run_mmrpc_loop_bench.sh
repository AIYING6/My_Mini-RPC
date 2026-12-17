#!/usr/bin/env bash
# My_Mini_RPC one-loop-per-thread scalability sweep.
#
# Runs mmrpc_loop_bench at --io-threads 0/1/2/4 (configurable), feeding every
# round through scripts/bench_stats.py so each arm reports median / spread
# instead of a single sample. The result answers: does RpcServer throughput
# scale with IO EventLoop count when the handler is a constant?
#
# Expected shape on an 8-vCPU host (observed 2026-12, g++ 14 Release):
#
#   io_threads  median rps   vs 0-loop
#         0       ~60k         1.00x    (all connections on the accept loop)
#         1       ~57k         0.96x    (one pool loop == same capacity as 0)
#         2      ~116k         1.94x
#         4      ~225k         3.76x
#
# The 0 -> 1 flat step is the expected signature: moving connections off the
# accept loop onto a single pool loop does not add IO capacity. It is the
# 1 -> 2 -> 4 climb that demonstrates one-loop-per-thread scaling.
#
# Usage:
#   run_mmrpc_loop_bench.sh [BUILD_DIR] [OUT_JSON]
#
# Env:
#   LOOP_BENCH_IO_THREADS   default "0 1 2 4"
#   LOOP_BENCH_RUNS         repetitions per arm (default 5); bench_stats.py
#                           reports the median over these runs.
#   LOOP_BENCH_REQUESTS     requests per run (default 200000)
#   LOOP_BENCH_CLIENT_THREADS / LOOP_BENCH_CONNS / LOOP_BENCH_PIPELINE
#                           client-side shape; defaults over-provision the
#                           client so the server is the bottleneck.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
BUILD=${1:-$ROOT/build/release}
OUT=${2:-$ROOT/benchmark-output/mmrpc-loop-bench}
IO_THREADS_LIST=${LOOP_BENCH_IO_THREADS:-"0 1 2 4"}
RUNS=${LOOP_BENCH_RUNS:-5}
REQUESTS=${LOOP_BENCH_REQUESTS:-200000}
CLIENT_THREADS=${LOOP_BENCH_CLIENT_THREADS:-4}
CONNS=${LOOP_BENCH_CONNS:-8}
PIPELINE=${LOOP_BENCH_PIPELINE:-4}

BIN="$BUILD/bin/mmrpc_loop_bench"
if [[ ! -x "$BIN" ]]; then
    echo "missing $BIN (configure with -DMMRPC_BUILD_BENCHMARKS=ON)" >&2
    exit 2
fi
if [[ -z "${LOOP_BENCH_BENCH_STATS:-}" ]]; then
    if [[ -x /usr/bin/python3 ]] || command -v python3 >/dev/null 2>&1; then
        LOOP_BENCH_BENCH_STATS="$(command -v python3) $ROOT/scripts/bench_stats.py"
    else
        echo "python3 is required for scripts/bench_stats.py" >&2
        exit 2
    fi
fi

mkdir -p "$OUT"

for threads in $IO_THREADS_LIST; do
    echo "=== io_threads=$threads ===" >&2
    # shellcheck disable=SC2086
    $LOOP_BENCH_BENCH_STATS --runs "$RUNS" --tag MMRPC_LOOP_BENCH --key io_threads \
        --out "$OUT/io-$threads.json" -- \
        "$BIN" --io-threads "$threads" --requests "$REQUESTS" --rounds 1 \
        --client-threads "$CLIENT_THREADS" --conns-per-thread "$CONNS" \
        --pipelining "$PIPELINE"
done

# Merge per-arm reports into one file and print the sweep table.
python3 "$ROOT/scripts/merge_loop_bench.py" "$OUT" $IO_THREADS_LIST

echo "MMRPC_LOOP_BENCH_SWEEP_OK out=$OUT"
