#!/usr/bin/env bash
# My_Mini_RPC connection-pool + idempotent-retry benchmark sweep.
#
# One invocation of mmrpc_pool_bench runs three arms against the same server:
#   pool                    steady-state shared RpcConnectionPool (Echo)
#   retry_non_idempotent    server force-closes a connection every --kick-every
#                           requests; calls are not idempotent -> those fail
#   retry_idempotent        same faults, calls are idempotent -> RpcChannel
#                           transport retry recovers them
#
# Every metric is repeated --runs times through scripts/bench_stats.py, which
# reports median / min / max / spread per arm and writes the full report JSON.
#
# Usage:
#   run_mmrpc_pool_bench.sh [BUILD_DIR] [OUT_JSON]
#
# Env:
#   POOL_BENCH_RUNS           repetitions (default 5)
#   POOL_BENCH_REQUESTS       requests per arm per run (default 20000)
#   POOL_BENCH_CLIENT_THREADS caller threads (default 4)
#   POOL_BENCH_KICK_EVERY     transport-failure injection period (default 200)
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
BUILD=${1:-$ROOT/build/release}
OUT=${2:-$ROOT/benchmark-output/mmrpc-pool-bench}
RUNS=${POOL_BENCH_RUNS:-5}
REQUESTS=${POOL_BENCH_REQUESTS:-20000}
CLIENT_THREADS=${POOL_BENCH_CLIENT_THREADS:-4}
KICK_EVERY=${POOL_BENCH_KICK_EVERY:-200}

BIN="$BUILD/bin/mmrpc_pool_bench"
if [[ ! -x "$BIN" ]]; then
    echo "missing $BIN (configure with -DMMRPC_BUILD_BENCHMARKS=ON)" >&2
    exit 2
fi
if ! command -v python3 >/dev/null 2>&1; then
    echo "python3 is required for scripts/bench_stats.py" >&2
    exit 2
fi

mkdir -p "$(dirname "$OUT")"

python3 "$ROOT/scripts/bench_stats.py" \
    --runs "$RUNS" --tag MMRPC_POOL_BENCH --key mode \
    --out "$OUT" -- \
    "$BIN" --mode all \
    --requests "$REQUESTS" \
    --client-threads "$CLIENT_THREADS" \
    --kick-every "$KICK_EVERY"

echo "MMRPC_POOL_BENCH_OK out=$OUT"
