#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${1:-$ROOT/build-coverage}"
OUT="${COVERAGE_OUT:-$ROOT/benchmark-output/coverage}"
PROFILES="$OUT/profiles"
MIN_LINES="${COVERAGE_MIN_LINES:-70}"
MIN_FUNCTIONS="${COVERAGE_MIN_FUNCTIONS:-80}"
MIN_BRANCHES="${COVERAGE_MIN_BRANCHES:-50}"

mkdir -p "$PROFILES"
CC=clang CXX=clang++ cmake -S "$ROOT" -B "$BUILD" -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DMMRPC_ENABLE_COVERAGE=ON -DMMRPC_WARNINGS_AS_ERRORS=ON

# Cover every standalone unit-test executable. The six My_Mini_RPC integration
# paths are added because they exercise real TCP/RPC lifecycle code that unit
# tests deliberately do not duplicate. App/example source files stay excluded
# from the denominator; the gate is for production library code linked into the
# test binaries, not for CLI/demo wiring.
mapfile -t UNIT_TARGETS < <(
  ninja -C "$BUILD" -t targets all \
    | awk -F: '$1 ~ /^bin\/.*_test$/ {sub(/^bin\//, "", $1); print $1}' \
    | sort -u
)
INTEGRATION_TARGETS=(
  mmrpc_echo_server mmrpc_echo_client
  mmrpc_rpc_frame_echo_server mmrpc_rpc_frame_echo_client
  mmrpc_rpc_server mmrpc_rpc_client
  mmrpc_rpc_async_server mmrpc_rpc_async_client
  mmrpc_rpc_pool_client mmrpc_rpc_reconnect_client
)
cmake --build "$BUILD" -j4 --target "${UNIT_TARGETS[@]}" "${INTEGRATION_TARGETS[@]}"

rm -f "$PROFILES"/*.profraw
mapfile -t UNIT_EXES < <(find "$BUILD/bin" -maxdepth 1 -type f -executable -name '*_test' | sort)
for exe in "${UNIT_EXES[@]}"; do
  LLVM_PROFILE_FILE="$PROFILES/$(basename "$exe")-%p.profraw" "$exe"
done

MMRPC_INTEGRATION_REGEX='mmrpc_(echo|rpc_frame|rpc_call|rpc_async|rpc_pool|rpc_reconnect)_integration_test'
LLVM_PROFILE_FILE="$PROFILES/%m-%p.profraw" \
  ctest --test-dir "$BUILD" --output-on-failure -R "$MMRPC_INTEGRATION_REGEX"

llvm-profdata merge -sparse "$PROFILES"/*.profraw -o "$OUT/production.profdata"
PRIMARY="${UNIT_EXES[0]}"
OBJECT_ARGS=()
for exe in "${UNIT_EXES[@]:1}"; do
  OBJECT_ARGS+=( -object "$exe" )
done

llvm-cov report "$PRIMARY" "${OBJECT_ARGS[@]}" \
  -instr-profile="$OUT/production.profdata" \
  -ignore-filename-regex='/(tests|apps|examples)/' \
  2>"$OUT/llvm-cov-warnings.txt" \
  | tee "$OUT/report.txt"

llvm-cov export "$PRIMARY" "${OBJECT_ARGS[@]}" \
  -instr-profile="$OUT/production.profdata" \
  -ignore-filename-regex='/(tests|apps|examples)/' \
  -summary-only 2>>"$OUT/llvm-cov-warnings.txt" > "$OUT/summary.json"

python3 - "$OUT/summary.json" "$MIN_LINES" "$MIN_FUNCTIONS" "$MIN_BRANCHES" <<'PYCOV'
import json
import sys

path, min_lines, min_functions, min_branches = sys.argv[1:]
mins = {
    "lines": float(min_lines),
    "functions": float(min_functions),
    "branches": float(min_branches),
}
with open(path, encoding="utf-8") as f:
    totals = json.load(f)["data"][0]["totals"]
actual = {name: float(totals[name]["percent"]) for name in mins}
print(
    "PRODUCTION_LIBRARY_COVERAGE "
    + " ".join(f"{name}={actual[name]:.2f}% min={mins[name]:.2f}%" for name in mins)
)
failed = [name for name in mins if actual[name] + 1e-9 < mins[name]]
if failed:
    raise SystemExit("coverage gate failed: " + ", ".join(failed))
print("PRODUCTION_LIBRARY_COVERAGE_PASS")
PYCOV
