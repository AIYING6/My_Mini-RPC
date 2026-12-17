#!/usr/bin/env python3
"""Merge per-arm bench_stats reports and print the scalability sweep summary.

Used by scripts/run_mmrpc_loop_bench.sh. Usage:
    merge_loop_bench.py OUT_DIR IO_THREADS...
"""
import json
import pathlib
import sys


def main() -> int:
    if len(sys.argv) < 3:
        print("usage: merge_loop_bench.py OUT_DIR IO_THREADS...", file=sys.stderr)
        return 2
    out = pathlib.Path(sys.argv[1])
    merged = {}
    for threads in sys.argv[2:]:
        path = out / f"io-{threads}.json"
        if not path.exists():
            print(f"missing {path}", file=sys.stderr)
            return 2
        merged[threads] = json.loads(path.read_text(encoding="utf-8"))["report"]
    (out / "summary.json").write_text(json.dumps(merged, indent=2), encoding="utf-8")

    arms = sorted(merged, key=int)
    base = merged[arms[0]][arms[0]]["metrics"]["throughput_rps"]["median"]
    print(f"{'io_threads':>10} {'median rps':>14} {'vs base':>9} {'p50 ms':>8} "
          f"{'p99 ms':>8} {'spread':>8}")
    for key in arms:
        metrics = merged[key][key]["metrics"]
        median = metrics["throughput_rps"]["median"]
        spread = metrics["throughput_rps"]["spread"]
        spread_text = f"{spread:.1%}" if spread is not None else "n/a"
        print(f"{key:>10} {median:>14,.0f} {median / base:>8.2f}x "
              f"{metrics['p50_ms']['median']:>8.2f} {metrics['p99_ms']['median']:>8.2f} "
              f"{spread_text:>8}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
