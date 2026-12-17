#!/usr/bin/env python3
"""Run a benchmark command N times and report median + spread per metric.

Motivation
----------
A single benchmark run is one sample. `docs/BENCHMARK_RESULTS.md` already
records a case where a single 64-concurrency run suggested a 21.6 ms p99 gap
that five repetitions later showed to be noise. This wrapper makes
"run it N times, report median and spread" the default path so that every
number quoted in docs has a dispersion attached to it.

How it works
------------
Many of the repository's benchmark scripts print one JSON object per line
prefixed with a tag, e.g.

    MMRPC_POOL_BENCH {"case": "pool_call", "p50_ms": 0.25, "p99_ms": 5.0, ...}
    MMRPC_LOOP_BENCH {"io_threads": 2, "events_per_s": 1234567.0, ...}

This wrapper runs the command `--runs` times, collects every line that starts
with `--tag`, groups the objects by `--key` (so multi-case scripts produce one
row per case), and prints a table of

    metric            median        min        max    spread

where `spread` is (max - min) / median, i.e. the relative width of the
observed range. A spread above ~0.10 on a latency or throughput number is a
signal that the workload or host is too noisy for a single-run claim.

Usage
-----
    bench_stats.py --runs 5 --tag MMRPC_POOL_BENCH --key case -- \
        bash scripts/run_mmrpc_pool_bench.sh build-release

    bench_stats.py --runs 3 --tag MMRPC_SOAK_DONE --out soak-stats.json -- \
        bash scripts/run_mmrpc_soak.sh build-release /tmp/soak

Only numeric (int/float) leaf fields are summarized. Nested objects are
flattened with dotted paths (`latency_ms.p99`). Non-numeric fields are kept
as-is from the first run for identification. Metrics whose median is zero
(`failed`, `fd_growth`) have no meaningful relative spread and show `n/a`.

Exit status is non-zero if any run fails, so this can gate a CI job.
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
from pathlib import Path
from typing import Any


_LINE_RE = re.compile(r"^\s*(?P<tag>\S+)\s+(?P<payload>\{.*\})\s*$")


def flatten(obj: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Flatten nested dicts to dotted keys; lists are left as opaque values."""
    flat: dict[str, Any] = {}
    for key, value in obj.items():
        path = f"{prefix}.{key}" if prefix else str(key)
        if isinstance(value, dict):
            flat.update(flatten(value, path))
        else:
            flat[path] = value
    return flat


def extract_tagged_lines(stdout: str, tag: str) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for raw in stdout.splitlines():
        match = _LINE_RE.match(raw)
        if not match or match.group("tag") != tag:
            continue
        try:
            payload = json.loads(match.group("payload"))
        except ValueError:
            continue
        if isinstance(payload, dict):
            found.append(payload)
    return found


def summarize(values: list[float]) -> dict[str, float | None]:
    ordered = sorted(values)
    median = statistics.median(ordered)
    # A zero median means the metric is expected to be zero (failed requests,
    # fd growth). The relative spread is undefined then, and the range is
    # already visible in min/max, so report None instead of a misleading inf.
    spread = ((ordered[-1] - ordered[0]) / abs(median)) if median else None
    result: dict[str, float | None] = {
        "median": median,
        "min": ordered[0],
        "max": ordered[-1],
        "spread": spread,
    }
    if len(ordered) >= 2:
        result["stdev"] = statistics.pstdev(ordered)
        # Median absolute deviation: robust dispersion that is not distorted by
        # a single outlier run, which is exactly the failure mode we are trying
        # to expose in the first place.
        result["mad"] = statistics.median([abs(v - median) for v in ordered])
    return result


def aggregate(runs: list[dict[str, Any]], key: str | None) -> dict[str, Any]:
    """Group runs by `key` and summarize every numeric leaf per group.

    When `key` is None every run lands in a single group named "all".
    """
    groups: dict[str, list[dict[str, Any]]] = {}
    for run in runs:
        flat = flatten(run)
        group_name = str(flat[key]) if key else "all"
        groups.setdefault(group_name, []).append(flat)

    report: dict[str, Any] = {}
    for group_name, members in groups.items():
        metric_names = [name for name, value in members[0].items()
                        if isinstance(value, (int, float)) and not isinstance(value, bool)]
        group_report: dict[str, Any] = {"runs": len(members), "metrics": {}}
        for name in metric_names:
            series = [float(m[name]) for m in members if isinstance(m.get(name), (int, float))]
            if len(series) != len(members):
                # Metric missing in some runs: not comparable, skip rather than
                # summarize a partial series.
                continue
            group_report["metrics"][name] = summarize(series)
        # Keep non-numeric identifying fields from the first run.
        group_report["labels"] = {name: value for name, value in members[0].items()
                                  if not isinstance(value, (int, float))}
        report[group_name] = group_report
    return report


def render(report: dict[str, Any]) -> str:
    lines: list[str] = []
    for group_name, group in report.items():
        runs = group["runs"]
        lines.append(f"== {group_name}  ({runs} runs) ==")
        lines.append(f"{'metric':<32}{'median':>14}{'min':>14}{'max':>14}{'spread':>9}")
        for name, stats in group["metrics"].items():
            spread = stats["spread"]
            if spread is None:
                spread_text, flag = "     n/a", ""
            else:
                spread_text = f"{spread:>9.1%}"
                flag = "  !" if spread > 0.10 else ""
            lines.append(
                f"{name:<32}{stats['median']:>14.2f}{stats['min']:>14.2f}"
                f"{stats['max']:>14.2f}{spread_text}{flag}"
            )
        lines.append("")
    lines.append(
        "spread = (max - min) / median. '!' marks metrics whose observed range "
        "exceeds 10% of the median: too noisy for a single-run claim."
    )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--runs", type=int, default=5, help="number of repetitions (default 5)")
    parser.add_argument("--tag", required=True,
                        help="line prefix to collect, e.g. GATEWAY_BASELINE")
    parser.add_argument("--key", default=None,
                        help="JSON field that identifies a case; one table row per value")
    parser.add_argument("--out", type=Path, default=None,
                        help="write the full aggregated report as JSON to this path")
    parser.add_argument("--per-run-stdout", type=Path, default=None,
                        help="directory to save each run's raw stdout (for debugging)")
    parser.add_argument("command", nargs=argparse.REMAINDER,
                        help="benchmark command after '--'")
    args = parser.parse_args()

    command = args.command
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        parser.error("a command is required after '--'")
    if args.runs < 1:
        parser.error("--runs must be >= 1")

    if args.per_run_stdout:
        args.per_run_stdout.mkdir(parents=True, exist_ok=True)

    collected: list[dict[str, Any]] = []
    per_run_counts: list[int] = []
    for index in range(args.runs):
        print(f"[bench_stats] run {index + 1}/{args.runs}: {' '.join(command)}",
              file=sys.stderr)
        proc = subprocess.run(command, capture_output=True, text=True)
        if args.per_run_stdout:
            (args.per_run_stdout / f"run{index + 1}.stdout").write_text(proc.stdout,
                                                                      encoding="utf-8")
            (args.per_run_stdout / f"run{index + 1}.stderr").write_text(proc.stderr,
                                                                      encoding="utf-8")
        if proc.returncode != 0:
            print(f"[bench_stats] run {index + 1} failed with exit code {proc.returncode}",
                  file=sys.stderr)
            sys.stderr.write(proc.stderr[-4000:])
            return proc.returncode or 1
        tagged = extract_tagged_lines(proc.stdout, args.tag)
        if not tagged:
            print(f"[bench_stats] run {index + 1} produced no '{args.tag}' lines",
                  file=sys.stderr)
            return 2
        collected.extend(tagged)
        per_run_counts.append(len(tagged))

    # Every run must produce the same number of tagged objects, otherwise the
    # grouping below would silently mix different cases across runs.
    if len(set(per_run_counts)) != 1:
        print(f"[bench_stats] inconsistent tagged-object counts across runs: {per_run_counts}",
              file=sys.stderr)
        return 2

    if args.key and any(args.key not in run for run in collected):
        print(f"[bench_stats] --key '{args.key}' is missing from at least one tagged object",
              file=sys.stderr)
        return 2

    report = aggregate(collected, args.key)
    print(render(report))
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps({
            "tag": args.tag,
            "key": args.key,
            "runs": args.runs,
            "command": command,
            "report": report,
            "raw_runs": collected,
        }, indent=2), encoding="utf-8")
        print(f"[bench_stats] wrote {args.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
