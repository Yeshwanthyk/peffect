"""peffect benchmark runner. See benchmarks/README.md.

  uv run python -m benchmarks run [--runs 5] [--source CHECKOUT] [--write-baseline PATH]
  uv run python -m benchmarks alternate --before CHECKOUT --after CHECKOUT [--rounds 5]
  uv run python -m benchmarks compare DIR [--baseline PATH]
  uv run python -m benchmarks profile WORKLOAD          (cProfile; never a reported number)

Evidence goes to $PEFFECT_BENCH/<UTC time>-<pid>/ (default ${TMPDIR:-/tmp}/peffect-bench).
compare/alternate exit 0 only when every workload is NO_MEASURABLE_DIFFERENCE or FASTER;
1 on SLOWER; 2 when the runs are not comparable; 3 when anything is inconclusive, a
slowdown within noise needs review, or the baseline's status is not "accepted".
"""

from __future__ import annotations

import argparse
import asyncio
import cProfile
import json
import os
import pstats
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from pathlib import Path
from typing import cast, get_args

from benchmarks.harness import (
    HARNESS_ROOT,
    HarnessError,
    Json,
    baseline_record,
    compare,
    load_json,
    load_record,
    run_one,
    spawn_run,
    summarize,
)
from benchmarks.workloads import Scale, suite

DEFAULT_BASELINE = HARNESS_ROOT / "benchmarks" / "baselines" / "p00-baseline.json"


def _evidence_dir(out: str | None) -> Path:
    if out:
        path = Path(out)
    else:
        base = Path(
            os.environ.get("PEFFECT_BENCH") or Path(tempfile.gettempdir()) / "peffect-bench"
        )
        path = base / f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{os.getpid()}"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _measure_args(ns: argparse.Namespace) -> list[str]:
    args = ["--scale", ns.scale, "--warmup", str(ns.warmup), "--repetitions", str(ns.repetitions)]
    args += ["--timeout", str(ns.timeout)]
    return [*args, "--only", ns.only] if ns.only else args


def _uptime() -> str:
    try:
        return subprocess.run(["uptime"], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unavailable"


def _table(summary: Json) -> str:
    lines = [f"{'workload':28} {'metric':16} {'median':>12} {'min':>12} {'max':>12} {'spread':>7}"]
    for category in ("success", "intended-failure"):
        lines.append(f"-- {category}")
        for name, row in summary.items():
            if row["category"] != category:
                continue
            p = row["primary"]
            lines.append(
                f"{name:28} {row['metric']:16} {p['median']:12.1f} {p['min']:12.1f}"
                f" {p['max']:12.1f} {p['spread']:7.1%}"
            )
    return "\n".join(lines)


def _compare_table(result: Json) -> str:
    lines = [f"{'workload':28} {'before':>12} {'after':>12} {'verdict':26} why"]
    for category in ("success", "intended-failure"):
        lines.append(f"-- {category}")
        for name, row in result["workloads"].items():
            if row["category"] == category:
                lines.append(
                    f"{name:28} {row['before']['median']:12.1f} {row['after']['median']:12.1f}"
                    f" {row['verdict']:26} {row['why']}"
                )
    return "\n".join(lines)


def _write(path: Path, data: Json) -> None:
    path.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")


def cmd_run_one(ns: argparse.Namespace) -> int:
    only = [w for w in ns.only.split(",") if w] if ns.only else []
    record = run_one(Path(ns.source), ns.scale, only, ns.warmup, ns.repetitions, ns.timeout)
    _write(Path(ns.output), record)
    return 0


def cmd_run(ns: argparse.Namespace) -> int:
    out = _evidence_dir(ns.out)
    load = {"before": _uptime()}
    records = [
        spawn_run(Path(ns.source), out / f"run-{i:02d}.json", _measure_args(ns))
        for i in range(ns.runs)
    ]
    load["after"] = _uptime()
    baseline = {**baseline_record(records), "uptime": load}
    _write(out / "baseline.json", baseline)
    print(_table(baseline["workloads"]))
    print(f"load: {load['before']}  ->  {load['after']}")
    if ns.write_baseline:
        _write(Path(ns.write_baseline), baseline)
        print(f"baseline: {ns.write_baseline}")
    print(f"evidence: {out}")
    return 0


def _compare_and_report(before: Sequence[Json], after: Sequence[Json], ns: argparse.Namespace,
                        out: Path) -> int:  # fmt: skip
    baseline = load_json(Path(ns.baseline))
    result = compare(before, after, baseline)
    _write(out / "compare.json", result)
    print(_compare_table(result))
    if result["baseline_status"] != "accepted":
        print(f"baseline status {result['baseline_status']!r}: tolerances are proposals; exit >= 3")
    print(f"before library {result['before_library']['sha256'][:12]}"
          f"  after library {result['after_library']['sha256'][:12]}")  # fmt: skip
    print(f"evidence: {out}")
    return result["exit_code"]


def cmd_alternate(ns: argparse.Namespace) -> int:
    out = _evidence_dir(ns.out)
    before: list[Json] = []
    after: list[Json] = []
    uptime = [_uptime()]
    for i in range(ns.rounds):  # A, B, A, B: drift and warm caches hit both sides alike
        before.append(spawn_run(Path(ns.before), out / f"before-{i:02d}.json", _measure_args(ns)))
        after.append(spawn_run(Path(ns.after), out / f"after-{i:02d}.json", _measure_args(ns)))
    uptime.append(_uptime())
    print(f"load: {uptime[0]}  ->  {uptime[1]}")
    return _compare_and_report(before, after, ns, out)


def cmd_compare(ns: argparse.Namespace) -> int:
    out = Path(ns.dir)
    before = [load_record(p) for p in sorted(out.glob("before-*.json"))]
    after = [load_record(p) for p in sorted(out.glob("after-*.json"))]
    return _compare_and_report(before, after, ns, out)


def cmd_summarize(ns: argparse.Namespace) -> int:
    records = [load_record(Path(p)) for p in ns.files]
    print(_table(summarize(records)))
    return 0


def cmd_profile(ns: argparse.Namespace) -> int:
    (workload,) = [w for w in suite(ns.scale) if w.name == ns.workload]
    profiler = cProfile.Profile()
    profiler.enable()
    outcome = asyncio.run(workload.repetition())
    profiler.disable()
    print(f"{workload.name}: counts {outcome.counts} (profiled; time not reportable)")
    pstats.Stats(profiler).sort_stats(ns.sort).print_stats(ns.top)
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m benchmarks")
    sub = parser.add_subparsers(dest="command", required=True)

    def measured(p: argparse.ArgumentParser) -> None:
        p.add_argument("--scale", choices=get_args(Scale.__value__), default="default")
        p.add_argument("--warmup", type=int, default=2)
        p.add_argument("--repetitions", type=int, default=5)
        p.add_argument("--timeout", type=float, default=60.0, help="seconds per repetition")
        p.add_argument("--only", default="", help="comma-separated workload names")

    one = sub.add_parser("run-one", help="one run in this process (used by run/alternate)")
    one.add_argument("--source", default=str(HARNESS_ROOT))
    one.add_argument("--output", required=True)
    measured(one)
    one.set_defaults(fn=cmd_run_one)

    run = sub.add_parser("run", help="N runs of one checkout, each in a fresh process")
    run.add_argument("--source", default=str(HARNESS_ROOT))
    run.add_argument("--runs", type=int, default=5)
    run.add_argument("--out")
    run.add_argument("--write-baseline", help="also write the compact baseline here")
    measured(run)
    run.set_defaults(fn=cmd_run)

    alt = sub.add_parser("alternate", help="before/after runs, alternated, then compare")
    alt.add_argument("--before", required=True)
    alt.add_argument("--after", required=True)
    alt.add_argument("--rounds", type=int, default=5)
    alt.add_argument("--out")
    alt.add_argument("--baseline", default=str(DEFAULT_BASELINE))
    measured(alt)
    alt.set_defaults(fn=cmd_alternate)

    cmp_ = sub.add_parser("compare", help="compare before-*.json and after-*.json in DIR")
    cmp_.add_argument("dir")
    cmp_.add_argument("--baseline", default=str(DEFAULT_BASELINE))
    cmp_.set_defaults(fn=cmd_compare)

    summ = sub.add_parser("summarize", help="table for run-one JSON files")
    summ.add_argument("files", nargs="+")
    summ.set_defaults(fn=cmd_summarize)

    prof = sub.add_parser("profile", help="cProfile one repetition of one workload")
    prof.add_argument("workload")
    prof.add_argument("--scale", choices=get_args(Scale.__value__), default="default")
    prof.add_argument("--sort", default="tottime")
    prof.add_argument("--top", type=int, default=20)
    prof.set_defaults(fn=cmd_profile)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    ns = _parser().parse_args(argv)
    try:
        return cast(int, ns.fn(ns))
    except HarnessError as error:
        print(error if "invalid evidence" in str(error) else f"invalid measurement: {error}",
              file=sys.stderr)  # fmt: skip
        return 2


if __name__ == "__main__":
    sys.exit(main())
