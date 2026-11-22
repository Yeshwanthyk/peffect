"""Measure workloads in one process, fingerprint what ran, and compare runs without guessing.

One *run* is one fresh process (``run-one``) that, for every workload: runs ``warmup`` checked
repetitions, then ``repetitions`` timed and checked ones, then one more under tracemalloc for
memory only (its time is never reported). A run is valid only if every repetition passed its
checks, the loaded ``peffect`` came from the requested checkout, and no measured source changed
between the start and the end of the run.

Comparison is between runs of the same harness, workload config, Python and installed
dependencies. Its verdict uses only the run-level medians: see ``verdict``.
"""

from __future__ import annotations

import asyncio
import gc
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import time
import tracemalloc
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from typing import Any, Literal

from benchmarks.workloads import CheckFailed, Outcome, Scale, Workload, suite

HARNESS_ROOT = Path(__file__).resolve().parent.parent
# What the harness measures with: its own code and the example it drives end to end.
HARNESS_FILES = ("benchmarks", "examples/http_worker.py", "examples/http_worker_server.py")
# What is measured: the library and the dependency pins it ships with.
LIBRARY_FILES = ("src/peffect", "pyproject.toml", "uv.lock")
# Generated output never feeds a fingerprint, so recording a baseline cannot change one.
EXCLUDED_DIRS = frozenset({"__pycache__", "baselines", "results"})
MIN_RUNS = 5
# Record format. Bump when what a run records changes; older evidence is then rejected, never
# filled in.
SCHEMA = 2
# Largest run-to-run spread, (max - min) / median of run medians, at which a comparison may
# conclude anything. Grounded in the P00 baseline (README "Noise policy"); a noisier side or
# baseline makes the verdict INCONCLUSIVE instead of widening the tolerance.
MAX_STABLE_SPREAD = 0.10

type Json = dict[str, Any]
type Verdict = Literal[
    "SLOWER", "SLOWER_WITHIN_NOISE", "INCONCLUSIVE", "NO_MEASURABLE_DIFFERENCE", "FASTER"
]


class HarnessError(Exception):
    """The measurement is invalid: wrong routing, failed checks, changed sources, bad evidence."""


# -- fingerprints and environment ------------------------------------------------------------------


def _files(root: Path, entries: Iterable[str]) -> list[Path]:
    found: list[Path] = []
    for entry in entries:
        path = root / entry
        if path.is_file():
            found.append(path)
        elif path.is_dir():
            for child in sorted(path.rglob("*")):
                parts = child.relative_to(root).parts
                if child.is_file() and not EXCLUDED_DIRS.intersection(parts):
                    found.append(child)
    return sorted(found)


def fingerprint(root: Path, entries: Iterable[str]) -> Json:
    """sha256 over (relative path, content) of every file, tracked or not."""
    digest = hashlib.sha256()
    files = _files(root, entries)
    for path in files:
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return {"root": str(root), "files": len(files), "sha256": digest.hexdigest()}


def _git(root: Path, *args: str) -> str | None:
    try:
        done = subprocess.run(
            ["git", "-C", str(root), *args], capture_output=True, text=True, check=True
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return done.stdout


def git_state(root: Path) -> Json:
    """Descriptive only: the fingerprint, not HEAD, identifies the measured source."""
    head = _git(root, "rev-parse", "HEAD")
    status = _git(root, "status", "--porcelain", "--untracked-files=all")
    return {
        "head": head.strip() if head else None,
        "dirty_paths": None if status is None else len(status.splitlines()),
        "status_sha256": None if status is None else hashlib.sha256(status.encode()).hexdigest(),
    }


def dependencies() -> Json:
    pins = sorted(
        f"{d.metadata['Name'].lower()}=={d.version}"
        for d in metadata.distributions()
        if d.metadata["Name"] and d.metadata["Name"].lower() != "peffect"
    )
    return {"sha256": hashlib.sha256("\n".join(pins).encode()).hexdigest(), "pins": pins}


def _sysctl(name: str) -> str | None:
    try:
        return subprocess.run(
            ["sysctl", "-n", name], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def environment() -> Json:
    return {
        "python": sys.version,
        "implementation": platform.python_implementation(),
        "executable": sys.executable,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": _sysctl("machdep.cpu.brand_string") or platform.processor(),
        "hw_model": _sysctl("hw.model"),
        "cpus": os.cpu_count(),
    }


# Environment variables that change how fast Python or asyncio runs. Recorded raw, as
# provenance; the effective settings below are what the comparison relies on (for example a
# nonempty PYTHONASYNCIODEBUG, even "0", turns asyncio debug on).
PERF_ENV = (
    "PYTHONASYNCIODEBUG",
    "PYTHONDEVMODE",
    "PYTHONOPTIMIZE",
    "PYTHONDEBUG",
    "PYTHONMALLOC",
    "PYTHONMALLOCSTATS",
    "PYTHONTRACEMALLOC",
    "PYTHONPROFILEIMPORTTIME",
    "PYTHONPERFSUPPORT",
    "PYTHONNODEBUGRANGES",
    "PYTHONHASHSEED",
    "PYTHONINTMAXSTRDIGITS",
    "PYTHONWARNINGS",
    "PYTHON_GIL",
    "PYTHON_JIT",
    "COVERAGE_PROCESS_START",
)


async def _loop_settings() -> Json:
    loop = asyncio.get_running_loop()
    return {"debug": loop.get_debug(), "slow_callback_duration": loop.slow_callback_duration}


def runtime() -> Json:
    """Effective interpreter and event-loop settings of this process, as workloads see them."""
    return {
        # Workloads call asyncio.run with its defaults, so a default loop shows what they get.
        "asyncio_loop": asyncio.run(_loop_settings()),
        "sys_flags": {name: getattr(sys.flags, name) for name in sys.flags.__match_args__},
        "gc": {
            "enabled": gc.isenabled(),
            "thresholds": list(gc.get_threshold()),
            "debug": gc.get_debug(),
        },
        "tracemalloc_tracing": tracemalloc.is_tracing(),
        "trace_hook": sys.gettrace() is not None,
        "profile_hook": sys.getprofile() is not None,
        "stack_trampoline": sys.is_stack_trampoline_active(),
        "switch_interval_s": sys.getswitchinterval(),
        "env": {name: os.environ.get(name) for name in PERF_ENV},
    }


# -- one run ---------------------------------------------------------------------------------------


def _percentile(values: Sequence[int], q: float) -> float:
    ordered = sorted(values)
    return float(ordered[min(len(ordered) - 1, int(q * len(ordered)))])


async def measure_workload(
    workload: Workload, warmup: int, repetitions: int, timeout: float
) -> Json:
    """Run one workload; raise HarnessError if any repetition fails a check or times out."""

    async def once() -> Outcome:
        try:
            outcome = await asyncio.wait_for(workload.repetition(), timeout)
        except TimeoutError as error:
            raise HarnessError(f"{workload.name}: repetition exceeded {timeout}s") from error
        except CheckFailed as error:
            raise HarnessError(f"{workload.name}: {error}") from error
        if outcome.counts != dict(workload.expected):
            raise HarnessError(
                f"{workload.name}: counts {outcome.counts} != expected {dict(workload.expected)}"
            )
        return outcome

    load_before = list(os.getloadavg())
    for _ in range(warmup):
        await once()
    elapsed: list[int] = []
    counts: list[dict[str, int]] = []
    samples: list[int] = []
    for _ in range(repetitions):
        outcome = await once()
        elapsed.append(outcome.elapsed_ns)
        counts.append(outcome.counts)
        samples.extend(outcome.samples_ns)
    load_after = list(os.getloadavg())
    # Memory: a separate repetition under tracemalloc; its (slowed) time is discarded.
    gc.collect()
    tracemalloc.start()
    start_bytes = tracemalloc.get_traced_memory()[0]
    await once()
    gc.collect()
    retained, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    per_op = [e / workload.ops for e in elapsed]
    result: Json = {
        "elapsed_ns": elapsed,
        "counts": counts,
        "ns_per_op": per_op,
        "amortized_ns_per_op": statistics.median(per_op),
        "load_before": load_before,
        "load_after": load_after,
        "memory": {
            "peak_bytes": peak - start_bytes,
            "retained_bytes_after_gc": retained - start_bytes,
        },
    }
    if workload.latency:
        if len(samples) != workload.ops * repetitions:
            raise HarnessError(f"{workload.name}: {len(samples)} latency samples")
        result["latency"] = {
            "samples": len(samples),
            "samples_ns": samples,
            "p50_ns": _percentile(samples, 0.50),
            "p95_ns": _percentile(samples, 0.95),
        }
    result["primary"] = (
        result["latency"]["p50_ns"] if workload.latency else result["amortized_ns_per_op"]
    )
    return result


def _check_routing(source: Path) -> str:
    import peffect

    loaded = Path(peffect.__file__).resolve()
    if not loaded.is_relative_to((source / "src" / "peffect").resolve()):
        raise HarnessError(f"peffect loaded from {loaded}, not from {source}/src")
    return str(loaded)


def run_one(
    source: Path,
    scale: Scale,
    only: Sequence[str],
    warmup: int,
    repetitions: int,
    timeout: float,
) -> Json:
    """One run of the selected workloads in this process, as a JSON-ready record."""
    source = source.resolve()
    peffect_file = _check_routing(source)
    workloads = [w for w in suite(scale) if not only or w.name in only]
    if only and {w.name for w in workloads} != set(only):
        raise HarnessError(f"unknown workloads: {sorted(set(only) - {w.name for w in workloads})}")
    library, harness = fingerprint(source, LIBRARY_FILES), fingerprint(HARNESS_ROOT, HARNESS_FILES)
    settings = runtime()
    started = time.time()
    results = {
        w.name: asyncio.run(measure_workload(w, warmup, repetitions, timeout)) for w in workloads
    }
    if (
        fingerprint(source, LIBRARY_FILES) != library
        or fingerprint(HARNESS_ROOT, HARNESS_FILES) != harness
    ):
        raise HarnessError("measured source changed during the run")
    if runtime() != settings:
        raise HarnessError("runtime settings changed during the run")
    return {
        "schema": SCHEMA,
        "started_unix": started,
        "duration_s": time.time() - started,
        "source": str(source),
        "peffect_file": peffect_file,
        "library": library,
        "library_git": git_state(source),
        "harness": harness,
        "dependencies": dependencies(),
        "environment": environment(),
        "runtime": settings,
        "config": {
            "scale": scale,
            "warmup": warmup,
            "repetitions": repetitions,
            "timeout_s": timeout,
            "workloads": [w.config() for w in workloads],
        },
        "workloads": results,
    }


# -- runs in subprocesses --------------------------------------------------------------------------


def spawn_run(source: Path, output: Path, args: Sequence[str]) -> Json:
    """Run ``run-one`` for ``source`` in a fresh interpreter whose peffect is ``source/src``."""
    source = source.resolve()
    if not (source / "src" / "peffect" / "__init__.py").is_file():
        raise HarnessError(f"{source} has no src/peffect package")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(source / "src"), str(HARNESS_ROOT)])}
    command = [sys.executable, "-m", "benchmarks", "run-one", "--source", str(source)]
    done = subprocess.run(
        [*command, "--output", str(output), *args],
        cwd=HARNESS_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    if done.returncode != 0:
        raise HarnessError(f"run for {source} failed:\n{done.stderr.strip()[-2000:]}")
    return load_record(output)


# -- saved evidence --------------------------------------------------------------------------------


def _reject_constant(name: str) -> float:
    raise HarnessError(f"invalid evidence: non-finite JSON constant {name}")


def load_json(path: Path) -> Json:
    """Read evidence; NaN and Infinity constants, which json accepts by default, are invalid."""
    try:
        data: Any = json.loads(path.read_text(), parse_constant=_reject_constant)
    except HarnessError as error:
        raise HarnessError(f"{error} in {path}") from error
    except (OSError, json.JSONDecodeError) as error:
        raise HarnessError(f"invalid evidence: cannot read {path}: {error}") from error
    if not _is(data, dict):
        raise HarnessError(f"invalid evidence: {path} is not a JSON object")
    return data


def load_record(path: Path) -> Json:
    record = load_json(path)
    validate_record(record, str(path))
    return record


def _is(value: Any, kind: type) -> bool:
    """An exact JSON type check that leaves ``value`` typed Any (no Unknown narrowing)."""
    return type(value) is kind


class _Invalid(Exception):
    """One structural or arithmetic defect in saved evidence; reported as a HarnessError."""


def _number(value: Any, what: str, *, above: float | None = 0.0, integer: bool = False) -> float:
    """A finite JSON number, never a bool, and greater than ``above`` unless that is None."""
    if not (_is(value, int) or (not integer and _is(value, float))):
        raise _Invalid(f"{what} is {value!r}, not {'an integer' if integer else 'a number'}")
    if not math.isfinite(value):
        raise _Invalid(f"{what} is not finite")
    if above is not None and value <= above:
        raise _Invalid(f"{what} is {value}, not above {above}")
    return float(value)


def _items(value: Any, what: str, length: int) -> list[Any]:
    if not _is(value, list) or len(value) != length:
        raise _Invalid(f"{what} must be a list of {length}")
    return value


def _field(parent: Any, key: str, what: str) -> Any:
    if not _is(parent, dict) or key not in parent:
        raise _Invalid(f"{what}.{key} is missing")
    return parent[key]


def _check_runtime(settings: Any) -> None:
    for key in ("tracemalloc_tracing", "trace_hook", "profile_hook", "stack_trampoline"):
        if not _is(_field(settings, key, "runtime"), bool):
            raise _Invalid(f"runtime.{key} must be boolean")
    loop = _field(settings, "asyncio_loop", "runtime")
    if not _is(_field(loop, "debug", "runtime.asyncio_loop"), bool):
        raise _Invalid("runtime.asyncio_loop.debug must be boolean")
    _number(
        _field(loop, "slow_callback_duration", "runtime.asyncio_loop"),
        "runtime.asyncio_loop.slow_callback_duration",
        above=-1,
    )
    flags = _field(settings, "sys_flags", "runtime")
    for key in sys.flags.__match_args__:
        value = _field(flags, key, "runtime.sys_flags")
        if not _is(value, bool if _is(getattr(sys.flags, key), bool) else int):
            raise _Invalid(f"runtime.sys_flags.{key} has the wrong type")
    env = _field(settings, "env", "runtime")
    for key in PERF_ENV:
        value = _field(env, key, "runtime.env")
        if value is not None and not _is(value, str):
            raise _Invalid(f"runtime.env.{key} must be string or null")
    collector = _field(settings, "gc", "runtime")
    if not _is(_field(collector, "enabled", "runtime.gc"), bool):
        raise _Invalid("runtime.gc.enabled must be boolean")
    _number(_field(collector, "debug", "runtime.gc"), "runtime.gc.debug", above=-1, integer=True)
    for value in _items(_field(collector, "thresholds", "runtime.gc"), "runtime.gc.thresholds", 3):
        _number(value, "runtime.gc.thresholds[]", above=-1, integer=True)
    _number(_field(settings, "switch_interval_s", "runtime"), "runtime.switch_interval_s")


def _workload_names(config: Any) -> list[str]:
    workloads = _field(config, "workloads", "config")
    if not _is(workloads, list) or not workloads:
        raise _Invalid("config.workloads must be a nonempty list")
    names: list[str] = []
    for workload in workloads:
        name = _field(workload, "name", "config.workloads[]")
        if not _is(name, str) or not name or name in names:
            raise _Invalid("config.workloads names must be unique nonempty strings")
        names.append(name)
    return names


def _derived(stored: Any, derived: float, what: str) -> None:
    if not math.isclose(_number(stored, what, above=None), derived, rel_tol=1e-9):
        raise _Invalid(f"{what} is {stored}, but the raw evidence gives {derived}")


def _check_result(config: Json, repetitions: int, result: Any, what: str) -> None:
    """Every reported number of one workload must follow from its raw per-repetition evidence."""
    ops = int(_number(_field(config, "ops", what), f"{what} ops", integer=True))
    elapsed = [
        _number(e, f"{what}.elapsed_ns", integer=True)
        for e in _items(_field(result, "elapsed_ns", what), f"{what}.elapsed_ns", repetitions)
    ]
    expected = _field(config, "expected", what)
    for counts in _items(_field(result, "counts", what), f"{what}.counts", repetitions):
        if counts != expected:
            raise _Invalid(f"{what}: a repetition counted {counts}, expected {expected}")
    per_op = [e / ops for e in elapsed]
    for stored, derived in zip(
        _items(_field(result, "ns_per_op", what), f"{what}.ns_per_op", repetitions),
        per_op,
        strict=True,
    ):
        _derived(stored, derived, f"{what}.ns_per_op")
    amortized = statistics.median(per_op)
    _derived(_field(result, "amortized_ns_per_op", what), amortized, f"{what}.amortized_ns_per_op")
    primary = amortized
    if _field(config, "latency", what):
        latency = _field(result, "latency", what)
        samples = [
            int(_number(x, f"{what} latency sample", integer=True))
            for x in _items(
                _field(latency, "samples_ns", what), f"{what}.samples_ns", ops * repetitions
            )
        ]
        _derived(_field(latency, "samples", what), len(samples), f"{what}.latency.samples")
        _derived(_field(latency, "p95_ns", what), _percentile(samples, 0.95), f"{what}.p95_ns")
        primary = _percentile(samples, 0.50)
        _derived(_field(latency, "p50_ns", what), primary, f"{what}.p50_ns")
    _derived(_field(result, "primary", what), primary, f"{what}.primary")
    memory = _field(result, "memory", what)
    _number(_field(memory, "peak_bytes", what), f"{what}.peak_bytes", above=-1, integer=True)
    # end minus start of the traced window: freeing earlier allocations makes it negative
    _number(_field(memory, "retained_bytes_after_gc", what), f"{what}.retained", above=None,
            integer=True)  # fmt: skip
    for key in ("load_before", "load_after"):
        for x in _items(_field(result, key, what), f"{what}.{key}", 3):
            _number(x, f"{what}.{key}", above=None)


def _check_record(record: Any) -> None:
    if _field(record, "schema", "run") != SCHEMA:
        raise _Invalid(f"schema {record['schema']!r}, this harness reads {SCHEMA}; re-run")
    for key in ("library", "harness", "dependencies"):
        if not _is(_field(_field(record, key, "run"), "sha256", key), str):
            raise _Invalid(f"{key}.sha256 is not a string")
    for key in ("source", "peffect_file"):
        if not _is(_field(record, key, "run"), str):
            raise _Invalid(f"{key} is not a string")
    for key in ("environment", "runtime"):
        if not _is(_field(record, key, "run"), dict):
            raise _Invalid(f"{key} is not an object")
    _check_runtime(_field(record, "runtime", "run"))
    config = _field(record, "config", "run")
    repetitions = int(_number(_field(config, "repetitions", "config"), "repetitions", integer=True))
    workloads = _field(config, "workloads", "config")
    if not _is(workloads, list):
        raise _Invalid("config.workloads is not a list")
    names = _workload_names(config)
    results = _field(record, "workloads", "run")
    if not _is(results, dict) or sorted(results) != sorted(names):
        raise _Invalid(f"workload evidence {sorted(results)} does not match config {names}")
    for workload in workloads:
        _check_result(workload, repetitions, results[workload["name"]], workload["name"])


def validate_record(record: Json, where: str) -> None:
    """Refuse a run whose structure or numbers do not follow from its raw evidence."""
    try:
        _check_record(record)
    except _Invalid as error:
        raise HarnessError(f"invalid evidence in {where}: {error}") from error


def validate_baseline(baseline: Json, where: str) -> None:
    """A baseline's tolerances must be what its own stored runs propose; it cannot widen them."""
    try:
        if _field(baseline, "schema", "baseline") != SCHEMA:
            raise _Invalid(f"schema {baseline['schema']!r}, this harness reads {SCHEMA}")
        if _field(baseline, "status", "baseline") not in ("provisional", "accepted"):
            raise _Invalid(f"status {baseline['status']!r} is not provisional or accepted")
        if _field(baseline, "max_stable_spread", "baseline") != MAX_STABLE_SPREAD:
            raise _Invalid("max_stable_spread differs from this harness")
        runs = int(_number(_field(baseline, "runs", "baseline"), "runs", integer=True))
        if runs < MIN_RUNS:
            raise _Invalid(f"{runs} runs, fewer than {MIN_RUNS}")
        _check_runtime(_field(baseline, "runtime", "baseline"))
        names = _workload_names(_field(baseline, "config", "baseline"))
        entries = _field(baseline, "workloads", "baseline")
        if not _is(entries, dict) or sorted(entries) != sorted(names):
            raise _Invalid(f"workloads {sorted(entries)} do not match config {names}")
        for name in names:
            primary = _field(entries[name], "primary", name)
            values = [
                _number(v, f"{name} baseline run")
                for v in _items(_field(primary, "runs", name), f"{name}.primary.runs", runs)
            ]
            derived = spread(values)
            for key, value in derived.as_json().items():
                if key != "runs":
                    _derived(_field(primary, key, name), value, f"{name}.primary.{key}")
            if _field(entries[name], "proposed_tolerance", name) != proposed_tolerance(
                derived.relative
            ):
                raise _Invalid(f"{name}.proposed_tolerance is not what its runs propose")
    except _Invalid as error:
        raise HarnessError(f"invalid evidence in {where}: {error}") from error


# -- summary and comparison ------------------------------------------------------------------------


@dataclass(frozen=True)
class Spread:
    runs: list[float]
    median: float
    low: float
    high: float

    @property
    def relative(self) -> float:
        return (self.high - self.low) / self.median if self.median else float("inf")

    def as_json(self) -> Json:
        return {
            "runs": self.runs,
            "median": self.median,
            "min": self.low,
            "max": self.high,
            "spread": self.relative,
        }


def spread(values: Sequence[float]) -> Spread:
    return Spread(list(values), statistics.median(values), min(values), max(values))


_SAME = ("harness", "dependencies", "config")


def check_comparable(records: Sequence[Json]) -> None:
    """Every record must share harness code, dependencies, workload config, Python, machine."""
    if not records:
        raise HarnessError("no runs")
    for i, record in enumerate(records):
        validate_record(record, f"run {i}")
    first = records[0]
    for record in records[1:]:
        for key in _SAME:
            a, b = first[key], record[key]
            if key == "harness":  # same harness content; its path may differ
                a, b = a["sha256"], b["sha256"]
            if a != b:
                raise HarnessError(f"runs differ in {key}; not comparable")
        for key in ("python", "machine", "cpu_model", "hw_model"):
            if first["environment"].get(key) != record["environment"].get(key):
                raise HarnessError(f"runs differ in environment {key}; not comparable")
        for key in first["runtime"].keys() | record["runtime"].keys():
            if first["runtime"].get(key) != record["runtime"].get(key):
                raise HarnessError(f"runs differ in runtime {key}; not comparable")
    for record in records:
        loaded = Path(record["peffect_file"])
        if not loaded.is_relative_to(Path(record["source"]) / "src" / "peffect"):
            raise HarnessError(f"run of {record['source']} loaded {loaded}")


def side_library(records: Sequence[Json]) -> Json:
    """The one library fingerprint every run of a side measured."""
    hashes = {r["library"]["sha256"] for r in records}
    if len(hashes) != 1:
        raise HarnessError("a side's runs measured different library sources")
    return records[0]["library"]


def summarize(records: Sequence[Json]) -> Json:
    """Per workload: run-level primary metric, its spread, latency p95 and memory medians."""
    check_comparable(records)
    out: Json = {}
    for config in records[0]["config"]["workloads"]:
        name = config["name"]
        results = [r["workloads"][name] for r in records]
        entry: Json = {
            "category": config["category"],
            "unit": config["unit"],
            "ops": config["ops"],
            "metric": "latency p50 ns" if config["latency"] else "amortized ns/op",
            "primary": spread([x["primary"] for x in results]).as_json(),
            "peak_bytes_median": statistics.median(x["memory"]["peak_bytes"] for x in results),
            "retained_bytes_median": statistics.median(
                x["memory"]["retained_bytes_after_gc"] for x in results
            ),
            "load_1m": [x["load_before"][0] for x in results],
        }
        if config["latency"]:
            entry["p95_ns"] = spread([x["latency"]["p95_ns"] for x in results]).as_json()
            entry["samples_per_run"] = results[0]["latency"]["samples"]
        out[name] = entry
    return out


def proposed_tolerance(baseline_spread: float) -> float | None:
    """The baseline's own run-to-run spread, or None when it is too noisy to propose one."""
    return baseline_spread if baseline_spread <= MAX_STABLE_SPREAD else None


def verdict(before: Spread, after: Spread, tolerance: float | None) -> tuple[Verdict, str]:
    """Alternated run medians, both sides. A difference counts only when the two ranges do not
    overlap (with 5 runs a side, the exact rank-sum p is 2/252, about 0.008) and both sides are
    within MAX_STABLE_SPREAD. Nothing here accepts a slowdown: SLOWER and SLOWER_WITHIN_NOISE
    both need a human decision."""
    if len(before.runs) < MIN_RUNS or len(after.runs) < MIN_RUNS:
        return "INCONCLUSIVE", f"fewer than {MIN_RUNS} runs a side"
    if tolerance is None:
        return "INCONCLUSIVE", "baseline spread above MAX_STABLE_SPREAD; re-baseline when quiet"
    noisy = max(before.relative, after.relative)
    if noisy > MAX_STABLE_SPREAD:
        return "INCONCLUSIVE", f"run spread {noisy:.1%} > {MAX_STABLE_SPREAD:.0%}"
    delta = after.median / before.median - 1
    if after.low > before.high:
        if delta > tolerance:
            return "SLOWER", f"{delta:+.1%}, ranges separate, beyond {tolerance:.1%} tolerance"
        return "SLOWER_WITHIN_NOISE", f"{delta:+.1%}, ranges separate, within tolerance"
    if after.high < before.low and -delta > tolerance:
        return "FASTER", f"{delta:+.1%}, ranges separate"
    if abs(delta) <= tolerance:
        return "NO_MEASURABLE_DIFFERENCE", f"{delta:+.1%} within {tolerance:.1%}"
    return "INCONCLUSIVE", f"{delta:+.1%} but ranges overlap"


EXIT_CODES: Mapping[Verdict, int] = {
    "SLOWER": 1,
    "SLOWER_WITHIN_NOISE": 3,
    "INCONCLUSIVE": 3,
    "NO_MEASURABLE_DIFFERENCE": 0,
    "FASTER": 0,
}


def compare(before: Sequence[Json], after: Sequence[Json], baseline: Json) -> Json:
    """Verdict per workload. Raises HarnessError when the two sides are not comparable."""
    check_comparable([*before, *after])
    validate_baseline(baseline, "baseline")
    if baseline.get("runtime") != before[0]["runtime"]:
        raise HarnessError("baseline was recorded under different runtime settings; re-baseline")
    if baseline.get("harness_sha256") != before[0]["harness"]["sha256"]:
        raise HarnessError("baseline was recorded with different harness code; re-baseline")
    if baseline["config"] != before[0]["config"]:
        raise HarnessError("baseline was recorded with a different workload config")
    a, b = summarize(before), summarize(after)
    rows: Json = {}
    for name in a:
        tolerance = baseline["workloads"][name]["proposed_tolerance"]
        result, why = verdict(
            _from_json(a[name]["primary"]), _from_json(b[name]["primary"]), tolerance
        )
        rows[name] = {
            "category": a[name]["category"],
            "metric": a[name]["metric"],
            "before": a[name]["primary"],
            "after": b[name]["primary"],
            "tolerance": tolerance,
            "verdict": result,
            "why": why,
        }
    codes = {EXIT_CODES[r["verdict"]] for r in rows.values()}
    worst = 1 if 1 in codes else max(codes)
    status = baseline["status"]
    if status != "accepted":  # proposed tolerances are not acceptance; nothing passes on them
        worst = max(worst, 3)
    return {
        "baseline_status": status,
        "before_library": side_library(before),
        "after_library": side_library(after),
        "workloads": rows,
        "exit_code": worst,
    }


def _from_json(data: Json) -> Spread:
    return Spread(list(data["runs"]), data["median"], data["min"], data["max"])


def baseline_record(records: Sequence[Json]) -> Json:
    """The compact committed baseline: config, fingerprints, environment, per-run medians."""
    summary = summarize(records)
    for entry in summary.values():
        entry["proposed_tolerance"] = proposed_tolerance(entry["primary"]["spread"])
    first = records[0]
    # Absolute paths stay in the per-run evidence (routing proof), not in the committed file.
    library = {k: v for k, v in side_library(records).items() if k != "root"}
    env = {k: v for k, v in first["environment"].items() if k != "executable"}
    return {
        "schema": SCHEMA,
        # A person changes this to "accepted" after reviewing load and spread; the tool never does.
        "status": "provisional",
        "runs": len(records),
        "max_stable_spread": MAX_STABLE_SPREAD,
        "library": library,
        "library_git": first["library_git"],
        "harness_sha256": first["harness"]["sha256"],
        "dependencies_sha256": first["dependencies"]["sha256"],
        "environment": env,
        "runtime": first["runtime"],
        "config": first["config"],
        "run_started_unix": [r["started_unix"] for r in records],
        "workloads": summary,
    }
