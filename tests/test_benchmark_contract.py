"""The benchmark harness refuses numbers it cannot vouch for.

Each test feeds the harness a measurement that must not produce a timing or a verdict (a wrong
result, a hang, a changed source, peffect loaded from the wrong checkout, noisy or too few runs)
and checks that it is rejected. One test runs every real workload once at tiny scale with its
checks on, so a workload whose checks fail on the current library fails here first.
"""

import copy
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from benchmarks import harness
from benchmarks.harness import (
    HARNESS_ROOT,
    HarnessError,
    Json,
    baseline_record,
    check_comparable,
    compare,
    fingerprint,
    measure_workload,
    run_one,
    spawn_run,
    verdict,
)
from benchmarks.workloads import Outcome, Workload, map_chain, suite
from peffect import never, run

TINY = ["--scale", "tiny", "--warmup", "0", "--repetitions", "1", "--only", "cache_hits"]


def runs(*values: float) -> harness.Spread:
    return harness.spread(values)


def first_workload() -> Workload:
    return suite("tiny")[0]


def test_every_workload_runs_with_its_checks_at_tiny_scale():
    record = run_one(HARNESS_ROOT, "tiny", [], warmup=0, repetitions=1, timeout=30)
    assert set(record["workloads"]) == {w.name for w in suite("tiny")}
    for name, result in record["workloads"].items():
        assert result["primary"] > 0, name
        assert result["memory"]["peak_bytes"] > 0, name
    assert record["workloads"]["http_latency"]["latency"]["samples"] == 6


# -- a repetition that did the wrong work, or no work, has no timing -------------------------------


async def test_wrong_counts_produce_no_timing():
    wrong = replace(first_workload(), repetition=map_chain(5))  # does 5 steps, 50 expected
    with pytest.raises(HarnessError, match="counts"):
        await measure_workload(wrong, warmup=0, repetitions=1, timeout=5)


async def test_a_hung_repetition_fails_within_its_timeout():
    async def hang() -> Outcome:
        return await run(never)

    with pytest.raises(HarnessError, match="exceeded"):
        await measure_workload(
            replace(first_workload(), repetition=hang), warmup=0, repetitions=1, timeout=0.05
        )


def test_a_source_change_during_the_run_invalidates_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    (tmp_path / "measured.py").write_text("x = 1\n")
    monkeypatch.setattr(harness, "HARNESS_ROOT", tmp_path)
    monkeypatch.setattr(harness, "HARNESS_FILES", ("measured.py",))

    async def edits_source() -> Outcome:
        (tmp_path / "measured.py").write_text("x = 2\n")
        return Outcome(1, {"steps": 50})

    edited = replace(first_workload(), repetition=edits_source)

    def only_edited(_scale: str) -> list[Workload]:
        return [edited]

    monkeypatch.setattr(harness, "suite", only_edited)
    with pytest.raises(HarnessError, match="changed during the run"):
        run_one(HARNESS_ROOT, "tiny", [], warmup=0, repetitions=1, timeout=5)


def test_fingerprint_covers_untracked_files_but_not_generated_baselines(tmp_path: Path):
    (tmp_path / "benchmarks" / "baselines").mkdir(parents=True)
    (tmp_path / "benchmarks" / "a.py").write_text("a = 1\n")
    before = fingerprint(tmp_path, ["benchmarks"])
    (tmp_path / "benchmarks" / "baselines" / "p00.json").write_text("{}")
    assert fingerprint(tmp_path, ["benchmarks"]) == before
    (tmp_path / "benchmarks" / "new_untracked.py").write_text("b = 2\n")
    assert fingerprint(tmp_path, ["benchmarks"]) != before


# -- each side measures its own checkout -----------------------------------------------------------


def test_each_side_runs_the_peffect_of_its_own_checkout(tmp_path: Path):
    """A copied checkout with one changed byte must be the one loaded and fingerprinted, even
    though the venv's editable install points at this repository."""
    other = tmp_path / "other"
    shutil.copytree(
        HARNESS_ROOT / "src" / "peffect",
        other / "src" / "peffect",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    with (other / "src" / "peffect" / "__init__.py").open("a") as init:
        init.write("# benchmark routing probe\n")
    here = spawn_run(HARNESS_ROOT, tmp_path / "here.json", TINY)
    there = spawn_run(other, tmp_path / "there.json", TINY)
    assert Path(here["peffect_file"]).is_relative_to(HARNESS_ROOT / "src")
    assert Path(there["peffect_file"]).is_relative_to(other.resolve() / "src")
    assert here["library"]["sha256"] != there["library"]["sha256"]
    assert here["harness"]["sha256"] == there["harness"]["sha256"]
    check_comparable([here, there])


def test_a_run_refuses_a_checkout_it_did_not_load(tmp_path: Path):
    shutil.copytree(HARNESS_ROOT / "src" / "peffect", tmp_path / "src" / "peffect")
    with pytest.raises(HarnessError, match="loaded from"):
        run_one(tmp_path, "tiny", ["cache_hits"], warmup=0, repetitions=1, timeout=5)
    with pytest.raises(HarnessError, match="no src/peffect"):
        spawn_run(tmp_path / "missing", tmp_path / "x.json", TINY)


def test_runs_with_different_config_or_dependencies_are_not_compared(tmp_path: Path):
    record: Json = spawn_run(HARNESS_ROOT, tmp_path / "a.json", TINY)
    for key, change in [
        ("config", {**record["config"], "warmup": 1}),
        ("dependencies", {**record["dependencies"], "sha256": "other"}),
        ("harness", {**record["harness"], "sha256": "other"}),
    ]:
        altered = json.loads(json.dumps(record))
        altered[key] = change
        with pytest.raises(HarnessError, match=key):
            check_comparable([record, altered])


# -- verdicts never turn noise or a slowdown into acceptance ---------------------------------------


def test_separated_slowdown_beyond_tolerance_is_slower():
    before, after = runs(100, 101, 102, 101, 100), runs(110, 111, 112, 110, 111)
    assert verdict(before, after, tolerance=0.03)[0] == "SLOWER"


def test_separated_slowdown_inside_tolerance_still_needs_review():
    before, after = runs(100, 101, 100, 101, 100), runs(102, 102, 103, 102, 103)
    assert verdict(before, after, tolerance=0.05)[0] == "SLOWER_WITHIN_NOISE"


def test_noisy_runs_are_inconclusive_instead_of_widening_tolerance():
    before = runs(100, 101, 100, 101, 100)
    after = runs(100, 140, 125, 160, 130)  # a large slowdown hidden in 60% spread
    result, why = verdict(before, after, tolerance=0.05)
    assert result == "INCONCLUSIVE" and "spread" in why


def test_too_few_runs_or_a_noisy_baseline_cannot_conclude():
    steady = runs(100, 101, 100, 101, 100)
    assert verdict(runs(100, 101, 100), steady, tolerance=0.05)[0] == "INCONCLUSIVE"
    assert verdict(steady, steady, tolerance=None)[0] == "INCONCLUSIVE"
    assert harness.proposed_tolerance(harness.MAX_STABLE_SPREAD * 2) is None


def test_overlapping_runs_within_tolerance_show_no_measurable_difference():
    before, after = runs(100, 102, 101, 100, 102), runs(101, 100, 102, 101, 103)
    assert verdict(before, after, tolerance=0.03)[0] == "NO_MEASURABLE_DIFFERENCE"


def test_an_unaccepted_baseline_never_lets_a_comparison_pass():
    """Proposed tolerances come from a baseline nobody has reviewed (it may have run under
    load); identical before/after runs still may not exit 0 until a person accepts it."""
    record = run_one(HARNESS_ROOT, "tiny", ["cache_hits"], warmup=0, repetitions=1, timeout=5)
    runs5 = [record] * 5
    baseline = baseline_record(runs5)
    assert baseline["status"] == "provisional"
    provisional = compare(runs5, runs5, baseline)
    assert provisional["workloads"]["cache_hits"]["verdict"] == "NO_MEASURABLE_DIFFERENCE"
    assert provisional["exit_code"] == 3
    assert compare(runs5, runs5, {**baseline, "status": "accepted"})["exit_code"] == 0


# -- saved evidence is re-checked before it can feed a verdict (CLI, as a reviewer runs it) -------


def _cli(*args: str) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(HARNESS_ROOT / "src"), str(HARNESS_ROOT)]),
    }
    return subprocess.run(
        [sys.executable, "-m", "benchmarks", *args],
        cwd=HARNESS_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )


@pytest.fixture(scope="module")
def saved_record() -> Json:
    record = run_one(
        HARNESS_ROOT, "tiny", ["cache_hits", "queue_latency"], warmup=0, repetitions=2, timeout=10
    )
    return json.loads(json.dumps(record))


type Edit = Callable[[Json], None]


def _saved_comparison(
    tmp_path: Path, record: Json, edit_after: Edit | None = None, edit_baseline: Edit | None = None
) -> subprocess.CompletedProcess[str]:
    """Five identical runs a side, one after-run edited, against an *accepted* baseline: without
    the edit, this comparison is the one case that exits 0."""
    for i in range(5):
        after = copy.deepcopy(record)
        if edit_after and i == 2:
            edit_after(after)
        (tmp_path / f"before-{i:02d}.json").write_text(json.dumps(record))
        (tmp_path / f"after-{i:02d}.json").write_text(json.dumps(after))
    baseline = copy.deepcopy({**baseline_record([record] * 5), "status": "accepted"})
    if edit_baseline:
        edit_baseline(baseline)
    (tmp_path / "baseline.json").write_text(json.dumps(baseline))
    return _cli("compare", str(tmp_path), "--baseline", str(tmp_path / "baseline.json"))


def _hits(record: Json) -> Json:
    return record["workloads"]["cache_hits"]


def _queue(record: Json) -> Json:
    return record["workloads"]["queue_latency"]


def test_intact_saved_evidence_against_an_accepted_baseline_passes(
    tmp_path: Path, saved_record: Json
):
    done = _saved_comparison(tmp_path, saved_record)
    assert done.returncode == 0, done.stderr
    assert "NO_MEASURABLE_DIFFERENCE" in done.stdout


def test_signed_retained_memory_is_legitimate_evidence(tmp_path: Path, saved_record: Json):
    """Retained-after-GC is end minus start of the traced window; freeing earlier allocations
    makes it negative, and that is a measurement, not corruption."""

    def freed(record: Json) -> None:
        _hits(record)["memory"]["retained_bytes_after_gc"] = -4096

    assert _saved_comparison(tmp_path, saved_record, freed).returncode == 0


def _set(path: Callable[[Json], Json], key: str, value: object) -> Edit:
    def edit(record: Json) -> None:
        path(record)[key] = value

    return edit


def _delete(path: Callable[[Json], Json], *keys: str) -> Edit:
    def edit(record: Json) -> None:
        for key in keys:
            del path(record)[key]

    return edit


def _doubled_primary(record: Json) -> None:
    _hits(record)["primary"] *= 2


def _zero_timings(record: Json) -> None:
    hits = _hits(record)
    hits["elapsed_ns"] = [0 for _ in hits["elapsed_ns"]]
    hits["ns_per_op"] = [0.0 for _ in hits["ns_per_op"]]
    hits["amortized_ns_per_op"] = hits["primary"] = 0.0


def _one_count_short(record: Json) -> None:
    counts = _hits(record)["counts"][0]
    key = next(iter(counts))
    counts[key] -= 1


def _dropped_sample(record: Json) -> None:
    _queue(record)["latency"]["samples_ns"].pop()


def _faster_p50(record: Json) -> None:
    queue = _queue(record)
    queue["latency"]["p50_ns"] = queue["primary"] = queue["primary"] / 2


def _root(record: Json) -> Json:
    return record


def _workloads(record: Json) -> Json:
    return record["workloads"]


def _baseline_hits(baseline: Json) -> Json:
    return baseline["workloads"]["cache_hits"]


def _baseline_run_nan(baseline: Json) -> None:
    baseline["workloads"]["cache_hits"]["primary"]["runs"][0] = float("nan")


INVALID_RUNS: list[tuple[str, Edit]] = [
    ("primary NaN", _set(_hits, "primary", float("nan"))),
    ("primary Infinity", _set(_hits, "primary", float("inf"))),
    ("raw timings removed", _delete(_hits, "elapsed_ns", "ns_per_op")),
    ("primary not derived from raw timings", _doubled_primary),
    ("zero timings", _zero_timings),
    ("a repetition did less work", _one_count_short),
    ("a latency sample missing", _dropped_sample),
    ("p50 not derived from samples", _faster_p50),
    ("workload evidence missing", _delete(_workloads, "queue_latency")),
    ("runtime settings missing", _delete(_root, "runtime")),
    ("NaN in a field no check reads", _set(lambda r: r["environment"], "cpus", float("nan"))),
]

INVALID_BASELINES: list[tuple[str, Edit]] = [
    ("tolerance wider than its spread", _set(_baseline_hits, "proposed_tolerance", 0.5)),
    ("baseline run NaN", _baseline_run_nan),
    ("baseline workload missing", _delete(lambda b: b["workloads"], "cache_hits")),
    ("unknown status", _set(_root, "status", "acceptd")),
]


@pytest.mark.parametrize(("case", "edit"), INVALID_RUNS, ids=[c for c, _ in INVALID_RUNS])
def test_corrupt_saved_runs_are_invalid_evidence(
    tmp_path: Path, saved_record: Json, case: str, edit: Edit
):
    done = _saved_comparison(tmp_path, saved_record, edit_after=edit)
    assert done.returncode == 2, (case, done.stdout, done.stderr[-500:])
    assert "invalid evidence" in done.stderr, done.stderr[-500:]


@pytest.mark.parametrize(("case", "edit"), INVALID_BASELINES, ids=[c for c, _ in INVALID_BASELINES])
def test_a_corrupt_baseline_cannot_supply_tolerances(
    tmp_path: Path, saved_record: Json, case: str, edit: Edit
):
    done = _saved_comparison(tmp_path, saved_record, edit_baseline=edit)
    assert done.returncode == 2, (case, done.stdout, done.stderr[-500:])
    assert "invalid evidence" in done.stderr, done.stderr[-500:]


# -- runtime settings that change speed are part of what must match --------------------------------


def test_runs_under_different_effective_runtime_settings_are_not_compared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv("PYTHONASYNCIODEBUG", raising=False)
    plain = spawn_run(HARNESS_ROOT, tmp_path / "plain.json", TINY)
    monkeypatch.setenv("PYTHONASYNCIODEBUG", "0")  # nonempty, so Python turns debug *on*
    debug = spawn_run(HARNESS_ROOT, tmp_path / "debug.json", TINY)
    assert plain["runtime"]["asyncio_loop"]["debug"] is False
    assert debug["runtime"]["asyncio_loop"]["debug"] is True
    assert debug["runtime"]["env"]["PYTHONASYNCIODEBUG"] == "0"
    with pytest.raises(HarnessError, match="runtime"):
        check_comparable([plain, debug])


@pytest.mark.parametrize("path", [("asyncio_loop", "debug"), ("env",), ("sys_flags",)])
def test_missing_runtime_settings_on_both_sides_cannot_pass(
    tmp_path: Path, saved_record: Json, path: tuple[str, ...]
):
    record = copy.deepcopy(saved_record)
    parent = record["runtime"]
    for key in path[:-1]:
        parent = parent[key]
    del parent[path[-1]]
    # Write every record and baseline with the same omission, bypassing baseline generation.
    baseline = {**baseline_record([saved_record] * 5), "status": "accepted"}
    baseline["runtime"] = copy.deepcopy(record["runtime"])
    for side in ("before", "after"):
        for i in range(5):
            (tmp_path / f"{side}-{i:02d}.json").write_text(json.dumps(record))
    (tmp_path / "baseline.json").write_text(json.dumps(baseline))
    done = _cli("compare", str(tmp_path), "--baseline", str(tmp_path / "baseline.json"))
    assert done.returncode == 2, done.stdout + done.stderr
    assert "invalid evidence" in done.stderr


@pytest.mark.parametrize("missing_name", [True, False])
def test_malformed_baseline_workloads_report_invalid_evidence(
    tmp_path: Path, saved_record: Json, missing_name: bool
):
    def corrupt(baseline: Json) -> None:
        if missing_name:
            del baseline["config"]["workloads"][0]["name"]
        else:
            baseline["config"]["workloads"] = None

    done = _saved_comparison(tmp_path, saved_record, edit_baseline=corrupt)
    assert done.returncode == 2, done.stdout + done.stderr
    assert "invalid evidence" in done.stderr
