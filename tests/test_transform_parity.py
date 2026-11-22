"""Value/error transforms and matching match the pinned Effect v4 (PARITY_PLAN P03 S1).

examples/parity/transform_reference.ts runs each scenario on the vendored Effect and prints its
outcome, cause reasons in order, and which handler ran with what. This file builds the same
causes in Python and compares. The scenarios pin the parts that differ from recovery:

- map_error maps every Fail in place (causeMap), even beside a Die; it is not catch_all.
- tap_error taps the first Fail even beside a Die (findError, not findRecoverableError).
- Match arms are isolated: a failure or raise in one arm never runs the other.
- ignore, flip, or_die and the match family gate on findRecoverableError: a Die elects every
  non-Done Fail and wins; a pure interrupt passes through.

The reference needs Bun; without it this module fails rather than skips.
"""

import asyncio
import json
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal, Never

import pytest

from peffect import MaxOpsBeforeYield, fork, never, provide, run, run_exit, succeed
from peffect.cause import Cause, DefectError, Die, Done, Fail, Interrupt, Reason, is_done
from peffect.core import (
    AnyEffect,
    Effect,
    Exit,
    Failure,
    Success,
    WithFiber,
    fail,
    suspend,
    sync,
    uninterruptible,
)
from peffect.fiber import MixedScheduler, run_fork

PARITY = Path(__file__).resolve().parents[1] / "examples/parity"

type Source = list[Reason[Any]] | Literal["ok"]
type Scenario = Callable[[list[str]], AnyEffect]
type ArmOutcome = Literal["succeed", "fail", "raise"]


def label(value: object) -> str:
    if value is None:
        return "void"
    if is_done(value):
        return f"Done:{value.value}"
    if isinstance(value, BaseException):
        return f"raised:{value}"
    return str(value)


def reasons(cause: Cause[Any]) -> list[str]:
    def one(r: Reason[Any]) -> str:
        if isinstance(r, Fail):
            return f"Fail({label(r.error)})"
        return f"Die({label(r.defect)})" if isinstance(r, Die) else "Interrupt"

    return [one(r) for r in cause.reasons]


def source(rs: Source) -> Effect[Any, Any, Never]:
    return succeed("v") if rs == "ok" else Failure(Cause(tuple(rs)))


def raise_() -> Any:
    raise RuntimeError("raised")


def note(calls: list[str], arm: str, x: object) -> None:
    calls.append(f"{arm}:{label(x)}")


def note_cause(calls: list[str], arm: str, cause: Cause[Any]) -> None:
    calls.append(f"{arm}:{'+'.join(reasons(cause))}")


def map_error(rs: Source) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def f(e: object) -> str:
            note(calls, "f", e)
            return f"m({label(e)})"

        return source(rs).map_error(f)

    return make


def map_both(rs: Source, success_raises: bool = False) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def on_failure(e: object) -> str:
            note(calls, "failure", e)
            return f"m({label(e)})"

        def on_success(a: object) -> str:
            note(calls, "success", a)
            return raise_() if success_raises else f"s({label(a)})"

        return source(rs).map_both(on_failure=on_failure, on_success=on_success)

    return make


def tap_error(rs: Source, tap_fails: bool = False) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def f(e: object) -> Effect[None, str, Never]:
            note(calls, "tap", e)
            return fail("T") if tap_fails else succeed(None)

        return source(rs).tap_error(f)

    return make


def tap_cause(rs: Source, tap_fails: bool = False) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def f(c: Cause[Any]) -> Effect[None, str, Never]:
            note_cause(calls, "tap", c)
            return fail("T") if tap_fails else succeed(None)

        return source(rs).tap_cause(f)

    return make


Raises = Literal["none", "success", "failure"]


def match(rs: Source, raises: Raises = "none") -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def on_failure(e: object) -> str:
            note(calls, "failure", e)
            return raise_() if raises == "failure" else f"f({label(e)})"

        def on_success(a: object) -> str:
            note(calls, "success", a)
            return raise_() if raises == "success" else f"s({label(a)})"

        return source(rs).match(on_failure=on_failure, on_success=on_success)

    return make


def match_cause(rs: Source, raises: Raises = "none") -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def on_failure(c: Cause[Any]) -> str:
            note_cause(calls, "failure", c)
            return raise_() if raises == "failure" else f"f({'+'.join(reasons(c))})"

        def on_success(a: object) -> str:
            note(calls, "success", a)
            return raise_() if raises == "success" else f"s({label(a)})"

        return source(rs).match_cause(on_failure=on_failure, on_success=on_success)

    return make


def arm(outcome: ArmOutcome, value: str, error: str) -> Effect[str, str, Never]:
    if outcome == "raise":
        return raise_()
    return succeed(value) if outcome == "succeed" else fail(error)


def match_effect(
    rs: Source, on_s: ArmOutcome = "succeed", on_f: ArmOutcome = "succeed"
) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def on_failure(e: object) -> Effect[str, str, Never]:
            note(calls, "failure", e)
            return arm(on_f, f"f({label(e)})", "E2")

        def on_success(a: object) -> Effect[str, str, Never]:
            note(calls, "success", a)
            return arm(on_s, f"s({label(a)})", "E3")

        return source(rs).match_effect(on_failure=on_failure, on_success=on_success)

    return make


def match_cause_effect(
    rs: Source, on_s: ArmOutcome = "succeed", on_f: ArmOutcome = "succeed"
) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def on_failure(c: Cause[Any]) -> Effect[str, str, Never]:
            note_cause(calls, "failure", c)
            return arm(on_f, f"f({'+'.join(reasons(c))})", "E2")

        def on_success(a: object) -> Effect[str, str, Never]:
            note(calls, "success", a)
            return arm(on_s, f"s({label(a)})", "E3")

        return source(rs).match_cause_effect(on_failure=on_failure, on_success=on_success)

    return make


def or_else_succeed(rs: Source) -> Scenario:
    def make(calls: list[str]) -> AnyEffect:
        def f(e: object) -> str:
            note(calls, "f", e)
            return f"r({label(e)})"

        return source(rs).or_else_succeed(f)

    return make


def plain(f: Callable[[Effect[Any, Any, Never]], AnyEffect]) -> Callable[[Source], Scenario]:
    return lambda rs: lambda _calls: f(source(rs))


as_void = plain(lambda e: e.as_void())
flip = plain(lambda e: e.flip())
or_die = plain(lambda e: e.or_die())
ignore = plain(lambda e: e.ignore())

E1, E2 = Fail("E1"), Fail("E2")
BOOM = Die("boom")
DONE7 = Fail(Done(7))
INTERRUPT = Interrupt()

SCENARIOS: dict[str, Scenario] = {
    "as_void_ok": as_void("ok"),
    "as_void_fail": as_void([E1]),
    "map_error_ok": map_error("ok"),
    "map_error_two_fails": map_error([E1, E2]),
    "map_error_fail_die": map_error([E1, BOOM]),
    "map_error_done_fail": map_error([DONE7, E1]),
    "map_error_interrupt_fail": map_error([INTERRUPT, E1]),
    "map_error_die_only": map_error([BOOM]),
    "map_both_ok": map_both("ok"),
    "map_both_fail_die": map_both([E1, BOOM]),
    "map_both_success_raises": map_both("ok", True),
    "flip_ok": flip("ok"),
    "flip_fail": flip([E1, E2]),
    "flip_fail_die": flip([E1, BOOM]),
    "flip_interrupt_only": flip([INTERRUPT]),
    "or_die_fail": or_die([E1]),
    "or_die_two_fails": or_die([E1, E2]),
    "or_die_interrupt_fail": or_die([INTERRUPT, E1]),
    "or_die_fail_die": or_die([E1, BOOM]),
    "or_die_done_die": or_die([DONE7, BOOM]),
    "or_die_done_only": or_die([DONE7]),
    "or_else_succeed_fail": or_else_succeed([E1, E2]),
    "or_else_succeed_fail_die": or_else_succeed([E1, BOOM]),
    "or_else_succeed_interrupt_only": or_else_succeed([INTERRUPT]),
    "ignore_ok": ignore("ok"),
    "ignore_fail": ignore([E1]),
    "ignore_interrupt_fail": ignore([INTERRUPT, E1]),
    "ignore_fail_die": ignore([E1, BOOM]),
    "ignore_interrupt_only": ignore([INTERRUPT]),
    "tap_error_fail": tap_error([E1, E2]),
    "tap_error_die_fail": tap_error([BOOM, E1]),
    "tap_error_interrupt_only": tap_error([INTERRUPT]),
    "tap_error_tap_fails": tap_error([E1, BOOM], True),
    "tap_error_ok": tap_error("ok"),
    "tap_cause_fail_die": tap_cause([E1, BOOM]),
    "tap_cause_interrupt_only": tap_cause([INTERRUPT]),
    "tap_cause_tap_fails": tap_cause([DONE7, E1], True),
    "match_ok": match("ok"),
    "match_fail": match([E1, E2]),
    "match_fail_die": match([E1, BOOM]),
    "match_interrupt_fail": match([INTERRUPT, E1]),
    "match_success_raises": match("ok", "success"),
    "match_failure_raises": match([E1], "failure"),
    "match_cause_fail_die": match_cause([E1, BOOM]),
    "match_cause_done_interrupt": match_cause([DONE7, INTERRUPT]),
    "match_cause_success_raises": match_cause("ok", "success"),
    "match_cause_failure_raises": match_cause([E1, BOOM], "failure"),
    "match_effect_ok": match_effect("ok"),
    "match_effect_success_fails": match_effect("ok", "fail"),
    "match_effect_success_raises": match_effect("ok", "raise"),
    "match_effect_failure_fails": match_effect([E1], "succeed", "fail"),
    "match_effect_failure_raises": match_effect([E1], "succeed", "raise"),
    "match_effect_fail_die": match_effect([E1, BOOM]),
    "match_effect_interrupt_fail": match_effect([INTERRUPT, E1]),
    "match_cause_effect_success_fails": match_cause_effect("ok", "fail"),
    "match_cause_effect_success_raises": match_cause_effect("ok", "raise"),
    "match_cause_effect_failure_fails": match_cause_effect([E1, BOOM], "succeed", "fail"),
    "match_cause_effect_failure_raises": match_cause_effect([DONE7, E1], "succeed", "raise"),
    "match_cause_effect_interrupt_only": match_cause_effect([INTERRUPT]),
    "match_cause_effect_die_done": match_cause_effect([BOOM, DONE7]),
}


def observe(scenario: Scenario) -> dict[str, object]:
    calls: list[str] = []
    exit_ = asyncio.run(run_exit(scenario(calls)))
    outcome: dict[str, object] = (
        {"success": label(exit_.value)}
        if isinstance(exit_, Success)
        else {"failure": reasons(exit_.cause)}
    )
    return {"outcome": outcome, "calls": calls}


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the transform reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "transform_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    parsed: dict[str, object] = json.loads(done.stdout)
    return parsed


def test_reference_and_python_cover_the_same_scenarios(vendor: dict[str, object]):
    assert list(vendor) == list(SCENARIOS)


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_transform_matches_the_pinned_vendor(vendor: dict[str, object], name: str):
    assert observe(SCENARIOS[name]) == vendor[name]


@pytest.mark.parametrize("rs", [[BOOM], [INTERRUPT]], ids=["die_only", "pure_interrupt"])
def test_map_error_passes_a_cause_without_fails_through_as_the_same_object(
    rs: list[Reason[Any]],
):
    cause = Cause(tuple(rs))
    exit_ = asyncio.run(run_exit(Failure(cause).map_error(str)))
    assert isinstance(exit_, Failure)
    assert exit_.cause is cause


def test_or_die_keeps_a_non_exception_payload_and_run_raises_defect_error():
    exit_ = asyncio.run(run_exit(fail("E1").or_die()))
    assert isinstance(exit_, Failure)
    assert exit_.cause.reasons == (Die("E1"),)
    with pytest.raises(DefectError) as raised:
        asyncio.run(run(fail("E1").or_die()))
    assert raised.value.defect == "E1"


def test_or_die_keeps_an_exception_payload_as_the_same_object():
    error = ValueError("bad")
    exit_ = asyncio.run(run_exit(fail(error).or_die()))
    assert isinstance(exit_, Failure)
    assert exit_.cause.defects == [error]
    assert exit_.cause.defects[0] is error


@pytest.mark.parametrize("method", ["match_effect", "match_cause_effect"])
def test_an_interrupted_fiber_skips_both_match_arms(method: str):
    calls: list[str] = []

    def on_failure(x: object) -> Effect[str, Never, Never]:
        calls.append("failure")
        return succeed("f")

    def on_success(x: object) -> Effect[str, Never, Never]:
        calls.append("success")
        return succeed("s")

    async def main() -> Exit[str, Never]:
        matched = getattr(never, method)(on_failure=on_failure, on_success=on_success)
        fiber = await run(fork(matched))
        await asyncio.sleep(0)
        await run(fiber.interrupt())
        return await run(fiber.await_())

    exit_ = asyncio.run(main())
    assert calls == []
    assert isinstance(exit_, Failure)
    assert exit_.cause.is_interrupted_only


# -- interruption window between the source's outcome and the match arm -------------------------
#
# examples/parity/match_window_reference.ts and `sweep` below run the same scenarios with
# MaxOpsBeforeYield=1 under a manual dispatcher, and for every k interrupt the fiber from outside
# before the k-th queued step. A run is observed as (events, exit): "src" when the source's work
# ran, "arm:s:…"/"arm:f:…" when an arm was called, "INT" where the external interrupt landed,
# "self-INT" when the source interrupted its own fiber. Step numbers are not compared (the two
# runtimes count operations differently); the set of observations each sweep reaches is.
#
# Exit-terminated sources (the source's last step hands an Exit back to the run loop): both
# runtimes reach the same observations, including ("src", "INT") -> interrupt-only: the source's
# work ran, no arm was called, its outcome was dropped for the interrupt. Upstream reaches that
# because exitSucceed/exitFailCause pop the Match frame one loop iteration after suspend returns
# them (internal/core.ts:581-588, internal/effect.ts:686-702). Python reaches it at two loop tops
# (before ExitFrame pops and before the arm's OnSuccess pops); the second duplicates the first's
# observation here, which shows equal observation sets, not equal step structure.
#
# Values computed in a step reach the next continuation in that step on both runtimes: Sync's
# thunk (getCont, internal/effect.ts:1033-1042), pure arms of match/match_cause, map, tap's return
# and exit_ (succeedWith, :762-768). So no interrupt lands between a sync source and its
# continuation, or after a pure arm ran. That holds until the inline budget: every 32nd succeedWith
# hop returns to the loop, so map.inline_chain.{n} pins, for each counter alignment, where that
# loop top falls; some offsets do open a window between the source and the arm.
#
# Equal observation sets do not establish equivalence in every context (other combinators, other
# schedulers, nested masks); they pin these scenarios.

MAX_K = 64
MAX_STEPS = 256

type Observation = tuple[tuple[str, ...], str]
type WindowMake = Callable[[list[str]], AnyEffect]
type Variant = Literal["match", "match_cause", "match_effect", "match_cause_effect"]

VARIANTS: tuple[Variant, ...] = ("match", "match_cause", "match_effect", "match_cause_effect")


def exit_label(exit_: Exit[Any, Any]) -> str:
    if isinstance(exit_, Success):
        return f"success:{label(exit_.value)}"
    return f"failure:{'+'.join(reasons(exit_.cause))}"


def terminal(events: list[str], eff: AnyEffect) -> AnyEffect:
    def thunk() -> AnyEffect:
        events.append("src")
        return eff

    return suspend(thunk)


def sync_ok(events: list[str]) -> AnyEffect:
    def thunk() -> str:
        events.append("src")
        return "v"

    return sync(thunk)


def self_interrupt(events: list[str]) -> AnyEffect:
    def body(fiber: Any) -> AnyEffect:
        def thunk() -> AnyEffect:
            events.append("self-INT")
            fiber.interrupt_unsafe()
            events.append("src")
            return succeed("v")

        return suspend(thunk)

    return WithFiber(body)


WINDOW_SOURCES: dict[str, Callable[[list[str]], AnyEffect]] = {
    "ok": lambda ev: terminal(ev, succeed("v")),
    "fail": lambda ev: terminal(ev, fail("E1")),
    "fail_die": lambda ev: terminal(ev, Failure(Cause((Fail("E1"), Die("d"))))),
    "pure_interrupt": lambda ev: terminal(ev, Failure(Cause((Interrupt(),)))),
    "masked_ok": lambda ev: uninterruptible(terminal(ev, succeed("v"))),
    "self_interrupt": self_interrupt,
    "sync_ok": sync_ok,
    "masked_sync_ok": lambda ev: uninterruptible(sync_ok(ev)),
}


def matched(variant: Variant, src: AnyEffect, events: list[str], raises: bool) -> AnyEffect:
    def on_success(a: object) -> str:
        events.append(f"arm:s:{label(a)}")
        if raises:
            raise RuntimeError("boom")
        return f"s({label(a)})"

    def on_error(e: object) -> str:
        events.append(f"arm:f:{label(e)}")
        return "f"

    def on_cause(c: Cause[Any]) -> str:
        events.append(f"arm:f:{'+'.join(reasons(c))}")
        return "f"

    if variant == "match":
        return src.match(on_failure=on_error, on_success=on_success)
    if variant == "match_cause":
        return src.match_cause(on_failure=on_cause, on_success=on_success)
    if variant == "match_effect":
        return src.match_effect(
            on_failure=lambda e: succeed(on_error(e)), on_success=lambda a: succeed(on_success(a))
        )
    return src.match_cause_effect(
        on_failure=lambda c: succeed(on_cause(c)), on_success=lambda a: succeed(on_success(a))
    )


def flat_mapped(src: AnyEffect, events: list[str]) -> AnyEffect:
    def k(a: object) -> AnyEffect:
        events.append(f"arm:s:{label(a)}")
        return succeed(f"s({label(a)})")

    return src.flat_map(k)


def window_scenarios() -> dict[str, WindowMake]:
    out: dict[str, WindowMake] = {}
    for variant in VARIANTS:
        for name, make_source in WINDOW_SOURCES.items():
            out[f"{variant}.{name}"] = lambda ev, v=variant, s=make_source: matched(
                v, s(ev), ev, False
            )
        out[f"{variant}.success_arm_raises"] = lambda ev, v=variant: matched(
            v, WINDOW_SOURCES["ok"](ev), ev, True
        )
    for name in ("ok", "sync_ok"):
        out[f"flat_map.{name}"] = lambda ev, s=WINDOW_SOURCES[name]: flat_mapped(s(ev), ev)
    for name in ("ok", "sync_ok"):
        out[f"map.{name}"] = lambda ev, s=WINDOW_SOURCES[name]: s(ev).map(map_arm(ev))
        out[f"map_both.{name}"] = lambda ev, s=WINDOW_SOURCES[name]: (
            s(ev).map_both(on_failure=lambda e: e, on_success=map_arm(ev)).map(map_arm(ev))
        )
        out[f"tap.{name}"] = lambda ev, s=WINDOW_SOURCES[name]: (
            s(ev).tap(lambda _: sync(lambda: ev.append("tap"))).map(map_arm(ev))
        )
    for n in range(INLINE_STEPS):
        out[f"map.inline_chain.{n}"] = lambda ev, n=n: inline_chain(ev, n)
    return out


def map_arm(events: list[str]) -> Callable[[object], str]:
    def arm(a: object) -> str:
        events.append(f"arm:s:{label(a)}")
        return f"s({label(a)})"

    return arm


INLINE_STEPS = 32


def inline_chain(events: list[str], n: int) -> AnyEffect:
    eff = sync_ok(events)
    for _ in range(n):
        eff = eff.map(lambda a: a)
    return eff.map(map_arm(events))


WINDOW_SCENARIOS = window_scenarios()


def sweep(make: WindowMake) -> list[Observation]:
    """Interrupt before the k-th queued step for k = 0, 1, … until a run ends uninterrupted."""
    runs: list[Observation] = []
    for k in range(MAX_K):
        events: list[str] = []
        pending: list[Callable[[], None]] = []

        def capture(task: Callable[[], None], pending: list[Callable[[], None]] = pending):
            pending.append(task)
            return lambda: None

        program = provide(MaxOpsBeforeYield.context(1))(make(events))
        fiber = run_fork(program, scheduler=MixedScheduler("async", capture))
        step, injected = 0, False
        while fiber.exit is None:
            if step == k:
                events.append("INT")
                injected = True
                fiber.interrupt_unsafe()
            elif pending:
                pending.pop(0)()
            else:
                pytest.fail(f"stalled at k={k}")
            step += 1
            assert step <= MAX_STEPS, f"no exit within {MAX_STEPS} steps at k={k}"
        runs.append((tuple(events), exit_label(fiber.exit)))
        if not injected:
            return runs
    pytest.fail(f"sweep did not reach an uninterrupted run within {MAX_K}")


@pytest.fixture(scope="module")
def vendor_window() -> dict[str, set[Observation]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the window reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "match_window_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    parsed: dict[str, list[dict[str, Any]]] = json.loads(done.stdout)
    return {
        name: {(tuple(run_["events"]), str(run_["exit"])) for run_ in runs}
        for name, runs in parsed.items()
    }


def python_window(name: str) -> tuple[list[Observation], set[Observation]]:
    async def main() -> list[Observation]:
        return sweep(WINDOW_SCENARIOS[name])  # run_fork needs a running loop for its fibers

    runs = asyncio.run(main())
    return runs, set(runs)


EXIT_TERMINATED = ("ok", "fail", "fail_die", "pure_interrupt", "masked_ok", "success_arm_raises")


def test_window_reference_and_python_cover_the_same_scenarios(
    vendor_window: dict[str, set[Observation]],
):
    assert list(vendor_window) == list(WINDOW_SCENARIOS)


@pytest.mark.parametrize("name", list(WINDOW_SCENARIOS))
def test_window_sweep_is_not_vacuous(vendor_window: dict[str, set[Observation]], name: str):
    """Each sweep ends in an uninterrupted run, interrupts before the source, and reaches the
    source on both runtimes; Exit-terminated sources also reach an interrupt after the source."""
    runs, observed = python_window(name)
    baseline_events, _ = runs[-1]
    assert "INT" not in baseline_events
    assert "src" in baseline_events
    for seen in (observed, vendor_window[name]):
        assert (("INT",), "failure:Interrupt") in seen
        assert any("src" in events and "INT" not in events for events, _ in seen)
        if name.rsplit(".", 1)[-1] in EXIT_TERMINATED:
            assert any(events[-2:] == ("src", "INT") for events, _ in seen), seen


@pytest.mark.parametrize("name", list(WINDOW_SCENARIOS))
def test_window_observations_match_the_pinned_vendor(
    vendor_window: dict[str, set[Observation]], name: str
):
    _, observed = python_window(name)
    assert observed == vendor_window[name]


def source_window(observed: set[Observation]) -> bool:
    """An interrupt landed after the sync source ran and before the arm saw its value."""
    return any(events[-2:] == ("src", "INT") for events, _ in observed)


def test_sync_delivery_window_opens_only_at_the_inline_budget(
    vendor_window: dict[str, set[Observation]],
):
    """Inline delivery is not loss-free at every alignment: the 32nd hop returns to the loop.
    Both runtimes agree on which offsets open the window, and it is neither none nor all."""
    names = [f"map.inline_chain.{n}" for n in range(INLINE_STEPS)]
    vendor_open = [n for n in names if source_window(vendor_window[n])]
    python_open = [n for n in names if source_window(python_window(n)[1])]
    assert python_open == vendor_open
    assert 0 < len(vendor_open) < INLINE_STEPS
    for name in ("map.sync_ok", "flat_map.sync_ok", "match.sync_ok", "match_effect.sync_ok"):
        assert not source_window(vendor_window[name]), name
    # tap's function runs as an effect returned to the loop (andThenCont), so it has a loop top
    assert source_window(vendor_window["tap.sync_ok"])
