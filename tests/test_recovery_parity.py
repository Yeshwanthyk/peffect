"""Typed-error recovery on mixed causes matches the pinned Effect v4 (PARITY_PLAN P01).

examples/parity/recovery_reference.ts runs each scenario on the vendored Effect and prints its
outcome, cause reasons in order, handler calls and attempt counts. This file builds the same
causes in Python and compares. Upstream (internal/effect.ts:184-200 findRecoverableError, used
by catch_ and catchIf/catchTag): a Die blocks recovery and elects every non-Done Fail to a Die;
otherwise the first Fail goes to the handler, and an Interrupt does not block it.

The reference needs Bun; without it this module fails rather than skips.
"""

import asyncio
import json
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from peffect import catch_all, catch_tag, run_exit, succeed, suspend
from peffect.cause import Cause, Die, Done, Fail, Interrupt, Reason, is_done
from peffect.core import AnyEffect, Effect, Failure, Success
from peffect.retry import retry

PARITY = Path(__file__).resolve().parents[1] / "examples/parity"


@dataclass(frozen=True)
class A:
    pass


@dataclass(frozen=True)
class B:
    pass


def label(value: object) -> str:
    if is_done(value):
        return f"Done:{value.value}"
    if isinstance(value, A | B):
        return type(value).__name__
    return str(value)


def reasons(cause: Cause[Any]) -> list[str]:
    def one(r: Reason[Any]) -> str:
        if isinstance(r, Fail):
            return f"Fail({label(r.error)})"
        return f"Die({label(r.defect)})" if isinstance(r, Die) else "Interrupt"

    return [one(r) for r in cause.reasons]


@dataclass
class Run:
    effect: AnyEffect
    calls: list[str]
    attempts: list[int] | None = None


def recover_with(calls: list[str]) -> Callable[[Any], Effect[str, Any, Any]]:
    def handler(e: object) -> Effect[str, Any, Any]:
        calls.append(label(e))
        return succeed(f"recovered:{label(e)}")

    return handler


def failing(*rs: Reason[Any]) -> AnyEffect:
    return Failure(Cause(rs))


def via_catch(rs: list[Reason[Any]], pipeable: bool) -> Run:
    calls: list[str] = []
    source: Effect[Any, Any, Any] = failing(*rs)
    if pipeable:
        return Run(source.pipe(catch_all(recover_with(calls))), calls)
    return Run(source.catch_all(recover_with(calls)), calls)


def via_catch_tag(rs: list[Reason[Any]]) -> Run:
    calls: list[str] = []
    source: Effect[Any, Any, Any] = failing(*rs)
    return Run(source.pipe(catch_tag(A, recover_with(calls))), calls)


def via_retry(rs: list[Reason[Any]]) -> Run:
    attempts = [0]

    def attempt() -> AnyEffect:
        attempts[0] += 1
        return failing(*rs)

    return Run(retry(suspend(attempt), times=2), [], attempts)


E1, E2, BOOM = "E1", "E2", "boom"
DONE7 = Fail(Done(7))


def die() -> Die:
    return Die(BOOM)


SCENARIOS: dict[str, Callable[[], Run]] = {
    "catch_fail_die": lambda: via_catch([Fail(E1), die()], False),
    "catch_fail_die_pipeable": lambda: via_catch([Fail(E1), die()], True),
    "catch_done_fail_die": lambda: via_catch([DONE7, Fail(E1), die()], False),
    "catch_die_fail": lambda: via_catch([die(), Fail(E1), Fail(E2)], False),
    "catch_die_only": lambda: via_catch([die()], False),
    "catch_fail_interrupt": lambda: via_catch([Interrupt(), Fail(E1)], False),
    "catch_pure_interrupt": lambda: via_catch([Interrupt()], False),
    "catch_first_of_two": lambda: via_catch([Fail(E1), Fail(E2)], True),
    "catch_done_only": lambda: via_catch([DONE7], False),
    "catch_interrupt_die_fail": lambda: via_catch([Interrupt(), die(), Fail(E1)], False),
    "tag_match_first": lambda: via_catch_tag([Fail(A()), Fail(B())]),
    "tag_no_match_first": lambda: via_catch_tag([Fail(B()), Fail(A())]),
    "tag_fail_die": lambda: via_catch_tag([Fail(A()), die()]),
    "tag_fail_interrupt": lambda: via_catch_tag([Interrupt(), Fail(A())]),
    "retry_fail_die": lambda: via_retry([Fail(E1), die()]),
    "retry_fail": lambda: via_retry([Fail(E1)]),
}


def observe(run: Run) -> dict[str, object]:
    exit_ = asyncio.run(run_exit(run.effect))
    outcome: dict[str, object] = (
        {"success": str(exit_.value)}
        if isinstance(exit_, Success)
        else {"failure": reasons(exit_.cause)}
    )
    result: dict[str, object] = {"outcome": outcome, "calls": run.calls}
    if run.attempts is not None:
        result["attempts"] = run.attempts[0]
    return result


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the recovery reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "recovery_reference.ts"],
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
def test_recovery_matches_the_pinned_vendor(vendor: dict[str, object], name: str):
    assert observe(SCENARIOS[name]()) == vendor[name]


def passes_through(recover: Callable[[AnyEffect, list[str]], AnyEffect], rs: list[Reason[Any]]):
    cause = Cause(tuple(rs))
    calls: list[str] = []
    exit_ = asyncio.run(run_exit(recover(Failure(cause), calls)))
    assert calls == []
    assert isinstance(exit_, Failure)
    assert exit_.cause is cause


def catch_all_with(source: AnyEffect, calls: list[str]) -> AnyEffect:
    return source.catch_all(recover_with(calls))


def catch_tag_a_with(source: AnyEffect, calls: list[str]) -> AnyEffect:
    return source.pipe(catch_tag(A, recover_with(calls)))


@pytest.mark.parametrize("rs", [[die()], [Interrupt()]], ids=["die_only", "pure_interrupt"])
def test_catch_all_passes_an_unrecoverable_cause_through_as_the_same_object(
    rs: list[Reason[Any]],
):
    passes_through(catch_all_with, rs)


@pytest.mark.parametrize(
    "rs",
    [[die()], [Interrupt()], [Fail(B()), Fail(A())]],
    ids=["die_only", "pure_interrupt", "first_fail_unmatched"],
)
def test_catch_tag_passes_an_unmatched_cause_through_as_the_same_object(rs: list[Reason[Any]]):
    passes_through(catch_tag_a_with, rs)
