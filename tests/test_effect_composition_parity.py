"""Run filtered recovery through the Python fiber and the pinned Bun reference."""

import json
import shutil
import subprocess
from collections.abc import Callable
from itertools import product
from pathlib import Path
from typing import Never

import pytest

from peffect import catch_tag, die, fail, fail_cause, never, run, run_exit, run_fork, succeed
from peffect.cause import Cause, DefectError, Die, Done, Fail, Interrupt, is_done
from peffect.core import CatchTagCase, Effect, Failure, Success

PARITY = Path(__file__).resolve().parents[1] / "examples" / "parity"


class A: ...


class B: ...


class C: ...


type Err = A | B | C | Done[int]

a, b, c = A(), B(), C()
done = Done(7)
inputs: dict[str, Effect[str, Err, Never]] = {
    "success": succeed("source"),
    "firstA": fail_cause(Cause((Fail(a), Fail(b)))),
    "firstB": fail_cause(Cause((Fail(b), Fail(a)))),
    "firstC": fail_cause(Cause((Fail(c), Fail(a)))),
    "interrupted": fail_cause(Cause((Interrupt(),))),
    "mixedInterrupt": fail_cause(Cause((Interrupt(), Fail(a)))),
    "done": fail(done),
    "elected": fail_cause(Cause((Fail(done), Fail(a), Interrupt(), Die("boom")))),
}
operations = ("if", "tag", "tags")
suffixes = ("plain", "fallback", "arm_fail", "arm_throw", "predicate_throw")
scenarios = [
    (operation, input_, suffix)
    for operation, input_, suffix in product(operations, inputs, suffixes)
    if operation == "if" or suffix != "predicate_throw"
]


def label(value: object) -> str:
    if is_done(value):
        return f"Done:{value.value}"
    if isinstance(value, A | B | C):
        return type(value).__name__
    return str(value)


def reasons(cause: Cause[object]) -> list[str]:
    labels: list[str] = []
    for reason in cause.reasons:
        if isinstance(reason, Fail):
            labels.append(f"Fail({label(reason.error)})")
        elif isinstance(reason, Die):
            labels.append(f"Die({label(reason.defect)})")
        else:
            labels.append("Interrupt")
    return labels


def apply(
    operation: str,
    source: Effect[str, Err, Never],
    calls: list[str],
    suffix: str,
) -> Effect[str, Err, Never]:
    def arm(name: str) -> Callable[[Err], Effect[str, B, Never]]:
        def handle(error: Err) -> Effect[str, B, Never]:
            calls.append(f"{name}:{label(error)}")
            if suffix == "arm_throw":
                raise ValueError("callback")
            return fail(b) if suffix == "arm_fail" else succeed(name)

        return handle

    def predicate(error: Err) -> bool:
        calls.append(f"predicate:{label(error)}")
        if suffix == "predicate_throw":
            raise ValueError("predicate")
        return error is a

    fallback = None if suffix == "plain" else arm("else")
    if operation == "if":
        return source.catch_if(predicate, arm("hit"), or_else=fallback)
    if operation == "tag":
        return source.catch_tag((A, B), arm("hit"), or_else=fallback)
    return source.catch_tags(CatchTagCase(A, arm("A")), CatchTagCase(B, arm("B")), or_else=fallback)


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the recovery reference needs bun (examples/parity/README.md, Pinned source)")
    result = subprocess.run(
        [bun, "run", "effect_composition_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    parsed: dict[str, object] = json.loads(result.stdout)
    return parsed


def test_reference_scenarios_match_python(vendor: dict[str, object]):
    assert set(vendor) == {":".join(scenario) for scenario in scenarios} | {"rawDefect"}


@pytest.mark.parametrize(
    ("operation", "input_", "suffix"), scenarios, ids=[":".join(s) for s in scenarios]
)
async def test_filtered_recovery_matches_the_pinned_vendor(
    vendor: dict[str, object], operation: str, input_: str, suffix: str
):
    calls: list[str] = []
    effect = apply(operation, inputs[input_], calls, suffix)
    assert calls == []
    exit_ = await run_exit(effect)
    outcome = (
        {"success": exit_.value}
        if isinstance(exit_, Success)
        else {"failure": reasons(exit_.cause)}
    )
    assert {"outcome": outcome, "calls": calls} == vendor[f"{operation}:{input_}:{suffix}"]


@pytest.mark.parametrize("operation", operations)
async def test_a_miss_keeps_the_whole_cause(operation: str):
    cause = Cause((Fail(c), Fail(a), Interrupt(11)))
    exit_ = await run_exit(apply(operation, fail_cause(cause), [], "plain"))
    assert isinstance(exit_, Failure)
    assert exit_.cause is cause


@pytest.mark.parametrize("operation", operations)
async def test_interrupt_of_a_running_fiber_skips_recovery(operation: str):
    calls: list[str] = []
    fiber = run_fork(apply(operation, never, calls, "fallback"))
    exit_ = await run(fiber.interrupt())
    assert exit_ is None
    assert isinstance(fiber.exit, Failure)
    assert len(fiber.exit.cause.reasons) == 1
    assert isinstance(fiber.exit.cause.reasons[0], Interrupt)
    assert calls == []


async def test_legacy_single_tag_typing_only_describes_the_first_failure():
    cause = Cause((Fail(b), Fail(a)))
    effect = fail_cause(cause).pipe(catch_tag(A, lambda _: succeed(1)))
    exit_ = await run_exit(effect)
    assert isinstance(exit_, Failure)
    assert exit_.cause is cause
    assert exit_.cause.reasons[1] == Fail(a)


async def test_ordered_cases_use_first_matching_class_and_run_one_handler():
    calls: list[str] = []

    def handle(name: str) -> Callable[[object], Effect[str, B, Never]]:
        def handler(_: object) -> Effect[str, B, Never]:
            calls.append(name)
            return fail(b)

        return handler

    exit_ = await run_exit(
        fail(a).catch_tags(
            CatchTagCase(object, handle("broad")),
            CatchTagCase(A, handle("narrow")),
            or_else=handle("fallback"),
        )
    )
    assert isinstance(exit_, Failure)
    assert exit_.cause.failures == [b]
    assert calls == ["broad"]


async def test_empty_ordered_cases_only_allow_fallback():
    cause = Cause((Fail(a), Fail(b)))
    source = fail_cause(cause)
    missed = await run_exit(source.catch_tags())
    assert isinstance(missed, Failure)
    assert missed.cause is cause
    recovered = await run_exit(source.catch_tags(or_else=succeed))
    assert isinstance(recovered, Success)
    assert recovered.value is a


async def test_die_keeps_the_raw_payload(vendor: dict[str, object]):
    raw = {"value": 7}
    exit_ = await run_exit(die(raw))
    assert isinstance(exit_, Failure)
    reason = exit_.cause.reasons[0]
    assert isinstance(reason, Die)
    assert reason.defect is raw
    assert vendor["rawDefect"] is True
    with pytest.raises(DefectError) as raised:
        await run(die(raw))
    assert raised.value.defect is raw
