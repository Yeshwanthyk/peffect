"""Compare public Cause and Exit behavior with the pinned Effect v4 via Bun."""

from __future__ import annotations

import json
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Never, cast

import pytest
import pytest_asyncio

from peffect import Cause, Die, Exit, Fail, Interrupt, result, run_exit, sync
from peffect import exit as exit_value
from peffect.cause import is_cause, is_die_reason, is_fail_reason, is_interrupt_reason, is_reason
from peffect.option import Some, is_option

PARITY = Path(__file__).resolve().parents[1] / "examples" / "parity"


def show(value: object) -> object:
    if is_cause(value):
        return [show(reason) for reason in value.reasons]
    if is_reason(value):
        if is_fail_reason(value):
            return {"fail": show(value.error)}
        if is_die_reason(value):
            return {"die": show(value.defect)}
        return {"interrupt": value.by}
    if exit_value.is_exit(value):
        if isinstance(value, exit_value.Success):
            return {"success": show(value.value)}
        return {"failure": show(value.cause)}
    if result.is_result(value):
        if isinstance(value, result.Success):
            return {"found": show(value.success)}
        return {"missed": show(value.failure)}
    if is_option(value) and value is not None:
        return {"some": show(value.value)}
    if isinstance(value, set | frozenset):
        return sorted(cast("set[int] | frozenset[int]", value))
    return value


def show_option(value: Some[object] | None) -> object:
    return "none" if value is None else show(value)


def inspect_cause(cause: Cause[object]) -> list[object]:
    found = (
        cause.find_fail(),
        cause.find_error(),
        cause.find_die(),
        cause.find_defect(),
        cause.find_interrupt(),
        cause.filter_interruptors(),
    )
    return [
        cause.has_fails(),
        cause.has_dies(),
        cause.is_interrupted,
        cause.is_interrupted_only,
        *(
            observed
            for item in found
            for observed in (show(item), isinstance(item, result.Failure) and item.failure is cause)
        ),
        show_option(cause.find_error_option()),
        show(cause.interruptors()),
    ]


def inspect_exit(outcome: Exit[object, object]) -> list[object]:
    error = exit_value.find_error(outcome)
    defect = exit_value.find_defect(outcome)
    return [
        exit_value.is_exit(outcome),
        exit_value.is_success(outcome),
        exit_value.is_failure(outcome),
        exit_value.has_fails(outcome),
        exit_value.has_dies(outcome),
        exit_value.has_interrupts(outcome),
        show(exit_value.filter_success(outcome)),
        show(exit_value.filter_value(outcome)),
        show(exit_value.filter_failure(outcome)),
        show(exit_value.filter_cause(outcome)),
        show(error),
        show(defect),
        isinstance(error, result.Failure) and error.failure is outcome,
        isinstance(defect, result.Failure) and defect.failure is outcome,
        show_option(exit_value.get_success(outcome)),
        show_option(exit_value.get_cause(outcome)),
        show_option(exit_value.find_error_option(outcome)),
    ]


def mixed_cause() -> Cause[str]:
    typed = Fail("first")
    return Cause((Die({"details": ["broken"]}), typed, Interrupt(7), Fail("second"), typed))


def mappings(mixed: Cause[str]) -> dict[str, object]:
    calls: list[object] = []
    ok = exit_value.succeed(None)
    bad = exit_value.fail_cause(mixed)
    died = exit_value.die(None)
    empty: Cause[Never] = Cause()
    defect_only: Cause[Never] = Cause((Die("defect"),))

    def on_failure(value: str) -> int:
        calls.append(value)
        return 0

    def on_success(value: None) -> int:
        calls.extend(("success", value))
        return 2

    mapped = mixed.map(on_failure)
    return {
        "values": [
            show(value)
            for value in (
                mapped,
                exit_value.map(ok, on_success),
                exit_value.map_error(bad, on_failure),
                exit_value.map_both(ok, on_success=on_success, on_failure=on_failure),
                exit_value.map_both(bad, on_success=on_success, on_failure=on_failure),
                exit_value.match(ok, on_success=on_success, on_failure=lambda _: "unexpected"),
                exit_value.match(bad, on_success=lambda _: "unexpected", on_failure=lambda c: c),
                exit_value.as_void(ok),
                exit_value.as_void_all(iter((bad, ok, bad))),
                exit_value.as_void_all((exit_value.fail_cause(empty),)),
            )
        ],
        "identities": [
            mapped.reasons[0] is mixed.reasons[0],
            mapped.reasons[2] is mixed.reasons[2],
            empty.map(on_failure) is empty,
            defect_only.map(on_failure) is defect_only,
            exit_value.map(bad, on_success) is bad,
            exit_value.map_error(ok, on_failure) is ok,
            exit_value.as_void(bad) is bad,
            exit_value.as_void_all(()) is exit_value.void,
            exit_value.map_error(died, on_failure) is died,
            exit_value.map_both(died, on_success=on_success, on_failure=on_failure) is died,
        ],
        "calls": calls,
    }


def thrown(run: Callable[[], object]) -> object:
    try:
        return run()
    except RuntimeError as error:
        return str(error)


def boom(_: object) -> Never:
    raise RuntimeError("boom")


def boom_match(_: object) -> str:
    raise RuntimeError("boom")


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the Cause and Exit reference needs Bun (examples/parity/README.md)")
    completed = subprocess.run(
        [bun, "run", "cause_exit_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    observations: dict[str, object] = json.loads(completed.stdout)
    return observations


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def observations() -> dict[str, object]:
    mixed = mixed_cause()
    empty: Cause[Never] = Cause()
    defect_only: Cause[Never] = Cause((Die({"details": ["broken"]}),))
    ok = exit_value.succeed(None)
    bad = exit_value.fail_cause(mixed)
    return {
        "cause": [
            inspect_cause(cause)
            for cause in (
                mixed,
                empty,
                Cause.interrupt(),
                defect_only,
                Cause.fail(None),
                Cause.die(None),
            )
        ],
        "exit": [
            inspect_exit(outcome)
            for outcome in (
                ok,
                bad,
                exit_value.die(None),
                exit_value.interrupt(0),
                exit_value.fail(None),
                exit_value.fail_cause(empty),
            )
        ],
        "mapping": mappings(mixed),
        "throws": [
            thrown(lambda: mixed.map(boom)),
            thrown(lambda: exit_value.map(ok, boom)),
            thrown(lambda: exit_value.map_error(bad, boom)),
            thrown(lambda: exit_value.map_both(bad, on_success=boom, on_failure=boom)),
            thrown(lambda: exit_value.match(bad, on_success=boom_match, on_failure=boom_match)),
        ],
        "guards": [
            is_cause(mixed),
            is_cause({"reasons": []}),
            is_reason(mixed.reasons[1]),
            is_reason({"_tag": "Fail"}),
            *(
                [is_fail_reason(reason), is_die_reason(reason), is_interrupt_reason(reason)]
                for reason in mixed.reasons
            ),
            exit_value.is_exit({"_tag": "Success", "value": 1}),
            exit_value.is_exit(sync(lambda: 1)),
        ],
        "runtime": [
            show(await run_exit(exit_value.map(ok, lambda _: 42))),
            show(await run_exit(bad)),
        ],
    }


def test_python_and_vendor_observe_the_same_contracts(
    vendor: dict[str, object], observations: dict[str, object]
):
    assert set(observations) == set(vendor)


@pytest.mark.parametrize("section", ["cause", "exit", "mapping", "throws", "guards", "runtime"])
def test_cause_and_exit_match_the_pinned_vendor(
    vendor: dict[str, object], observations: dict[str, object], section: str
):
    assert json.dumps(observations[section], sort_keys=True) == json.dumps(
        vendor[section], sort_keys=True
    )


async def test_exit_map_runs_now_and_effect_map_runs_on_interpretation():
    calls: list[int] = []

    def double(value: int) -> int:
        calls.append(value)
        return value * 2

    original = exit_value.succeed(21)
    lazy = original.map(double)
    assert not calls

    mapped = exit_value.map(original, double)
    assert calls == [21]
    assert isinstance(mapped, exit_value.Success)
    assert mapped.value == 42

    completed = await run_exit(lazy)
    assert isinstance(completed, exit_value.Success)
    assert completed.value == 42
    assert calls == [21, 21]


def test_combination_deduplicates_both_inputs_and_preserves_empty_identity():
    original = Cause((Fail("a"), Fail("b"))).map(lambda _: 0)
    assert (original + Cause.interrupt(3)).reasons == (Fail(0), Interrupt(3))
    assert original + Cause() is original
    assert Cause() + original is original
    single = Cause.fail(0)
    assert single + single is single


@pytest.mark.parametrize("attribute", ["value"])
def test_shared_void_rejects_payload_assignment(attribute: str):
    original = exit_value.void.value
    try:
        with pytest.raises(AttributeError):
            setattr(exit_value.void, attribute, "corrupted")
    finally:
        if exit_value.void.value != original:
            setattr(exit_value.void, attribute, original)
    assert exit_value.get_success(exit_value.as_void_all([])) == Some(None)
