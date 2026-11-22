"""Compare both public call forms with the pinned Effect runtime."""

import json
import shutil
import subprocess
import sys
from inspect import getattr_static
from pathlib import Path
from typing import Never

import pytest

from peffect import (
    Cause,
    Context,
    Effect,
    Fail,
    Scope,
    Success,
    Tag,
    TagBinding,
    fail,
    fail_cause,
    gen,
    run_exit,
)
from peffect.context import get_option, get_or_else, get_unsafe, merge
from peffect.core import (
    EXIT_TYPE_ID,
    CatchTagCase,
    Exit,
    catch_all,
    catch_if,
    catch_tag,
    catch_tags,
    ignore,
    map_both,
    map_error,
    match,
    match_cause,
    match_cause_effect,
    match_effect,
    or_else_succeed,
    succeed,
    sync,
    tap_cause,
    tap_error,
)
from peffect.exit import has_exit_brand, is_exit
from peffect.scope import use_scope

ROOT = Path(__file__).resolve().parents[1]
PARITY = ROOT / "examples" / "parity"


class A: ...


class B: ...


class Value(Tag[str], key="parity/call-forms/Value"): ...


class ValueBinding(TagBinding[str, Value]): ...


class Count(Tag[int], key="parity/call-forms/Count"): ...


type ErrorTag = A | B
type Source = Effect[str, ErrorTag, Never]
type Forms = tuple[Effect[object, object, Never], Effect[object, object, Never]]

OPERATIONS = (
    "catch",
    "catchTag",
    "catchTagFallback",
    "catchIf",
    "catchTags",
    "mapError",
    "mapBoth",
    "orElseSucceed",
    "ignore",
    "tapError",
    "tapCause",
    "match",
    "matchCause",
    "matchEffect",
    "matchCauseEffect",
)


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("call-form comparison requires Bun")
    command = subprocess.run(
        [bun, "run", "core_call_forms_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert command.returncode == 0, command.stderr
    result: dict[str, object] = json.loads(command.stdout)
    return result


def forms(operation: str, source: Source, calls: list[str]) -> Forms:
    def recover(error: ErrorTag) -> Effect[str, Never, Never]:
        calls.append(f"recover:{type(error).__name__}")
        return succeed("recovered")

    def fallback(error: ErrorTag) -> Effect[str, Never, Never]:
        calls.append(f"fallback:{type(error).__name__}")
        return succeed("fallback")

    def predicate(error: ErrorTag) -> bool:
        calls.append(f"predicate:{type(error).__name__}")
        return isinstance(error, B)

    def failure(error: ErrorTag) -> str:
        label = type(error).__name__
        calls.append(f"failure:{label}")
        return f"mapped:{label}"

    def success(value: str) -> str:
        calls.append(f"success:{value}")
        return f"mapped:{value}"

    def cause(value: Cause[ErrorTag]) -> str:
        calls.append(f"cause:{len(value.reasons)}")
        return "mapped:cause"

    def effect_failure(error: ErrorTag) -> Effect[str, Never, Never]:
        return succeed(failure(error))

    def effect_success(value: str) -> Effect[str, Never, Never]:
        return succeed(success(value))

    def effect_cause(value: Cause[ErrorTag]) -> Effect[str, Never, Never]:
        return succeed(cause(value))

    match operation:
        case "catch":
            return catch_all(source, recover), source.pipe(catch_all(recover))
        case "catchTag":
            return catch_tag(source, A, recover), source.pipe(catch_tag(A, recover))
        case "catchTagFallback":
            return (
                catch_tag(source, (A,), recover, or_else=fallback),
                source.pipe(catch_tag((A,), recover, or_else=fallback)),
            )
        case "catchIf":
            return catch_if(source, predicate, recover), source.pipe(catch_if(predicate, recover))
        case "catchTags":
            cases = (CatchTagCase(A, recover), CatchTagCase(B, fallback))
            return catch_tags(source, *cases), source.pipe(catch_tags(*cases))
        case "mapError":
            return map_error(source, failure), source.pipe(map_error(failure))
        case "mapBoth":
            return (
                map_both(source, on_failure=failure, on_success=success),
                source.pipe(map_both(on_failure=failure, on_success=success)),
            )
        case "orElseSucceed":
            return or_else_succeed(source, failure), source.pipe(or_else_succeed(failure))
        case "ignore":
            return ignore(source), source.pipe(ignore())
        case "tapError":
            return tap_error(source, recover), source.pipe(tap_error(recover))
        case "tapCause":
            return tap_cause(source, effect_cause), source.pipe(tap_cause(effect_cause))
        case "match":
            return (
                match(source, on_failure=failure, on_success=success),
                source.pipe(match(on_failure=failure, on_success=success)),
            )
        case "matchCause":
            return (
                match_cause(source, on_failure=cause, on_success=success),
                source.pipe(match_cause(on_failure=cause, on_success=success)),
            )
        case "matchEffect":
            return (
                match_effect(source, on_failure=effect_failure, on_success=effect_success),
                source.pipe(match_effect(on_failure=effect_failure, on_success=effect_success)),
            )
        case "matchCauseEffect":
            return (
                match_cause_effect(source, on_failure=effect_cause, on_success=effect_success),
                source.pipe(match_cause_effect(on_failure=effect_cause, on_success=effect_success)),
            )
        case _:
            raise ValueError(operation)


def show(outcome: Exit[object, object]) -> list[object]:
    if isinstance(outcome, Success):
        return ["success", outcome.value]
    return [
        "failure",
        *(
            type(reason.error).__name__ if isinstance(reason.error, (A, B)) else reason.error
            for reason in outcome.cause.reasons
            if isinstance(reason, Fail)
        ),
    ]


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("failed", [False, True], ids=["success", "failure"])
@pytest.mark.parametrize("index", [0, 1], ids=["data-first", "data-last"])
async def test_effect_forms_match_the_pinned_vendor(
    vendor: dict[str, object], operation: str, failed: bool, index: int
):
    source: Source = fail_cause(Cause((Fail(B()), Fail(A())))) if failed else succeed("source")
    name = "failure" if failed else "success"
    calls: list[str] = []
    effect = forms(operation, source, calls)[index]
    before = list(calls)
    outcome = await run_exit(effect)
    assert {"before": before, "calls": calls, "exit": show(outcome)} == vendor[
        f"{operation}:{name}:{index}"
    ]


@pytest.mark.parametrize("index", [0, 1], ids=["data-first", "data-last"])
def test_context_forms_match_the_pinned_vendor(vendor: dict[str, object], index: int):
    left, right = ValueBinding.context("left"), ValueBinding.context("right")
    calls: list[str] = []

    def fallback() -> int:
        calls.append("fallback")
        return 42

    merged = merge(right)(left) if index else merge(left, right)
    added = Count.add_to(2)(merged) if index else Count.add_to(merged, 2)
    absent = get_or_else(Count, fallback)(merged) if index else get_or_else(merged, Count, fallback)
    found = get_or_else(Count, fallback)(added) if index else get_or_else(added, Count, fallback)
    option = get_option(Count)(added) if index else get_option(added, Count)
    unsafe = get_unsafe(Value)(added) if index else get_unsafe(added, Value)
    typed = Value.get()(added) if index else Value.get(added)
    assert {
        "values": [typed, unsafe, None if option is None else option.value, absent, found],
        "calls": calls,
    } == vendor[f"context:{index}"]


@pytest.mark.parametrize("order", ["effect-first", "scope-first", "data-last"])
async def test_scope_forms_match_the_pinned_vendor(vendor: dict[str, object], order: str):
    scope = Scope.make_unsafe()
    calls: list[str] = []

    @gen
    def body():
        active = yield from Scope()
        yield from Scope.add_finalizer_exit(
            active,
            lambda ex: sync(
                lambda: calls.append(
                    "closed:success" if isinstance(ex, Success) else "closed:failure"
                )
            ),
        )
        calls.append("body")
        return (yield from fail("body-error"))

    if order == "effect-first":
        effect = use_scope(body(), scope)
    elif order == "scope-first":
        effect = use_scope(scope, body())
    else:
        effect = body().pipe(use_scope(scope))
    before = list(calls)
    outcome = await run_exit(effect)
    assert {"before": before, "calls": calls, "exit": show(outcome)} == vendor[
        f"scope:{int(order == 'data-last')}"
    ]


def test_unsound_or_incompatible_calls_fail_type_checking(tmp_path: Path):
    probe = tmp_path / "bad_calls.py"
    probe.write_text(
        "from typing import Never\n"
        "from peffect import Context, Effect, Tag, fail, succeed\n"
        "from peffect.core import (Cause, catch_if, catch_tag, catch_tags, map_error, tap_cause, "
        "tap_error)\n"
        "class A: ...\n"
        "class B: ...\n"
        "class Service(Tag[int], key='parity/call-forms/negative'): ...\n"
        "def drop(source: Effect[int, A | B, Never]) -> Effect[int, B, Never]:\n"
        "    return source.pipe(catch_tag(A, lambda _: succeed(1)))\n"
        "def needs_int(value: int) -> str:\n"
        "    return str(value)\n"
        "map_error(needs_int)(fail('not an int'))\n"
        "Service.get()(Context.empty())\n"
        "def handle_b(error: B) -> Effect[int, Never, Never]: return succeed(1)\n"
        "def handle_cause_b(cause: Cause[B]) -> Effect[int, Never, Never]: return succeed(1)\n"
        "def only_b(error: B) -> bool: return True\n"
        "fail(A()).pipe(catch_tag(A, lambda _: succeed(1), or_else=handle_b))\n"
        "fail(A()).pipe(catch_if(only_b, handle_b))\n"
        "fail(A()).pipe(catch_tags(or_else=handle_b))\n"
        "tap_error(handle_b)(fail(A()))\n"
        "fail(A()).pipe(tap_cause(handle_cause_b))\n"
        "from collections.abc import Callable\n"
        "class Fake:\n"
        "    @property\n"
        "    def __class__(self) -> type[Effect[int, B, Never]]:\n"
        "        return Effect[int, B, Never]\n"
        "    @__class__.setter\n"
        "    def __class__(self, value: type[object], /) -> None: pass\n"
        "    def map_error[X](self, f: Callable[[B], X]) -> Effect[object, X, object]:\n"
        "        raise AssertionError\n"
        "tap_error(handle_b)(Fake())\n"
        "tap_cause(handle_cause_b)(Fake())\n"
        "catch_if(only_b, handle_b)(Fake())\n"
        "catch_tag(B, handle_b, or_else=handle_b)(Fake())\n"
        "catch_tags(or_else=handle_b)(Fake())\n",
        encoding="utf-8",
    )
    pyright = Path(sys.executable).with_name("pyright")
    result = subprocess.run(
        [pyright, "--outputjson", str(probe)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    diagnostics = json.loads(result.stdout)["generalDiagnostics"]
    assert result.returncode == 1, (result.stdout, result.stderr)
    assert {(error["range"]["start"]["line"] + 1, error["rule"]) for error in diagnostics} == {
        (8, "reportReturnType"),
        (11, "reportArgumentType"),
        (12, "reportArgumentType"),
        (16, "reportArgumentType"),
        (17, "reportArgumentType"),
        (18, "reportArgumentType"),
        (19, "reportArgumentType"),
        (20, "reportArgumentType"),
        (30, "reportArgumentType"),
        (31, "reportArgumentType"),
        (32, "reportArgumentType"),
        (33, "reportArgumentType"),
        (34, "reportArgumentType"),
    }


def test_native_exit_marker_distinguishes_brand_presence_from_native_shape():
    assert EXIT_TYPE_ID == "~effect/Exit"
    for value in (succeed(1), fail("error")):
        assert getattr_static(value, EXIT_TYPE_ID) == EXIT_TYPE_ID
        assert has_exit_brand(value)
        assert is_exit(value)

    class Lookalike:
        pass

    setattr(Lookalike, EXIT_TYPE_ID, EXIT_TYPE_ID)
    lookalike = Lookalike()
    assert has_exit_brand(lookalike)
    assert not is_exit(lookalike)


@pytest.mark.parametrize("populated", [False, True], ids=["empty", "nonempty"])
def test_context_copy_fresh_wrapper_and_map_identity(populated: bool):
    original = ValueBinding.context("present") if populated else Context.empty()
    shared = original.copy()
    independent = original.copy(copy_services=True)
    assert shared is not original
    assert independent is not original
    assert independent is not shared
    assert shared.services is original.services
    assert independent.services is not original.services
    assert independent == shared == original
