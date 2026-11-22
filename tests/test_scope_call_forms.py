"""Trace both Scope fiber call forms against the live pinned Effect runtime."""

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Literal, Never

import pytest

from peffect import (
    Deferred,
    Effect,
    Failure,
    Fiber,
    Scope,
    Success,
    ensuring,
    fork_daemon,
    gen,
    never,
    run,
    sync,
    uninterruptible,
    yield_now,
)
from peffect.scope import ScopeService, fork_in, fork_scoped, run_in

ROOT = Path(__file__).resolve().parents[1]
PARITY = ROOT / "examples" / "parity"
type ForkOperation = Literal["forkIn", "forkScoped"]
type Operation = ForkOperation | Literal["runIn"]


def _fork[A, E, R](
    operation: ForkOperation,
    last: bool,
    immediate: bool,
    owner: ScopeService,
    body: Effect[A, E, R],
) -> Effect[Fiber[A, E], Never, R | Scope]:
    if operation == "forkIn":
        if last:
            return body.pipe(fork_in(owner, start_immediately=immediate, uninterruptible="inherit"))
        return fork_in(body, owner, start_immediately=immediate, uninterruptible="inherit")
    if last:
        return body.pipe(fork_scoped(start_immediately=immediate, uninterruptible="inherit"))
    return fork_scoped(body, start_immediately=immediate, uninterruptible="inherit")


@gen
def lifecycle(operation: Operation, last: bool, immediate: bool, closed: bool):
    owner = Scope.make_unsafe()
    events: list[str | bool] = []
    started = yield from Deferred[None].make()

    @gen
    def body():
        events.append("start")
        yield from started.succeed(None)
        return (yield from never)

    @gen
    def cleanup():
        events.append("cleanup-start")
        yield from yield_now
        events.append("cleanup-end")

    worker = ensuring(cleanup())(body())
    close = Scope.close(owner, Success(None))
    yield from Scope.add_finalizer(owner, sync(lambda: events.append("first-finalizer")))
    if closed:
        yield from close

    if operation == "runIn":
        attach = run_in(owner)
        events.append("bound")
        fiber = yield from fork_daemon(
            worker, start_immediately=immediate, uninterruptible="inherit"
        )
        events.append((attach(fiber) if last else run_in(fiber, owner)) is fiber)
        if not closed:
            yield from Scope.add_finalizer(owner, sync(lambda: events.append("between")))
            events.append((attach(fiber) if last else run_in(fiber, owner)) is fiber)
    else:
        forked = _fork(operation, last, immediate, owner, worker)
        events.append("bound")
        fiber = yield from Scope.provide(owner)(forked)
    events.append("returned")
    if not closed:
        yield from started.await_()
    yield from close
    events.append("close-returned")
    exit_ = yield from fiber.await_()
    events.append(isinstance(exit_, Failure) and exit_.cause.is_interrupted)
    return events


@gen
def inherited(operation: ForkOperation, last: bool):
    owner = Scope.make_unsafe()
    gate = yield from Deferred[None].make()
    events: list[str] = []
    body = gate.await_().flat_map(lambda _: sync(lambda: events.append("released")))
    fiber = yield from Scope.provide(owner)(_fork(operation, last, True, owner, body))
    fiber.interrupt_unsafe(fiber.id)
    yield from gate.succeed(None)
    yield from fiber.await_()
    yield from Scope.close(owner, Success(None))
    return events


@pytest.fixture(scope="module")
def vendor() -> dict[str, list[str | bool]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("Scope call-form comparison requires Bun")
    result = subprocess.run(
        [bun, "run", "scope_call_forms_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=20,
        check=True,
    )
    return json.loads(result.stdout)


@pytest.mark.parametrize("operation", ["forkIn", "forkScoped", "runIn"])
@pytest.mark.parametrize("last", [False, True], ids=["first", "last"])
@pytest.mark.parametrize(
    ("case", "immediate", "closed"),
    [("deferred", False, False), ("immediate", True, False), ("closed", True, True)],
)
async def test_scope_lifecycle_matches_vendor(
    operation: Operation,
    last: bool,
    case: str,
    immediate: bool,
    closed: bool,
    vendor: dict[str, list[str | bool]],
):
    assert await run(lifecycle(operation, last, immediate, closed)) == vendor[
        f"{operation}/{str(last).lower()}/{case}"
    ]


@pytest.mark.parametrize("operation", ["forkIn", "forkScoped"])
@pytest.mark.parametrize("last", [False, True], ids=["first", "last"])
async def test_scope_fork_mask_matches_vendor(
    operation: ForkOperation, last: bool, vendor: dict[str, list[str | bool]]
):
    assert await run(uninterruptible(inherited(operation, last))) == vendor[
        f"{operation}/{str(last).lower()}/inherit"
    ]


def test_scope_call_forms_reject_incompatible_arguments_and_channels(tmp_path: Path):
    probe = tmp_path / "negative_scope_forms.py"
    probe.write_text(
        "from typing import Never\n"
        "from peffect import Effect, Fiber, Scope, Tag, run_sync, succeed\n"
        "from peffect.scope import fork_in, fork_scoped, run_in\n"
        "class Service(Tag[int], key='parity/scope-forms/negative'): ...\n"
        "owner = Scope.make_unsafe()\n"
        "fork_in(owner)(42)\n"
        "run_in(owner)(succeed(1))\n"
        "fork_scoped(uninterruptible='invalid')\n"
        "run_sync(fork_scoped()(succeed(1)))\n"
        "def lose_requirement(eff: Effect[int, ValueError, Service])"
        " -> Effect[Fiber[int, ValueError], Never, Never]:\n"
        "    return fork_in(owner)(eff)\n"
        "def lose_error(fiber: Fiber[int, ValueError]) -> Fiber[int, Never]:\n"
        "    return run_in(owner)(fiber)\n",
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
        (6, "reportArgumentType"),
        (7, "reportArgumentType"),
        (8, "reportArgumentType"),
        (9, "reportArgumentType"),
        (11, "reportReturnType"),
        (13, "reportReturnType"),
    }


@pytest.mark.asyncio
async def test_effect_scope_uses_argument_presence_for_call_form():
    from peffect.scope import State, Strategy

    class EffectScope(Effect[None, Never, Never]):
        strategy: Strategy = "sequential"
        parent: ScopeService | None = None

        def __init__(self) -> None:
            self.state: State = Scope.make_unsafe().state

    owner = EffectScope()
    direct = await run(fork_in(Success(1), owner, start_immediately=True))
    curried = await run(fork_in(owner, start_immediately=True)(Success(2)))
    direct_exit, curried_exit = direct.exit, curried.exit
    assert isinstance(direct_exit, Success) and direct_exit.value == 1
    assert isinstance(curried_exit, Success) and curried_exit.value == 2
