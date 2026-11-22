"""Runtime annotation delivery and call forms against the pinned Effect implementation."""

from __future__ import annotations

import gc
import json
import shutil
import subprocess
import sys
import weakref
from collections.abc import Callable
from pathlib import Path
from typing import Never

import pytest

from peffect import (
    Deferred,
    Effect,
    Layer,
    Tag,
    TagBinding,
    ensuring,
    fail,
    fail_cause,
    never,
    provide,
    run,
    succeed,
    sync,
    uninterruptible,
)
from peffect.cause import Cause, Die, Interrupt, reason_annotations
from peffect.context import get_option, run_fork_with
from peffect.core import (
    ANY,
    AnyEffect,
    AnyFiber,
    Exit,
    Failure,
    Frame,
    StackFrame,
    Success,
    WithFiber,
    append_interrupts,
    fn,
)
from peffect.fiber import (
    Fiber,
    for_each,
    fork,
    fork_daemon,
    interrupt_all_as,
    interrupt_as,
    race,
    race_first,
    run_callback,
    run_callback_with,
    run_exit_with,
    run_fork,
    run_sync,
    run_sync_exit,
    run_sync_exit_with,
    run_sync_with,
    run_with,
)
from peffect.managed_runtime import ManagedRuntime
from peffect.option import Some
from peffect.scheduler import CurrentStackFrame, InterruptorStackTrace, StackTrace

REFERENCE = Path(__file__).resolve().parents[1] / "examples" / "parity"


class Count(Tag[int], key="test/RuntimeAnnotations/Count"): ...


class CountBinding(TagBinding[int, Count]): ...


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    assert bun is not None, "runtime annotation parity requires Bun"
    result = subprocess.run(
        [bun, "run", "runtime_annotations_reference.ts"],
        cwd=REFERENCE,
        check=True,
        capture_output=True,
        text=True,
    )
    output: dict[str, object] = json.loads(result.stdout)
    return output


def frame_names(head: StackFrame | None) -> list[str]:
    names: list[str] = []
    while head is not None:
        names.append(head.name)
        head = head.parent
    return names


def reasons(cause: Cause[object]) -> list[list[object]]:
    output: list[list[object]] = []
    for reason in cause.reasons:
        annotations = reason_annotations(reason)
        target = get_option(annotations, StackTrace)
        requester = get_option(annotations, InterruptorStackTrace)
        output.append([
            type(reason).__name__,
            reason.by if isinstance(reason, Interrupt) else None,
            frame_names(target.value if isinstance(target, Some) else None),
            frame_names(requester.value if isinstance(requester, Some) else None),
        ])
    return output


def failure(exit_: Exit[object, object] | None) -> list[list[object]]:
    assert isinstance(exit_, Failure)
    return reasons(exit_.cause)


def framed(name: str):
    return provide(CurrentStackFrame.context(StackFrame(name)))


def test_nested_failure_frames_match_vendor(vendor: dict[str, object]) -> None:
    @fn("inner")
    def inner():
        return fail("error")

    @fn("outer")
    def outer():
        yield from inner()

    assert failure(run_sync_exit(framed("root")(outer()))) == vendor["nested"]

    with_frame = framed("inner")(fail("error"))
    recovered = with_frame.catch_cause(lambda cause: succeed(reasons(cause)))
    assert run_sync(framed("outer")(recovered)) == vendor["recovered"]

    finalized: list[list[list[object]]] = []
    finalized_exit = with_frame.on_exit(
        lambda exit_: sync(lambda: finalized.append(failure(exit_)))
    )
    assert failure(run_sync_exit(framed("outer")(finalized_exit))) == vendor["finalExit"]
    assert finalized == [vendor["finalized"]]


@pytest.mark.asyncio
async def test_requester_target_and_duplicate_interrupts_match_vendor(
    vendor: dict[str, object],
) -> None:
    target = run_fork(framed("target")(never))
    await run(framed("requester")(interrupt_as(7)(target)))
    assert failure(target.exit) == vendor["interrupt"]

    for annotated in (False, True):
        gate = Deferred[None].make_unsafe()
        effect = uninterruptible(gate.await_())
        target = run_fork(framed("target")(effect) if annotated else effect)
        target.interrupt_unsafe(7)
        target.interrupt_unsafe(7)
        await run(gate.succeed(None))
        assert failure(target.exit) == vendor[
            "annotatedDuplicates" if annotated else "plainDuplicates"
        ]

    target = run_fork(framed("target")(never))
    explicit = InterruptorStackTrace.context(StackFrame("explicit"))
    await run(framed("requester")(interrupt_as(target, 7, explicit)))
    assert failure(target.exit) == vendor["explicit"]

    targets = [run_fork(never), run_fork(never)]
    await run(framed("bulk requester")(interrupt_all_as(7)(targets)))
    assert [failure(target.exit) for target in targets] == vendor["bulk"]


def without_ids(observed: list[list[object]]) -> list[list[object]]:
    return [[tag, target, requester] for tag, _, target, requester in observed]


@pytest.mark.asyncio
async def test_supervision_race_and_traversal_forward_requester_frames(
    vendor: dict[str, object],
) -> None:
    supervisor = CurrentStackFrame.context(StackFrame("supervisor"))
    parent = run_fork_with(supervisor)(fork(framed("child")(never), start_immediately=True))
    child = await run(parent.join())
    assert without_ids(failure(child.exit)) == vendor["child"]

    finalized: list[Exit[object, object]] = []

    def loser(name: str) -> Effect[Never, Never, Never]:
        return framed(name)(never.on_exit(lambda exit_: sync(lambda: finalized.append(exit_))))

    await run_with(supervisor)(race_first(loser("race loser"), succeed(None)))
    assert [without_ids(failure(exit_)) for exit_ in finalized] == [vendor["raceLoser"]]
    finalized.clear()

    traversal = for_each(
        [loser("traversal loser"), fail("error")], lambda effect, _: effect, concurrency=2
    )
    assert isinstance(await run_exit_with(supervisor)(traversal), Failure)
    assert [without_ids(failure(exit_)) for exit_ in finalized] == [vendor["traversalLoser"]]


class Argument:
    pass


@pytest.mark.asyncio
async def test_traced_daemon_keeps_frame_text_without_retaining_caller_arguments() -> None:
    @fn("detached")
    def detach(_: Argument):
        return fork_daemon(never, start_immediately=True)

    def invoke() -> tuple[Fiber[Never, Never], Callable[[], Argument | None]]:
        argument = Argument()
        return run_sync(detach(argument)), weakref.ref(argument)

    daemon, argument = invoke()
    gc.collect()
    assert argument() is None
    await run(daemon.interrupt())
    exit_ = daemon.exit
    assert isinstance(exit_, Failure)
    assert len(exit_.cause.reasons) == 1
    annotations = reason_annotations(exit_.cause.reasons[0])
    target = get_option(annotations, StackTrace)
    assert isinstance(target, Some)
    assert frame_names(target.value) == ["detached", "detached (definition)"]
    assert target.value.stack is not None and "in invoke" in target.value.stack


@pytest.mark.asyncio
async def test_context_first_runners_match_vendor(vendor: dict[str, object]) -> None:
    context = CountBinding.context(4)
    read = Count().use()
    callbacks: list[Exit[int, object]] = []
    cancel = run_callback_with(context)(read, on_exit=callbacks.append)
    cancel()
    run_callback(succeed(None))()
    sync_exit = run_sync_exit_with(context)(read)
    async_exit = await run_exit_with(context)(read)
    assert len(callbacks) == 1
    callback_exit = callbacks[0]
    assert isinstance(sync_exit, Success)
    assert isinstance(async_exit, Success)
    assert isinstance(callback_exit, Success)
    assert [
        run_sync_with(context)(read),
        sync_exit.value,
        await run_with(context)(read),
        async_exit.value,
        callback_exit.value,
    ] == vendor["runners"]

    error = ValueError("runner failure")
    with pytest.raises(ValueError) as raised:
        await run_with(context)(fail(error))
    assert raised.value is error


@pytest.mark.asyncio
async def test_managed_callback_can_omit_observer() -> None:
    async with ManagedRuntime.make(Layer.succeed(CountBinding, 4)) as runtime:
        cold = runtime.run_callback(Count().use())
        cold()
        assert await runtime.run(Count().use()) == 4
        live: list[Fiber[object, object]] = []
        warm = runtime.run_callback(never, on_fiber_start=live.append)
        warm(7)
        assert len(live) == 1
        exit_ = live[0].exit
        assert isinstance(exit_, Failure)
        assert exit_.cause.interruptors() == frozenset({7})


def test_completed_root_reports_observer_failure_without_a_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = ValueError("bad completed observer")

    def bad(_: Exit[int, Never]) -> None:
        raise error

    run_callback(succeed(1), on_exit=bad)()
    assert any(record.exc_info and record.exc_info[1] is error for record in caplog.records)


def test_cancelled_root_delivers_later_observers_without_a_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = ValueError("bad cancelled observer")
    observed: list[Exit[object, object]] = []

    def bad(_: Exit[Never, Never]) -> None:
        raise error

    started: list[Fiber[object, object]] = []
    cancel = run_callback(never, on_exit=bad, on_fiber_start=started.append)
    assert len(started) == 1
    fiber = started[0]
    fiber.add_observer(observed.append)
    cancel(7)
    assert len(observed) == 1
    exit_ = observed[0]
    assert exit_ is fiber.exit and isinstance(exit_, Failure)
    assert exit_.cause.interruptors() == frozenset({7})
    assert any(record.exc_info and record.exc_info[1] is error for record in caplog.records)


def test_daemon_fork_requires_nominal_source_and_compatible_observer(tmp_path: Path) -> None:
    fixture = tmp_path / "daemon_observer.py"
    fixture.write_text("""\
from typing import Never
from peffect import Effect, Exit
from peffect.fiber import fork_daemon

def wrong_value(_: Exit[str, Exception]) -> None:
    pass

def wrong_error(_: Exit[object, KeyError]) -> None:
    pass

def check(effect: Effect[int, ValueError, Never]) -> None:
    fork_daemon(on_exit=wrong_value)(effect)
    fork_daemon(on_exit=wrong_error)(effect)
    fork_daemon(effect, on_exit=wrong_value)
    fork_daemon(effect, on_exit=wrong_error)

class Fake:
    @property
    def __class__(self) -> type[Effect[int, KeyError, Never]]:
        return Effect[int, KeyError, Never]

    @__class__.setter
    def __class__(self, value: type[object], /) -> None:
        pass

    def on_exit(self, f: object, /) -> object:
        return f

fork_daemon(on_exit=wrong_error)(Fake())
fork_daemon(Fake(), on_exit=wrong_error)
""")
    result = subprocess.run(
        [Path(sys.executable).with_name("pyright"), "--outputjson", fixture],
        cwd=REFERENCE.parents[1],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    diagnostics = json.loads(result.stdout)["generalDiagnostics"]
    assert [(item["range"]["start"]["line"] + 1, item["rule"]) for item in diagnostics] == [
        (12, "reportArgumentType"),
        (13, "reportArgumentType"),
        (14, "reportArgumentType"),
        (15, "reportArgumentType"),
        (29, "reportArgumentType"),
        (30, "reportArgumentType"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("start_immediately", [False, True])
async def test_data_last_daemon_observer_receives_the_published_exit(
    start_immediately: bool,
) -> None:
    observed: list[Exit[int, Exception]] = []
    fork_observed = fork_daemon(start_immediately=start_immediately, on_exit=observed.append)
    child = await run(fork_observed(fail(ValueError("lookup failed"))))
    exit_ = await run(child.await_())
    assert isinstance(exit_, Failure)
    assert len(observed) == 1
    assert observed[0] is exit_


@pytest.mark.asyncio
async def test_data_last_fiber_forms_match_vendor(vendor: dict[str, object]) -> None:
    def item(x: int, i: int):
        return succeed(x + i)

    assert [
        run_sync(fork(start_immediately=True)(succeed(3)).flat_map(lambda child: child.join())),
        await run(fork_daemon()(succeed(4)).flat_map(lambda child: child.join())),
        run_sync(for_each(item)([2, 4])),
        run_sync(race(succeed(5))(never)),
        run_sync(race_first(succeed(6))(never)),
    ] == vendor["forms"]


class ExplosiveEquality:
    def __eq__(self, _: object) -> bool:
        raise AssertionError("interrupt delivery compared user payloads")


class Metadata(Tag[ExplosiveEquality], key="test/RuntimeAnnotations/Metadata"): ...


def test_interrupt_merge_uses_backing_map_identity() -> None:
    context = Metadata.context(ExplosiveEquality())
    same_map = context.copy()
    other_map = context.copy(copy_services=True)
    first = Interrupt(7, annotation_snapshot=context)
    same = Interrupt(7, annotation_snapshot=same_map)
    other = Interrupt(7, annotation_snapshot=other_map)
    assert context is not same_map and context.services is same_map.services
    cause = Cause[Never]((first,))
    merged = append_interrupts(cause, Cause[Never]((same, other)))
    assert len(merged.reasons) == 2
    assert merged.reasons[0] is first and merged.reasons[1] is other


def test_pending_interrupt_during_failure_unwind_does_not_compare_defects() -> None:
    class InterruptOnUnwind(Frame):
        kind = ANY

        def on_any(self, fiber: AnyFiber, ok: bool) -> None:
            fiber.interrupt_unsafe(7)

    first, second = ExplosiveEquality(), ExplosiveEquality()
    body = fail_cause(Cause[Never]((Die(first), Die(second))))

    def arm(fiber: AnyFiber) -> AnyEffect:
        fiber.stack.append(InterruptOnUnwind())
        return body

    exit_ = run_sync_exit(WithFiber(arm))
    assert isinstance(exit_, Failure)
    assert len(exit_.cause.defects) == 2
    assert exit_.cause.defects[0] is first and exit_.cause.defects[1] is second
    assert exit_.cause.interruptors() == frozenset({7})


@pytest.mark.asyncio
async def test_interrupt_while_awaiting_children_does_not_compare_body_defects() -> None:
    gate = Deferred[None].make_unsafe()
    first, second = ExplosiveEquality(), ExplosiveEquality()
    body = fail_cause(Cause[Never]((Die(first), Die(second))))
    root = run_fork(
        fork(ensuring(gate.await_())(never), start_immediately=True).flat_map(lambda _: body)
    )
    assert root.exit is None
    root.interrupt_unsafe(7)
    await run(gate.succeed(None))
    exit_ = root.exit
    assert isinstance(exit_, Failure)
    assert len(exit_.cause.reasons) == 3
    assert exit_.cause.defects[0] is first
    assert exit_.cause.defects[1] is second
    interrupt = exit_.cause.reasons[-1]
    assert isinstance(interrupt, Interrupt)
    assert interrupt.by == 7


@pytest.mark.parametrize("first", ["core", "fiber", "scheduler"])
def test_runtime_annotation_modules_can_load_first(first: str) -> None:
    source = REFERENCE.parents[1] / "src" / "peffect"
    script = """
import importlib
import sys
from types import ModuleType
package = ModuleType("peffect")
package.__path__ = [sys.argv[1]]
sys.modules["peffect"] = package
importlib.import_module("peffect." + sys.argv[2])
from peffect.core import Failure, StackFrame, fail
from peffect.fiber import run_fork_with
from peffect.scheduler import CurrentStackFrame, StackTrace
frame = StackFrame("root")
fiber = run_fork_with(CurrentStackFrame.context(frame).services)(fail("error"))
assert isinstance(fiber.exit, Failure)
assert fiber.exit.cause.reasons[0].annotations[StackTrace.key] is frame
"""
    child = subprocess.run(
        [sys.executable, "-c", script, str(source), first],
        capture_output=True,
        text=True,
        check=False,
    )
    assert child.returncode == 0, child.stderr


def test_reporting_failure_does_not_escape_or_poison_reentrant_observers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import logging

    def broken_report(*args: object, **kwargs: object) -> None:
        raise RuntimeError("reporter failed")

    def bad(_: Exit[object, object]) -> None:
        raise ValueError("observer failed")

    monkeypatch.setattr(logging.getLogger("asyncio"), "error", broken_report)
    run_callback(succeed(1), on_exit=bad)()
    started: list[Fiber[object, object]] = []
    events: list[str] = []
    cancel = run_callback(never, on_exit=bad, on_fiber_start=started.append)
    fiber = started[0]

    def reenter(_: Exit[object, object]) -> None:
        fiber.add_observer(lambda _: events.append("nested"))
        events.append("returned")

    fiber.add_observer(reenter)
    fiber.add_observer(lambda _: events.append("last"))
    cancel()
    assert events == ["nested", "returned", "last"]
