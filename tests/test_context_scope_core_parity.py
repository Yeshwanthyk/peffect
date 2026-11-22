"""Context capture and Scope.use at the pinned Effect v4 revision."""

import json
import shutil
import subprocess
from pathlib import Path
from typing import Never

import pytest

from peffect import (
    Context,
    Die,
    Effect,
    Exit,
    Fail,
    Reference,
    Scope,
    Success,
    Tag,
    TagBinding,
    async_,
    die,
    exit_,
    fail,
    gen,
    provide,
    run,
    run_exit,
    run_fork,
    succeed,
    sync,
)
from peffect.context import MissingService, context, context_with, get_unsafe
from peffect.fiber import run_fork_with as run_with_map
from peffect.scope import use_scope

PARITY = Path(__file__).resolve().parent.parent / "examples" / "parity"


class Value(Tag[str], key="parity/core/Value"): ...


class ValueBinding(TagBinding[str, Value]): ...


class Other(Tag[int], key="parity/core/Other"): ...


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the Context and Scope reference needs bun (examples/parity/README.md)")
    done = subprocess.run(
        [bun, "run", "context_scope_core_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    parsed: dict[str, object] = json.loads(done.stdout)
    return parsed


def show(exit: Exit[object, object]) -> list[object]:
    if isinstance(exit, Success):
        return ["success", exit.value]
    reasons: list[object] = []
    for reason in exit.cause.reasons:
        if isinstance(reason, Fail):
            reasons.append(f"fail:{reason.error}")
        elif isinstance(reason, Die):
            reasons.append(f"die:{reason.defect}")
        else:
            reasons.append("interrupt")
    return reasons


async def test_context_capture_callback_and_restore_match_vendor(vendor: dict[str, object]):
    @gen
    def inside():
        captured = yield from Value.capture_context()
        callback = yield from context_with(lambda ctx: succeed(get_unsafe(ctx, Value)))
        added = Other.add_to(captured, 2)
        merged = added.merge(ValueBinding.context("right"))
        return [get_unsafe(captured, Value), callback, Value.get(merged), get_unsafe(merged, Other)]

    @gen
    def program():
        before = yield from Value()
        values = yield from provide(ValueBinding.context("inner"))(inside())
        after = yield from Value()
        return [before, *values, after]

    assert await run(provide(ValueBinding.context("outer"))(program())) == vendor["context"]


async def test_snapshot_is_immutable_even_with_a_writable_root_map():
    raw = {Value.key: "before"}
    outcome = await run(run_with_map(raw)(context()).await_())
    assert isinstance(outcome, Success)
    snapshot = outcome.value
    raw[Value.key] = "after"
    assert get_unsafe(snapshot, Value) == "before"
    assert dict(snapshot.services) == {Value.key: "before"}


async def test_capture_checks_stored_reference_without_forcing_default():
    calls: list[str] = []

    class Setting(Reference[str | None], key="parity/core/Setting"):
        @classmethod
        def default(cls) -> str:
            calls.append("default")
            return "fallback"

    class SettingBinding(TagBinding[str | None, Setting]): ...

    snapshot = await run(context())
    assert Setting.key not in snapshot.services
    missing = await run(run_with_map({})(Setting.capture_context()).await_())
    assert show(missing) == [f"die:{MissingService(Setting)}"]
    given = await run(provide(SettingBinding.context(None))(Setting.capture_context()))
    assert Setting.key in given.services
    assert Setting.get(given) is None
    assert calls == []


@pytest.mark.parametrize("mode", ["success", "failure", "interrupt", "cleanup_failure"])
async def test_scope_use_exit_and_restoration_match_vendor(vendor: dict[str, object], mode: str):
    outer = Scope.make_unsafe()
    inner = Scope.make_unsafe()
    events: list[object] = []

    def release(ex: Exit[object, object]):
        def read(ctx: Context[Never]):
            events.append(["cleanup", get_unsafe(ctx, Scope) is outer, show(ex)])
            return die(RuntimeError("cleanup")) if mode == "cleanup_failure" else succeed(None)

        return context_with(read)

    @gen
    def body():
        installed = yield from Scope().use()
        events.append(["body", installed is inner])
        yield from Scope.add_finalizer_exit(inner, release)
        if mode == "interrupt":
            park: Effect[None, Never, Never] = async_(lambda _: None)
            yield from park
        if mode != "success":
            return (yield from fail("body"))
        return "value"

    fiber = run_fork(Scope.provide(outer)(use_scope(inner, body())))
    if mode == "interrupt":
        await run(fiber.interrupt())
    result = await run(fiber.await_())
    await run(Scope.close(inner, Success("later")))
    assert {"events": events, "exit": show(result)} == vendor[mode]


async def test_use_of_closed_scope_matches_vendor(vendor: dict[str, object]):
    inner = Scope.make_unsafe()
    events: list[object] = []
    await run(Scope.close(inner, await run_exit(fail("original"))))

    @gen
    def body():
        installed = yield from Scope().use()
        events.append(["body", installed is inner])
        yield from Scope.add_finalizer_exit(
            inner, lambda ex: sync(lambda: events.append(["late", show(ex)]))
        )
        return "value"

    result = await run_exit(use_scope(inner, body()))
    assert {"events": events, "exit": show(result)} == vendor["already_closed"]


async def test_scope_provide_leaves_closing_to_the_caller(vendor: dict[str, object]):
    inner = Scope.make_unsafe()
    events: list[str] = []
    register = Scope.add_finalizer(inner, sync(lambda: events.append("cleanup")))
    await run(Scope.provide(inner)(register))
    before_close = list(events)
    await run(Scope.close(inner, Success(None)))
    assert [before_close, events] == vendor["provide_only"]


async def test_context_callback_propagates_typed_failure():
    result = await run(exit_(context_with(lambda _: fail("callback"))))
    assert show(result) == ["fail:callback"]
