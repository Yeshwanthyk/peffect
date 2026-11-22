"""fork_daemon(..., on_exit=cb): a synchronous exit observer registered before the child starts.

Effect v4 Cache.ts:449 calls `fiber.addObserver` right after `forkUnsafe`; in JS the child's
synchronous first slice can't finish before that line runs its observer check. Here the observer
is registered by `_start` before either startup path, so a child that ends synchronously, or is
interrupted before its queued start, still reports. Publication and callback isolation are the
existing `Fiber._publish` / `_notify_observer`: the observer runs once, after the child's
supervised children end, and a raising observer is reported without changing the Exit.
"""

import asyncio
from typing import Any, Never

import pytest

from peffect import (
    Deferred,
    Effect,
    Exit,
    Failure,
    Fiber,
    Success,
    fork,
    fork_daemon,
    gen,
    never,
    on_interrupt,
    run,
    succeed,
    sync,
    yield_now,
)


def is_interrupted(ex: Exit[Any, Any] | None) -> bool:
    return isinstance(ex, Failure) and ex.cause.is_interrupted


async def test_a_synchronous_child_reports_before_fork_returns():
    seen: list[Exit[int, Never]] = []

    @gen
    def program():
        fiber = yield from fork_daemon(succeed(1), start_immediately=True, on_exit=seen.append)
        reported_before_return = list(seen)
        return reported_before_return, (yield from fiber.await_())

    before, joined = await run(program())
    assert len(before) == 1 and isinstance(before[0], Success) and before[0].value == 1
    assert len(seen) == 1 and seen[0] is joined


@pytest.mark.parametrize("start_immediately", [True, False])
async def test_an_async_child_reports_once_when_it_publishes(start_immediately: bool):
    seen: list[Exit[int, Never]] = []

    @gen
    def program():
        gate = yield from Deferred[int].make()
        fiber = yield from fork_daemon(
            gate.await_(), start_immediately=start_immediately, on_exit=seen.append
        )
        yield from yield_now
        assert seen == [], "the observer must wait for the child's publication"
        yield from gate.succeed(7)
        joined = yield from fiber.await_()
        yield from fiber.interrupt()  # a late interrupt neither republishes nor re-notifies
        return joined

    joined = await run(program())
    assert len(seen) == 1 and seen[0] is joined
    assert isinstance(joined, Success) and joined.value == 7


async def test_a_queued_child_interrupted_before_its_start_reports_the_interrupt():
    seen: list[Exit[int, Never]] = []
    ran: list[bool] = []

    @gen
    def program():
        fiber = yield from fork_daemon(
            sync(lambda: ran.append(True)).as_(1), start_immediately=False, on_exit=seen.append
        )
        assert seen == [] and ran == []
        yield from fiber.interrupt()
        yield from yield_now  # the queued start now runs as a no-op
        return (yield from fiber.await_())

    joined = await run(program())
    assert ran == [], "the child's body never ran"
    assert len(seen) == 1 and seen[0] is joined and is_interrupted(joined)


async def test_the_observer_runs_after_the_childs_supervised_children_end():
    events: list[str] = []

    @gen
    def grandchild():
        yield from never

    @gen
    def child():
        yield from fork(
            grandchild().pipe(on_interrupt(lambda _: sync(lambda: events.append("grandchild")))),
            start_immediately=True,
        )
        return 3

    def observe(ex: Exit[int, Never]) -> None:
        events.append(f"observer {ex.value if isinstance(ex, Success) else ex}")

    @gen
    def program():
        fiber = yield from fork_daemon(child(), on_exit=observe)
        return (yield from fiber.join())

    assert await run(program()) == 3
    assert events == ["grandchild", "observer 3"]


async def test_a_raising_observer_is_reported_and_leaves_the_exit_unchanged():
    reported: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))

    def explode(_: Exit[int, Never]) -> None:
        raise ValueError("observer")

    @gen
    def program():
        gate = yield from Deferred[int].make()
        fiber: Fiber[int, Never] = yield from fork_daemon(gate.await_(), on_exit=explode)
        waiter = yield from fork(fiber.join(), start_immediately=True)
        yield from gate.succeed(9)
        return (yield from waiter.join()), (yield from fiber.join())

    try:
        assert await run(program()) == (9, 9)
    finally:
        loop.set_exception_handler(previous)
    assert len(reported) == 1
    assert reported[0]["message"] == "peffect fiber observer failed"
    assert isinstance(reported[0]["exception"], ValueError)


def test_the_observer_is_typed_by_the_childs_exit():
    def program() -> Effect[Fiber[int, str], Never, Never]:
        def observe(ex: Exit[int, str]) -> None:
            del ex

        return fork_daemon(succeed(1), on_exit=observe)

    assert program() is not None
