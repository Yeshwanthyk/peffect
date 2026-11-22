"""Inject at every operation boundary of a Cache get (Cache.ts:430-507).

Each sweep discovers the real boundaries of a run and injects once at each one; 256 bounds the
sweep and is not an expected count. After the scheduler is idle, ownership must hold whatever
the boundary: no lookup fiber is left running, a surviving waiter gets the lookup's value, one
miss runs one lookup, and a fresh get afterwards completes at once (no entry left pending).
"""

from collections.abc import Callable
from typing import Any, Never

import pytest
from test_queue_upstream import Harness
from test_suspend_exit import OperationScheduler, start

from peffect import Deferred, Effect, Failure, Fiber, Success, succeed, sync
from peffect.cache import Cache
from peffect.core import WithFiber


def sweep(scenario: Callable[[int], bool]) -> int:
    """Run scenario(at) for at = 1, 2, ... until it reports that nothing was injected."""
    for at in range(1, 257):
        if not scenario(at):
            return at - 1
    raise AssertionError("operation sweep did not exhaust within 256 boundaries")


def interrupt_waiter_at(at: int, second_waiter: bool) -> bool:
    h = Harness()
    gate = Deferred[int, Never].make_unsafe()
    lookups: list[Fiber[Any, Any]] = []

    def record(fiber: Fiber[Any, Any]) -> Effect[int, Never, Never]:
        lookups.append(fiber)
        return gate.await_()

    cache = h.value(Cache[str, int].make(lookup=lambda _key: WithFiber(record), capacity=4))
    target: list[Fiber[Any, Any]] = []
    seen = 0

    def boundary(fiber: Fiber[Any, Any]) -> bool:
        nonlocal seen
        if fiber not in target:
            return False
        seen += 1
        if seen == at:
            fiber.interrupt_unsafe(991)
            return True
        return False

    def tagged(fiber: Fiber[Any, Any]) -> Effect[int, Never, Never]:
        target.append(fiber)
        return cache.get("k")

    scheduler = OperationScheduler(boundary)
    waiter = start(WithFiber(tagged), scheduler)
    other = start(cache.get("k"), scheduler) if second_waiter else None
    scheduler.flush()
    gate.done_unsafe(succeed(7))
    scheduler.flush()

    assert waiter.exit is not None, (at, "waiter never ended")
    if isinstance(waiter.exit, Failure):
        assert waiter.exit.cause.is_interrupted, (at, waiter.exit)
    else:
        assert waiter.exit.value == 7, (at, waiter.exit)
    if other is not None:
        assert isinstance(other.exit, Success) and other.exit.value == 7, (at, other.exit)
        assert len(lookups) <= 2, (at, "only an abandoned generation may be replaced")
    assert all(f.exit is not None for f in lookups), (at, "a lookup fiber leaked")
    # A pending entry left behind would make this get join a lookup that never commits.
    assert h.value(cache.get("k")) == 7, (at, "an entry was left pending")
    return seen >= at


@pytest.mark.parametrize("second_waiter", [False, True])
def test_interrupting_a_waiter_at_every_boundary_keeps_one_owner(second_waiter: bool):
    assert sweep(lambda at: interrupt_waiter_at(at, second_waiter)) > 0


def second_miss_at(at: int) -> bool:
    h = Harness()
    calls: list[str] = []
    cache = h.value(
        Cache[str, int].make(lookup=lambda key: sync(lambda: calls.append(key) or 1), capacity=4)
    )
    seen = 0
    late: list[Fiber[int, Never]] = []

    def boundary(_: Fiber[Any, Any]) -> bool:
        nonlocal seen
        seen += 1
        if seen == at and not late:
            late.append(h.spawn(cache.get("k")))
            return True
        return False

    scheduler = OperationScheduler(boundary)
    first = start(cache.get("k"), scheduler)
    scheduler.flush()
    h.pump()
    assert isinstance(first.exit, Success) and first.exit.value == 1, at
    if late:
        assert isinstance(late[0].exit, Success) and late[0].exit.value == 1, at
        assert calls == ["k"], (at, calls)
    return bool(late)


def test_a_second_miss_at_every_boundary_of_the_first_runs_one_lookup():
    assert sweep(second_miss_at) > 0
