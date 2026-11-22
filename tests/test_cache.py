"""Cache at Effect v4 pin 289a53f7: Cache.test.ts ports, plus ownership tests for the Python
generation lifecycle (docs/lessons/10-cache.html).

Each ported test names its upstream line. Adaptations:
- `Cache.makeWith` (Exit/key-dependent TTL) is not ported. Upstream cases that need it either use
  the constant TTL that gives the same observation, or are listed in the module docstring of
  peffect.cache as unported.
- `Effect.interrupt` is `fail_cause(Cause.interrupt())`; `forkChild({ startImmediately: true })`
  is `fork(eff, start_immediately=True)`; Exit equality is checked by value or failures.
- `entry.await()` (Cache.test.ts:258) reads upstream's public Entry; Entry is private here, so a
  further `get` of the key is the third waiter.
- Internals are not read: retention is checked with weak references, expiry with `has` under a
  pinned Clock, and pending entries by whether a fresh `get` completes. Queued starts and wakes
  are forced by patching the kernel's wake-depth limit, as tests/runtime_hardening_wake_probe.py.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import math
import weakref
from collections.abc import Callable
from typing import Any, Never
from unittest.mock import patch

import pytest

from peffect import (
    Cause,
    Clock,
    ClockService,
    Deferred,
    Effect,
    Exit,
    Failure,
    Fiber,
    Latch,
    MaxOpsBeforeYield,
    Success,
    Tag,
    TagBinding,
    die,
    exit_,
    fail,
    fail_cause,
    fork,
    gen,
    never,
    on_interrupt,
    provide,
    provide_layer,
    run,
    scoped,
    sleep,
    succeed,
    suspend,
    sync,
    yield_now,
)
from peffect import cache as cache_module
from peffect import fiber as fiber_module
from peffect.cache import Cache
from peffect.core import WithFiber
from peffect.duration import Duration
from peffect.option import Some
from peffect.testing import TestClock


async def with_test_clock(body: Effect[Any, Any, Any]) -> Any:
    return await run(provide_layer(TestClock.layer())(scoped(body)))


def value_of[A](ex: Exit[A, Any] | None) -> A:
    assert isinstance(ex, Success), ex
    return ex.value


def failures_of(ex: Exit[Any, Any] | None) -> list[Any]:
    assert isinstance(ex, Failure), ex
    return ex.cause.failures


def is_interrupted(ex: Exit[Any, Any] | None) -> bool:
    return isinstance(ex, Failure) and ex.cause.is_interrupted


class Counter:
    def __init__(self) -> None:
        self.calls = 0

    def bump(self) -> int:
        self.calls += 1
        return self.calls


# -- constructors ---------------------------------------------------------------------------------


async def test_make_numeric_zero_ttl_keeps_nothing():
    """Cache.test.ts:75."""

    @gen
    def program():
        cache = yield from Cache[str, int].make(
            lookup=lambda key: succeed(len(key)), capacity=10, time_to_live=0
        )
        assert (yield from cache.get("test")) == 4
        assert (yield from cache.has("test")) is False

    await run(program())


class Service(Tag[int], key="test/cache/Service"): ...


class ServiceBinding(TagBinding[int, Service]): ...


async def test_lookup_sees_construction_context():
    """Cache.test.ts:88: a service present at make is visible to lookups; R is paid at make."""

    def lookup(_key: str):
        return Service().use()

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lookup, capacity=10)
        return (yield from cache.get("test"))

    assert await run(provide(ServiceBinding.context(42))(program())) == 42


async def test_caller_context_wins_over_construction_context():
    """Cache.ts:204-208: Context.merge(construction, caller) lets the caller's service win."""

    @gen
    def program():
        cache = yield from provide(ServiceBinding.context(1))(
            Cache[str, int].make(lookup=lambda _key: Service().use(), capacity=10)
        )
        first = yield from cache.get("a")
        second = yield from provide(ServiceBinding.context(2))(cache.get("b"))
        return first, second

    assert await run(program()) == (1, 2)


def test_invalid_time_to_live_raises_at_make():
    with pytest.raises(ValueError):
        Cache[str, int].make(lookup=lambda _key: succeed(1), capacity=1, time_to_live="soon")


def test_cache_cannot_be_constructed_directly():
    with pytest.raises(TypeError):
        Cache(lambda _key: succeed(1), 1, Duration.__new__(Duration), object())


# -- get ------------------------------------------------------------------------------------------


async def test_synchronous_zero_ttl_lookup_is_not_retained():
    """Cache.test.ts:197."""

    @gen
    def program():
        cache = yield from Cache[str, int].make(
            lookup=lambda _key: succeed(42), capacity=1, time_to_live=0
        )
        assert (yield from cache.get("key")) == 42
        assert (yield from cache.size()) == 0

    await run(program())


async def test_suspended_zero_ttl_lookup_is_removed_after_completion():
    """Cache.test.ts:208."""

    @gen
    def program():
        started = yield from Latch.make()
        gate = yield from Deferred[int].make()
        cache = yield from Cache[str, int].make(
            lookup=lambda _key: started.open().flat_map(lambda _: gate.await_()),
            capacity=1,
            time_to_live=0,
        )
        getter = yield from fork(cache.get("key"), start_immediately=True)
        yield from started.await_()
        assert (yield from cache.size()) == 1
        yield from gate.succeed(42)
        assert (yield from getter.join()) == 42
        assert (yield from cache.size()) == 0

    await run(program())


async def test_synchronously_interrupted_lookup_is_not_retained():
    """Cache.test.ts:290."""
    calls = Counter()

    def lookup(_key: str) -> Effect[int, Never, Never]:
        return suspend(lambda: succeed(42) if calls.bump() > 1 else fail_cause(Cause.interrupt()))

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lookup, capacity=1)
        assert is_interrupted((yield from exit_(cache.get("key"))))
        return value_of((yield from exit_(cache.get("key"))))

    assert await run(program()) == 42


async def test_hits_reuse_one_lookup_per_key():
    """Cache.test.ts:304-358 (hit, different keys, same key repeatedly, miss)."""
    calls: list[str] = []

    def lookup(key: str) -> Effect[int, Never, Never]:
        return sync(lambda: calls.append(key) or len(key))

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lookup, capacity=10)
        results: list[int] = []
        for k in ["a", "bb", "a", "bb", "a"]:
            results.append((yield from cache.get(k)))
        return results, (yield from cache.size())

    assert await run(program()) == ([1, 2, 1, 2, 1], 2)
    assert calls == ["a", "bb"]


async def test_miss_after_ttl_expiration_runs_lookup_again():
    """Cache.test.ts:358."""
    calls = Counter()

    @gen
    def program():
        cache = yield from Cache[str, int].make(
            lookup=lambda _key: sync(calls.bump), capacity=10, time_to_live="1 second"
        )
        assert (yield from cache.get("k")) == 1
        yield from TestClock.adjust("500 millis")
        assert (yield from cache.get("k")) == 1
        yield from TestClock.adjust("500 millis")
        assert (yield from cache.get("k")) == 2

    await with_test_clock(program())


async def test_failures_are_cached_and_shared():
    """Cache.test.ts:379, :1674, :1689, :1720."""
    calls = Counter()

    def lookup(_key: str) -> Effect[int, str, Never]:
        return suspend(lambda: fail(f"error {calls.bump()}"))

    @gen
    def program():
        cache = yield from Cache[str, int, str].make(lookup=lookup, capacity=10)
        gate = yield from Latch.make()
        waiters: list[Fiber[int, str]] = []
        for _ in range(3):
            waiters.append((yield from fork(gate.await_().flat_map(lambda _: cache.get("k")))))
        yield from gate.open()
        exits: list[Exit[int, str]] = []
        for waiter in waiters:
            exits.append((yield from waiter.await_()))
        again = yield from exit_(cache.get("k"))
        return [failures_of(e) for e in [*exits, again]]

    assert await run(program()) == [["error 1"]] * 4
    assert calls.calls == 1


@pytest.mark.parametrize("max_ops", [None, 1])
async def test_concurrent_gets_of_one_key_run_one_lookup(max_ops: int | None):
    """Cache.test.ts:391; with MaxOpsBeforeYield=1 every op boundary may switch fibers."""
    calls = Counter()

    @gen
    def program():
        cache = yield from Cache[str, int].make(
            lookup=lambda key: sync(calls.bump).flat_map(lambda _: sleep(5)).as_(len(key)),
            capacity=10,
        )
        fibers: list[Fiber[int, Never]] = []
        for _ in range(5):
            fibers.append((yield from fork(cache.get("hello"))))
        results: list[int] = []
        for f in fibers:
            results.append((yield from f.join()))
        return results

    body = program() if max_ops is None else provide(MaxOpsBeforeYield.context(max_ops))(program())
    assert await run(body) == [5] * 5
    assert calls.calls == 1


async def test_distinct_keys_look_up_concurrently():
    """Two pending keys run at once: neither lookup waits for the other."""

    @gen
    def program():
        both = yield from Latch.make()
        arrived: list[str] = []

        def lookup(key: str):
            @gen
            def go():
                arrived.append(key)
                if len(arrived) == 2:
                    yield from both.open()
                yield from both.await_()
                return key.upper()

            return go()

        cache = yield from Cache[str, str].make(lookup=lookup, capacity=10)
        a = yield from fork(cache.get("a"))
        b = yield from fork(cache.get("b"))
        return (yield from a.join()), (yield from b.join())

    assert await asyncio.wait_for(run(program()), 2) == ("A", "B")


async def test_invalidate_during_lookup_starts_a_new_generation():
    """Cache.test.ts:409: the first get keeps its lookup; the next get starts another."""
    calls = Counter()

    @gen
    def program():
        cache = yield from Cache[str, int].make(
            lookup=lambda _key: sleep(50).flat_map(lambda _: sync(calls.bump)), capacity=10
        )
        first = yield from fork(cache.get("test"))
        yield from TestClock.adjust(25)
        yield from cache.invalidate("test")
        second = yield from fork(cache.get("test"))
        yield from TestClock.adjust(100)
        return (yield from first.join()), (yield from second.join()), (yield from cache.get("test"))

    assert await with_test_clock(program()) == (1, 2, 2)
    assert calls.calls == 2


async def test_invalidated_generation_does_not_reinsert_on_completion():
    """Stale completion: its waiter gets the value, but the cache stays empty."""

    @gen
    def program():
        gate = yield from Deferred[int].make()
        cache = yield from Cache[str, int].make(lookup=lambda _key: gate.await_(), capacity=10)
        getter = yield from fork(cache.get("k"), start_immediately=True)
        yield from cache.invalidate("k")
        yield from gate.succeed(7)
        assert (yield from getter.join()) == 7
        assert (yield from cache.has("k")) is False
        assert (yield from cache.size()) == 0

    await run(program())


async def test_interrupting_one_waiter_keeps_the_others():
    """Cache.test.ts:436."""
    calls = Counter()

    @gen
    def program():
        started = yield from Latch.make()
        complete = yield from Latch.make()

        @gen
        def lookup_body():
            calls.bump()
            yield from started.open()
            yield from complete.await_()
            return 42

        cache = yield from Cache[str, int].make(lookup=lambda _key: lookup_body(), capacity=10)
        first = yield from fork(cache.get("K1"), start_immediately=True)
        yield from started.await_()
        second = yield from fork(cache.get("K1"), start_immediately=True)
        third = yield from fork(cache.get("K1"), start_immediately=True)
        yield from first.interrupt()
        yield from complete.open()
        return value_of((yield from second.await_())), value_of((yield from third.await_()))

    assert await run(program()) == (42, 42)
    assert calls.calls == 1


async def test_interrupting_a_get_option_waiter_keeps_the_lookup():
    """Cache.test.ts:462."""
    calls = Counter()

    @gen
    def program():
        started = yield from Latch.make()
        finish = yield from Latch.make()

        @gen
        def lookup_body():
            calls.bump()
            yield from started.open()
            yield from finish.await_()
            return 42

        cache = yield from Cache[str, int].make(lookup=lambda _key: lookup_body(), capacity=10)
        first = yield from fork(cache.get("key"), start_immediately=True)
        yield from started.await_()
        waiter = yield from fork(cache.get_option("key"), start_immediately=True)
        second = yield from fork(cache.get("key"), start_immediately=True)
        yield from waiter.interrupt()
        yield from finish.open()
        assert value_of((yield from first.await_())) == 42
        assert value_of((yield from second.await_())) == 42
        assert (yield from cache.get_option("key")) == Some(42)

    await run(program())
    assert calls.calls == 1


async def test_interrupting_a_get_as_its_lookup_starts_abandons_the_entry():
    """Cache.test.ts:490."""
    calls = Counter()
    interrupted: list[bool] = []

    @gen
    def program():
        started = yield from Deferred[None].make()

        def lookup(_key: str) -> Effect[str, Never, Never]:
            def first() -> Effect[str, Never, Never]:
                if calls.bump() > 1:
                    return succeed("ok")
                return (
                    started.succeed(None)
                    .flat_map(lambda _: never)
                    .pipe(on_interrupt(lambda _: sync(lambda: interrupted.append(True))))
                )

            return suspend(first)

        cache = yield from Cache[str, str].make(lookup=lookup, capacity=4)
        getter = yield from fork(cache.get("key"))
        yield from started.await_()
        yield from getter.interrupt()
        assert (yield from cache.size()) == 0
        assert interrupted == [True]
        assert (yield from cache.get("key")) == "ok"

    await run(program())
    assert calls.calls == 2


async def test_interrupting_the_last_waiter_interrupts_the_lookup():
    """Cache.test.ts:522."""
    calls = Counter()

    @gen
    def program():
        started = yield from Latch.make()
        was_interrupted = yield from Latch.make()

        def lookup(_key: str) -> Effect[int, Never, Never]:
            if calls.bump() == 1:
                return (
                    started.open()
                    .flat_map(lambda _: never)
                    .pipe(on_interrupt(lambda _: was_interrupted.open()))
                )
            return succeed(42)

        cache = yield from Cache[str, int].make(lookup=lookup, capacity=10)
        getter = yield from fork(cache.get("K1"), start_immediately=True)
        yield from started.await_()
        yield from getter.interrupt()
        yield from was_interrupted.await_()
        return (yield from cache.get("K1"))

    assert await run(program()) == 42


async def test_interrupted_lookup_does_not_remove_a_newer_set_value():
    """Cache.test.ts:548."""

    @gen
    def program():
        started = yield from Latch.make()
        was_interrupted = yield from Latch.make()
        cache = yield from Cache[str, int].make(
            lookup=lambda _key: (
                started.open()
                .flat_map(lambda _: never)
                .pipe(on_interrupt(lambda _: was_interrupted.open()))
            ),
            capacity=1,
        )
        getter = yield from fork(cache.get("key"), start_immediately=True)
        yield from started.await_()
        yield from cache.set("key", 99)
        yield from getter.interrupt()
        yield from was_interrupted.await_()
        return (yield from cache.get_success("key"))

    assert await run(program()) == Some(99)


async def test_get_during_an_abandoned_lookups_finalizer_starts_a_new_lookup():
    """Cache.test.ts:570."""
    calls = Counter()

    @gen
    def program():
        started = yield from Latch.make()
        finalizing = yield from Latch.make()
        finish_finalizer = yield from Latch.make()

        def lookup(_key: str) -> Effect[int, Never, Never]:
            def body() -> Effect[int, Never, Never]:
                n = calls.bump()
                if n > 1:
                    return succeed(n)
                return (
                    started.open()
                    .flat_map(lambda _: never)
                    .pipe(
                        on_interrupt(
                            lambda _: finalizing.open().flat_map(
                                lambda _: finish_finalizer.await_()
                            )
                        )
                    )
                )

            return suspend(body)

        cache = yield from Cache[str, int].make(lookup=lookup, capacity=10)
        getter = yield from fork(cache.get("key"), start_immediately=True)
        yield from started.await_()
        interrupter = yield from fork(getter.interrupt(), start_immediately=True)
        yield from finalizing.await_()
        fresh = yield from fork(cache.get("key"), start_immediately=True)
        yield from finish_finalizer.open()
        yield from interrupter.join()
        assert value_of((yield from fresh.await_())) == 2
        assert (yield from cache.get("key")) == 2

    await run(program())
    assert calls.calls == 2


async def test_zero_ttl_completion_does_not_remove_a_newer_set_value():
    """Cache.test.ts:268 with a constant zero TTL: set has no effect there, so the stale
    generation's removal is checked against a newer lookup generation instead."""

    @gen
    def program():
        gate = yield from Deferred[int].make()
        cache = yield from Cache[str, int].make(lookup=lambda _key: gate.await_(), capacity=4)
        stale = yield from fork(cache.get("key"), start_immediately=True)
        yield from cache.set("key", 99)
        yield from gate.succeed(1)
        assert (yield from stale.join()) == 1
        return (yield from cache.get_success("key")), (yield from cache.size())

    found, size = await run(program())
    assert found is not None and found.value == 99
    assert size == 1


# -- construction of the lookup and of its fiber --------------------------------------------------


async def test_a_raising_lookup_is_a_defect_and_caches_nothing():
    """Cache.ts:449 builds lookup(key) before publishing: a raise publishes nothing."""

    def lookup(_key: str) -> Effect[int, Never, Never]:
        raise ValueError("boom")

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lookup, capacity=4)
        ex = yield from exit_(cache.get("k"))
        return ex, (yield from cache.size())

    ex, size = await run(program())
    assert isinstance(ex, Failure) and isinstance(ex.cause.defects[0], ValueError)
    assert size == 0


def _raising_fork(_eff: Any, **_options: Any) -> Effect[Any, Never, Never]:
    raise RuntimeError("fork")


def _failing_fork(_eff: Any, **_options: Any) -> Effect[Any, Never, Never]:
    return yield_now.flat_map(lambda _: die(RuntimeError("fork")))


@pytest.mark.parametrize("broken_fork", [_raising_fork, _failing_fork])
async def test_a_failed_fork_fails_every_waiter_and_caches_nothing(
    monkeypatch: pytest.MonkeyPatch, broken_fork: Callable[..., Effect[Any, Never, Never]]
):
    """No child exists, so `ready` must still complete. `_raising_fork` raises while the fork
    effect is built, after the entry is published; `_failing_fork` lets a second caller join
    while the creator yields, then fails. Either way no waiter waits forever."""
    monkeypatch.setattr(cache_module, "fork_daemon", broken_fork)

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lambda _key: succeed(1), capacity=4)
        creator = yield from fork(cache.get("k"), start_immediately=True)
        joiner = yield from fork(cache.get("k"), start_immediately=True)
        return (
            (yield from creator.await_()),
            (yield from joiner.await_()),
            (yield from cache.size()),
        )

    creator, joiner, size = await asyncio.wait_for(run(program()), 2)
    for ex in (creator, joiner):
        assert isinstance(ex, Failure) and isinstance(ex.cause.defects[0], RuntimeError)
    assert size == 0


async def test_a_queued_lookup_start_is_interrupted_by_its_last_waiter():
    """White-box: while the getter forks, the kernel's wake-depth limit is 1, so the lookup's
    start is queued. The limit is lifted before the getter is interrupted, so the interrupt
    reaches the unstarted lookup through the creator's fork handle before its start runs. The
    fork observer commits that interrupt: the lookup never runs and nothing stays cached."""
    calls = Counter()
    queue_starts = patch.object(fiber_module, "_MAX_WAKE_DEPTH", 1)

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lambda _key: sync(calls.bump), capacity=4)
        forked = yield from Latch.make()
        getter = yield from fork(
            sync(queue_starts.start)
            .flat_map(lambda _: forked.open())
            .flat_map(lambda _: cache.get("k"))
        )
        yield from forked.await_()
        yield from sync(queue_starts.stop)
        assert calls.calls == 0, "the lookup's start must still be queued"
        yield from getter.interrupt()
        size = yield from cache.size()
        again = yield from cache.get("k")
        return (yield from getter.await_()), size, again

    try:
        getter_exit, size, again = await asyncio.wait_for(run(program()), 2)
    finally:
        with contextlib.suppress(RuntimeError):  # already stopped by the program
            queue_starts.stop()
    assert is_interrupted(getter_exit) and size == 0
    assert again == 1 and calls.calls == 1, "only the fresh generation ran the lookup"


async def test_a_waiter_interrupted_as_its_lookup_commits_keeps_the_result():
    """Same-instant cancellation: with every wake queued, the lookup commits before the queued
    interrupt reaches its only waiter. The result was committed at the lookup's publication, so
    it stays cached and the next get does not look up again."""
    calls = Counter()

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lambda _key: sync(calls.bump), capacity=4)
        forked = yield from Latch.make()
        getter = yield from fork(forked.open().flat_map(lambda _: cache.get("k")))
        yield from forked.await_()
        yield from getter.interrupt()
        return (yield from getter.await_()), (yield from cache.get("k"))

    with patch.object(fiber_module, "_MAX_WAKE_DEPTH", 1):
        getter_exit, again = await asyncio.wait_for(run(program()), 2)
    assert is_interrupted(getter_exit)
    assert again == 1 and calls.calls == 1


async def test_supervised_children_finish_before_waiters_see_the_result():
    """The waiter awaits the whole lookup fiber: a child the lookup left running is interrupted
    and its finalizer completes before the result is published (upstream addObserver order)."""
    events: list[str] = []

    @gen
    def lookup_body():
        @gen
        def child():
            yield from yield_now
            yield from yield_now
            events.append("child-finalized")

        yield from fork(never.pipe(on_interrupt(lambda _: child())), start_immediately=True)
        return 1

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lambda _key: lookup_body(), capacity=4)
        yield from cache.get("k")
        events.append("got")

    await run(program())
    assert events == ["child-finalized", "got"]


async def test_same_key_recursion_dies_instead_of_waiting_on_itself():
    holder: list[Cache[str, int]] = []

    @gen
    def program():
        direct = yield from Cache[str, int].make(lookup=lambda key: holder[0].get(key), capacity=4)
        holder.append(direct)
        first = yield from exit_(direct.get("x"))
        holder.clear()
        supervised = yield from Cache[str, int].make(
            lookup=lambda key: fork(holder[0].get(key)).flat_map(lambda f: f.join()), capacity=4
        )
        holder.append(supervised)
        second = yield from exit_(supervised.get("x"))
        return first, second

    for ex in await asyncio.wait_for(run(program()), 2):
        assert isinstance(ex, Failure)
        assert isinstance(ex.cause.defects[0], RuntimeError)


# -- capacity -------------------------------------------------------------------------------------


async def test_lru_eviction_by_insertion_and_access_order():
    """Cache.test.ts:1451, :1469, :1490."""

    @gen
    def program():
        cache = yield from Cache[str, str].make(lookup=lambda key: succeed(key), capacity=2)
        yield from cache.get("a")
        yield from cache.get("b")
        yield from cache.get("a")  # refresh a
        yield from cache.get("c")  # evicts b
        keys = yield from cache.keys()
        one = yield from Cache[str, str].make(lookup=lambda key: succeed(key), capacity=1)
        yield from one.get("x")
        yield from one.get("y")
        return keys, (yield from one.keys())

    assert await run(program()) == (["a", "c"], ["y"])


async def test_a_synchronous_result_that_is_not_kept_never_evicts_an_older_key():
    """Cache.ts:463-470 inserts and checks capacity after the fork: a lookup interrupted during
    its synchronous start is not cached and takes no capacity from the key already stored."""

    def lookup(key: str) -> Effect[int, Never, Never]:
        return fail_cause(Cause.interrupt()) if key == "b" else succeed(1)

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lookup, capacity=1)
        yield from cache.get("a")
        assert is_interrupted((yield from exit_(cache.get("b"))))
        return (yield from cache.keys())

    assert await run(program()) == ["a"]


async def test_has_does_not_touch_lru_order():
    @gen
    def program():
        cache = yield from Cache[str, str].make(lookup=lambda key: succeed(key), capacity=2)
        yield from cache.get("a")
        yield from cache.get("b")
        assert (yield from cache.has("a")) is True
        yield from cache.get("c")
        return (yield from cache.keys())

    assert await run(program()) == ["b", "c"]


async def test_evicting_a_pending_entry_keeps_its_waiters_and_does_not_reinsert():
    @gen
    def program():
        gate = yield from Deferred[str].make()
        cache = yield from Cache[str, str].make(
            lookup=lambda key: gate.await_() if key == "slow" else succeed(key), capacity=1
        )
        slow = yield from fork(cache.get("slow"), start_immediately=True)
        yield from cache.get("fast")  # evicts the pending entry
        yield from gate.succeed("done")
        return (yield from slow.join()), (yield from cache.keys())

    assert await run(program()) == ("done", ["fast"])


async def test_equal_keys_are_not_retained_on_hits():
    """Cache.test.ts:8: a hit re-inserts under the caller's key object."""

    class Key:
        def __init__(self, region: str) -> None:
            self.region = region

        def __eq__(self, other: object) -> bool:
            return isinstance(other, Key) and other.region == self.region

        def __hash__(self) -> int:
            return hash(self.region)

    refs: list[weakref.ref[Key]] = []
    calls = Counter()

    @gen
    def program():
        cache = yield from Cache[Key, int].make(lookup=lambda _key: sync(calls.bump), capacity=16)
        for _ in range(10):
            key = Key("us-east-1")
            refs.append(weakref.ref(key))
            assert (yield from cache.get(key)) == 1
            del key
        return (yield from cache.size())

    assert await run(program()) == 1
    refs.pop()  # the cache may hold the last one
    gc.collect()
    assert all(r() is None for r in refs)
    assert calls.calls == 1


async def test_a_stored_entry_releases_its_lookup_fiber():
    """A cached value keeps only its Exit: once committed, nothing the live cache holds (entry,
    fork observer, waiter rendezvous) keeps the lookup fiber alive."""
    fibers: list[weakref.ref[Fiber[Any, Any]]] = []

    def lookup(_key: str) -> Effect[int, Never, Never]:
        def record(fiber: Fiber[Any, Any]) -> Effect[int, Never, Never]:
            fibers.append(weakref.ref(fiber))
            return sleep(1).as_(5)

        return WithFiber(record)

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lookup, capacity=4)
        waiters: list[Fiber[int, Never]] = []
        for _ in range(3):
            waiters.append((yield from fork(cache.get("k"))))
        for waiter in waiters:
            yield from waiter.join()
        return cache

    cache = await run(program())
    gc.collect()
    assert fibers and fibers[0]() is None
    assert await run(cache.get_success("k")) == Some(5), "the value is still cached"


# -- TTL ------------------------------------------------------------------------------------------


async def test_fixed_ttl_expires_entries():
    """Cache.test.ts:1525, :1541, :1558."""

    @gen
    def program():
        cache = yield from Cache[str, str].make(
            lookup=lambda key: succeed(key), capacity=10, time_to_live="1 second"
        )
        yield from cache.get("k")
        yield from TestClock.adjust("999 millis")
        assert (yield from cache.has("k")) is True
        yield from TestClock.adjust("1 millis")
        assert (yield from cache.has("k")) is False
        assert (yield from cache.get_success("k")) is None

    await with_test_clock(program())


async def test_ttl_starts_when_the_lookup_completes():
    @gen
    def program():
        cache = yield from Cache[str, str].make(
            lookup=lambda key: sleep("10 seconds").as_(key), capacity=10, time_to_live="1 second"
        )
        getter = yield from fork(cache.get("k"))
        yield from TestClock.adjust("10 seconds")
        yield from getter.join()
        yield from TestClock.adjust("999 millis")
        assert (yield from cache.has("k")) is True
        yield from TestClock.adjust("1 millis")
        assert (yield from cache.has("k")) is False

    await with_test_clock(program())


async def test_infinite_ttl_never_expires():
    """Cache.test.ts:1624."""

    @gen
    def program():
        cache = yield from Cache[str, str].make(lookup=lambda key: succeed(key), capacity=10)
        yield from cache.get("k")
        yield from TestClock.adjust("1000 days")
        return (yield from cache.has("k"))

    assert await with_test_clock(program()) is True


class ManualClock:
    """A ClockService whose time moves only when a test sets `now`."""

    def __init__(self, now: float) -> None:
        self.now = now

    def current_time_millis_unsafe(self) -> float:
        return self.now

    def current_time_nanos_unsafe(self) -> int:
        return int(self.now * 1_000_000)

    def monotonic_time_nanos_unsafe(self) -> int:
        return int(self.now * 1_000_000)

    @property
    def current_time_millis(self) -> Effect[float, Never, Never]:
        return sync(lambda: self.now)

    @property
    def current_time_nanos(self) -> Effect[int, Never, Never]:
        return sync(self.current_time_nanos_unsafe)

    @property
    def monotonic_time_nanos(self) -> Effect[int, Never, Never]:
        return sync(self.monotonic_time_nanos_unsafe)

    def sleep(self, duration: Duration) -> Effect[None, Never, Never]:
        return never


async def test_ttl_is_stamped_from_the_creators_clock_not_the_lookups():
    """Cache.ts:457 reads the creating fiber's Clock; a Clock the lookup provides itself is not
    used. Expiry is checked against each caller's Clock (Cache.ts:516)."""
    creator = ManualClock(1_000)
    inner: ClockService = ManualClock(1_000_000)

    @gen
    def program():
        cache = yield from Cache[str, str].make(
            lookup=lambda key: provide(Clock.context(inner))(succeed(key)),
            capacity=4,
            time_to_live="1 second",
        )
        yield from provide(Clock.context(creator))(cache.get("k"))
        assert (yield from provide(Clock.context(ManualClock(1_999)))(cache.has("k"))) is True
        assert (yield from provide(Clock.context(ManualClock(2_000)))(cache.has("k"))) is False

    await run(program())


async def test_ttl_starts_when_the_lookup_publishes_even_if_its_waiter_wakes_late():
    """Cache.ts:449-462: TTL is stamped in the lookup fiber's exit observer. Here the lookup ends
    at t=1000, and from then on every wake is queued (wake-depth limit 1) behind a callback that
    moves the clock to t=11000. The only waiter resumes at t=11000, but expiry is still t=2000."""
    clock = ManualClock(1_000)
    queue_wakes = patch.object(fiber_module, "_MAX_WAKE_DEPTH", 1)

    def advance() -> None:
        clock.now = 11_000

    def finish_with_queued_wakes() -> None:
        asyncio.get_running_loop().call_soon(advance)  # runs before the waiter's queued wake
        queue_wakes.start()

    @gen
    def program():
        gate = yield from Deferred[str].make()
        cache = yield from Cache[str, str].make(
            lookup=lambda _key: gate.await_().tap(lambda _: sync(finish_with_queued_wakes)),
            capacity=4,
            time_to_live="1 second",
        )
        getter = yield from fork(cache.get("k"), start_immediately=True)
        yield from gate.succeed("v")
        assert (yield from getter.join()) == "v"
        yield from sync(queue_wakes.stop)
        assert clock.now == 11_000, "the waiter must resume after the clock moved"
        before = yield from provide(Clock.context(ManualClock(1_999)))(cache.has("k"))
        at = yield from provide(Clock.context(ManualClock(2_000)))(cache.has("k"))
        return before, at

    try:
        assert await run(provide(Clock.context(clock))(program())) == (True, False)
    finally:
        with contextlib.suppress(RuntimeError):  # already stopped by the program
            queue_wakes.stop()


class BrokenClock(ManualClock):
    """A ManualClock whose wall-clock read raises once `broken` is set."""

    broken = False

    def current_time_millis_unsafe(self) -> float:
        if self.broken:
            raise OSError("clock unavailable")
        return self.now


async def test_a_clock_that_raises_at_completion_still_wakes_every_waiter():
    """The TTL is read in the lookup fiber's exit observer. If that read raises, the waiters still
    get the lookup's own Exit, nothing is cached, and the error goes to the loop's exception
    handler as any raising observer's does."""
    clock = BrokenClock(1_000)
    reported: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    calls: list[str] = []

    def lookup(key: str) -> Effect[str, Never, Never]:
        calls.append(key)
        return gate.await_()

    gate = Deferred[str].make_unsafe()

    @gen
    def program():
        cache = yield from Cache[str, str].make(lookup=lookup, capacity=4, time_to_live="1 second")
        first = yield from fork(cache.get("k"), start_immediately=True)
        second = yield from fork(cache.get("k"), start_immediately=True)
        clock.broken = True
        yield from gate.succeed("v")
        joined = (yield from first.join()), (yield from second.join())
        clock.broken = False
        return joined, (yield from cache.size()), (yield from cache.get("k"))

    try:
        result = await asyncio.wait_for(run(provide(Clock.context(clock))(program())), 5)
    finally:
        loop.set_exception_handler(previous)
    assert result == (("v", "v"), 0, "v")
    assert calls == ["k", "k"], "the uncached result is looked up again"
    assert len(reported) == 1 and isinstance(reported[0]["exception"], OSError)


# -- inspection and writes ------------------------------------------------------------------------


async def test_get_option_and_get_success_never_look_up():
    """Cache.test.ts:602-718."""
    calls = Counter()

    def lookup(key: str) -> Effect[int, str, Never]:
        return suspend(lambda: fail("bad") if key == "bad" else sync(calls.bump))

    @gen
    def program():
        cache = yield from Cache[str, int, str].make(lookup=lookup, capacity=4)
        assert (yield from cache.get_option("k")) is None
        assert (yield from cache.get_success("k")) is None
        assert value_of((yield from exit_(cache.get("k")))) == 1
        assert (yield from cache.get_option("k")) == Some(1)
        assert (yield from cache.get_success("k")) == Some(1)
        yield from exit_(cache.get("bad"))
        assert failures_of((yield from exit_(cache.get_option("bad")))) == ["bad"]
        assert (yield from cache.get_success("bad")) is None

    assert isinstance(await run(exit_(program())), Success)
    assert calls.calls == 1


async def test_set_invalidate_invalidate_all_size_keys():
    """Cache.test.ts:721-1257."""

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lambda key: succeed(len(key)), capacity=3)
        yield from cache.set("a", 100)
        assert (yield from cache.get("a")) == 100
        yield from cache.get("bb")
        yield from cache.set("a", 7)  # replacing keeps a's position
        assert (yield from cache.keys()) == ["a", "bb"]
        yield from cache.invalidate("bb")
        yield from cache.invalidate("missing")
        assert (yield from cache.keys()) == ["a"]
        yield from cache.invalidate_all()
        return (yield from cache.size())

    assert await run(program()) == 0


async def test_keys_prunes_expired_entries_but_size_counts_them():
    """Cache.test.ts:1187-1300."""

    @gen
    def program():
        cache = yield from Cache[str, str].make(
            lookup=lambda key: succeed(key), capacity=10, time_to_live="1 second"
        )
        yield from cache.get("a")
        yield from TestClock.adjust("2 seconds")
        yield from cache.get("b")
        assert (yield from cache.size()) == 2
        assert (yield from cache.keys()) == ["b"]
        return (yield from cache.size())

    assert await with_test_clock(program()) == 1


async def test_set_with_zero_ttl_removes_the_key():
    """Cache.ts:820-823."""

    @gen
    def program():
        cache = yield from Cache[str, str].make(
            lookup=lambda key: succeed(key), capacity=10, time_to_live=0
        )
        yield from cache.set("a", "x")
        return (yield from cache.size())

    assert await run(program()) == 0


async def test_infinite_capacity():
    """Cache.test.ts:1505."""

    @gen
    def program():
        cache = yield from Cache[int, int].make(lookup=lambda key: succeed(key), capacity=math.inf)
        for i in range(100):
            yield from cache.get(i)
        return (yield from cache.size())

    assert await run(program()) == 100
