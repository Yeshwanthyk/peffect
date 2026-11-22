"""Collection, fiber-handle and runner behavior against the pinned Effect v4 runtime."""

import asyncio
import gc
import json
import shutil
import subprocess
import threading
import weakref
from collections.abc import Callable
from pathlib import Path
from typing import Literal, Never

import pytest
from hypothesis import given
from hypothesis import strategies as st

from peffect import (
    Effect,
    Exit,
    Failure,
    FailureError,
    Fiber,
    Layer,
    ManagedRuntime,
    Success,
    Tag,
    TagBinding,
    async_,
    die,
    fail,
    fork,
    fork_daemon,
    gen,
    never,
    provide,
    run,
    run_exit,
    run_fork,
    sleep,
    succeed,
    sync,
    yield_now,
)
from peffect.core import WithFiber
from peffect.deferred import Deferred
from peffect.fiber import (
    AsyncFiberError,
    MixedScheduler,
    Observer,
    SchedulerDispatcher,
    SchedulerService,
    await_exit,
    for_each,
    interrupt_all_as,
    interrupt_as,
    join_all,
    race,
    race_first,
    run_callback,
    run_sync,
    run_sync_exit,
    with_dispatcher,
)
from peffect.fiber import (
    all as all_effects,
)
from peffect.result import Failure as ResultFailure
from peffect.result import Success as ResultSuccess
from peffect.scheduler import Scheduler


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    bun = shutil.which("bun")
    assert bun is not None, "the fiber-core reference requires Bun"
    output = subprocess.run(
        [bun, "run", "fiber_core_reference.ts"],
        cwd=Path(__file__).resolve().parents[1] / "examples" / "parity",
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    result: dict[str, object] = json.loads(output.stdout)
    return result


async def test_collection_shapes_and_result_channel(vendor: dict[str, object]):
    assert await run(all_effects({"b": succeed(2), "a": succeed(1)})) == {"b": 2, "a": 1}
    assert await run(all_effects([fail("typed"), succeed(2)], mode="result")) == [
        ResultFailure("typed"),
        ResultSuccess(2),
    ]
    assert await run(all_effects({}, mode="result")) == {}
    assert await run(all_effects([], concurrency="unbounded")) == []
    assert await run(all_effects([], concurrency="unbounded", discard=True)) is None
    record = await run(
        all_effects(
            {"b": fail("typed"), "a": succeed(2)},
            mode="result",
            concurrency=2,
        )
    )
    assert [
        [
            key,
            ["success", item.success]
            if isinstance(item, ResultSuccess)
            else ["failure", item.failure],
        ]
        for key, item in record.items()
    ] == vendor["result"]
    assert [
        await run(all_effects([])),
        await run(all_effects({})),
        await run(all_effects([], concurrency="unbounded", discard=True)) is None,
    ] == vendor["empty"]

    problem = RuntimeError("defect")
    outcome = await run_exit(all_effects([fail("typed"), die(problem)], mode="result"))
    assert isinstance(outcome, Failure)
    assert outcome.cause.defects == [problem]


@pytest.mark.parametrize("concurrency", [1, 2])
async def test_discard_releases_values_before_traversal_ends(concurrency: int):
    class Payload:
        pass

    refs: list[weakref.ReferenceType[Payload]] = []
    parked = Deferred[None, Never]()

    def allocate() -> Payload:
        value = Payload()
        refs.append(weakref.ref(value))
        return value

    def step(item: int, _: int) -> Effect[object, Never, Never]:
        return sync(allocate) if item == 0 else parked.await_()

    fiber = run_fork(for_each(range(2), step, discard=True, concurrency=concurrency))
    try:
        assert fiber.exit is None
        gc.collect()
        assert len(refs) == 1 and refs[0]() is None
    finally:
        await run(parked.succeed(None))
    outcome = await run(fiber.await_())
    assert isinstance(outcome, Success) and outcome.value is None


@pytest.mark.parametrize("concurrency", [1, 2])
async def test_iteration_timing_and_admission(concurrency: int, vendor: dict[str, object]):
    events: list[str] = []

    def items():
        for item in range(3):
            events.append(f"read:{item}")
            yield item

    def step(item: int, _: int) -> Effect[None, Never, Never]:
        events.append(f"start:{item}")
        return never.ensuring(sync(lambda: events.append(f"cleanup:{item}")))

    fiber = run_fork(for_each(items(), step, concurrency=concurrency, discard=True))
    before = list(events)
    try:
        assert fiber.exit is None
    finally:
        await run(fiber.interrupt())
    assert [before, sorted(events[len(before) :])] == vendor[f"traverse:{concurrency}"]


async def test_all_failure_waits_for_sibling_cleanup(vendor: dict[str, object]):
    gate = Deferred[None, Never]()
    cleanup_gate = Deferred[None, Never]()
    log: list[str] = []
    first = never.ensuring(
        sync(lambda: log.append("cleanup:start")).flat_map(
            lambda _: cleanup_gate.await_().map(lambda _: log.append("cleanup:end"))
        )
    )
    second = gate.await_().flat_map(lambda _: fail("boom"))
    group = run_fork(
        all_effects(
            [first, second, sync(lambda: log.append("extra"))],
            concurrency=2,
        )
    )
    gate.done_unsafe(succeed(None))
    before = [group.exit is None, list(log)]
    cleanup_gate.done_unsafe(succeed(None))
    outcome = await run(group.await_())
    assert isinstance(outcome, Failure)
    assert [before, log, {"_id": "Option", "_tag": "Some", "value": outcome.cause.failures[0]}] == (
        vendor["failure"]
    )


@given(
    st.lists(st.tuples(st.integers(), st.one_of(st.integers(), st.text())), max_size=16),
    st.integers(min_value=1, max_value=5),
)
def test_result_collection_preserves_positions_under_generated_completion_orders(
    entries: list[tuple[int, int | str]],
    concurrency: int,
):
    async def exercise() -> None:
        gates = [Deferred[int, str]() for _ in entries]
        group = run_fork(
            all_effects(
                [gate.await_() for gate in gates],
                concurrency=concurrency,
                mode="result",
            )
        )
        for index in sorted(range(len(entries)), key=lambda index: entries[index][0]):
            _, value = entries[index]
            gates[index].done_unsafe(succeed(value) if isinstance(value, int) else fail(value))
        expected = [
            ResultSuccess(value) if isinstance(value, int) else ResultFailure(value)
            for _, value in entries
        ]
        assert isinstance(group.exit, Success)
        assert group.exit.value == expected

    asyncio.run(exercise())


async def test_join_observes_later_failure_and_returns_successes_in_input_order(
    vendor: dict[str, object],
):
    first = run_fork(never)
    failed = run_fork(fail("later slot"))
    joined = run_fork(join_all([first, failed]))
    try:
        assert [joined.exit is None, first.exit is None] == vendor["joinFailure"]
        assert isinstance(joined.exit, Failure) and joined.exit.cause.failures == ["later slot"]
    finally:
        await run(first.interrupt())

    gate = Deferred[int, Never]()
    left = run_fork(gate.await_())
    right = run_fork(succeed(2))
    ordered = run_fork(join_all([left, right]))
    gate.done_unsafe(succeed(1))
    assert await run(ordered.join()) == vendor["joinOrder"]
    assert await run(join_all([])) == []


@pytest.mark.parametrize("cancel", [False, True])
async def test_ended_join_releases_observers_without_interrupting_live_targets(cancel: bool):
    class Payload:
        pass

    payload = Payload()
    held = weakref.ref(payload)
    first = run_fork(succeed(payload))
    parked = run_fork(never)
    gate = Deferred[None, Never]()
    failed = run_fork(gate.await_().flat_map(lambda _: fail("boom")))
    waiter = run_fork(join_all(iter([first, parked, failed])))
    del payload, first
    assert held() is not None
    try:
        if cancel:
            await run(waiter.interrupt())
            assert failed.exit is None
        else:
            gate.done_unsafe(succeed(None))
        assert isinstance(waiter.exit, Failure)
        assert parked.exit is None
        gc.collect()
        assert held() is None
    finally:
        await run(parked.interrupt())
        await run(failed.interrupt())


async def test_interrupt_as_signals_all_before_waiting(vendor: dict[str, object]):
    cleanup_gate = Deferred[None, Never]()
    log: list[str] = []

    def target(label: str):
        return run_fork(
            never.ensuring(
                sync(lambda: log.append(label)).flat_map(lambda _: cleanup_gate.await_())
            )
        )

    one = target("one")
    two = target("two")
    call = run_fork(interrupt_all_as(iter([one, two]), 73))
    before = [call.exit is None, list(log)]
    cleanup_gate.done_unsafe(succeed(None))
    await run(call.join())
    outcome = await run(one.await_())
    assert isinstance(outcome, Failure)
    assert [before, sorted(outcome.cause.interruptors())] == vendor["interruptAs"]
    assert isinstance(two.exit, Failure) and two.exit.cause.interruptors() == {73}

    single = run_fork(never)
    await run(interrupt_as(single, None))
    assert isinstance(single.exit, Failure)
    assert single.exit.cause.is_interrupted and not single.exit.cause.interruptors()


async def test_callback_runner_order_and_once_only_exit(vendor: dict[str, object]):
    log: list[str] = []

    def observe(outcome: Exit[object, object]) -> None:
        assert isinstance(outcome, Failure)
        log.append(f"interrupt:{next(iter(outcome.cause.interruptors()))}")

    cancel = run_callback(
        never.ensuring(sync(lambda: log.append("cleanup"))),
        on_fiber_start=lambda _: log.append("start"),
        on_exit=observe,
    )
    log.append("returned")
    cancel(73)
    cancel(74)
    run_callback(
        succeed(1),
        on_fiber_start=lambda _: log.append("unexpected start"),
        on_exit=lambda outcome: log.append(
            f"sync:{outcome.value}" if isinstance(outcome, Success) else "unexpected failure"
        ),
    )
    log.append("returned again")
    assert log == vendor["callback"]


async def test_run_options_forward_to_root_fiber():
    loop = asyncio.get_running_loop()
    events: list[object] = []

    def enqueue(task: Callable[[], None]) -> Callable[[], None]:
        events.append("scheduled")
        return loop.call_soon(task).cancel

    result = await run(
        yield_now.as_(3),
        scheduler=MixedScheduler(set_immediate=enqueue),
        uninterruptible=True,
        on_fiber_start=lambda fiber: events.append(fiber.interruptible),
    )
    assert result == 3
    assert events == ["scheduled", False]


class Value(Tag[int], key="parity/fiber/Value"): ...


class ValueBinding(TagBinding[int, Value]): ...


async def test_managed_callback_observes_cold_warm_and_disposed_requests():
    runtime = ManagedRuntime.make(Layer.succeed(ValueBinding, 42))
    outcomes: list[Exit[int, Never]] = []
    try:
        runtime.run_callback(Value().use(), on_exit=outcomes.append)
        runtime.run_callback(Value().use(), on_exit=outcomes.append)
        assert [outcome.value for outcome in outcomes if isinstance(outcome, Success)] == [42, 42]
    finally:
        await runtime.dispose()
    runtime.run_callback(Value().use(), on_exit=outcomes.append)
    assert isinstance(outcomes[-1], Failure)
    assert [str(error) for error in outcomes[-1].cause.defects] == ["ManagedRuntime disposed"]


def test_sync_runner_flushes_root_without_a_loop_and_squashes_typed_failures(
    vendor: dict[str, object],
):
    assert run_sync(yield_now.as_(3)) == vendor["syncValue"]
    ready = succeed(3)
    assert run_sync_exit(ready) is ready
    with pytest.raises(FailureError):
        run_sync(fail("typed"))

    effect: Effect[int, Never, Never] = sync(lambda: 0)
    for _ in range(10_000):
        effect = effect.map(lambda n: n + 1)
    assert run_sync(effect) == 10_000


async def test_sync_runner_inside_loop_flushes_only_the_root_dispatcher(vendor: dict[str, object]):
    log: list[str] = []
    scheduled = asyncio.get_running_loop().call_soon(log.append, "other")
    try:
        assert run_sync(yield_now.as_(3)) == vendor["syncValue"]
        assert log == []
    finally:
        scheduled.cancel()


async def test_sync_runner_does_not_create_a_dispatcher_for_a_parked_root(
    vendor: dict[str, object],
):
    attempts: list[str] = []
    roots: list[Fiber[object, object]] = []

    class UnusedDispatcher:
        def flush(self) -> None:
            raise RuntimeError("unused dispatcher flushed")

        def schedule_task(self, task: Callable[[], None], priority: int) -> None:
            raise AssertionError("park should not schedule")

    class ParkScheduler:
        execution_mode: Literal["sync"] = "sync"

        def make_dispatcher(self) -> UnusedDispatcher:
            attempts.append("created")
            return UnusedDispatcher()

        def should_yield(self, fiber: Fiber[object, object]) -> bool:
            return False

    scheduler: SchedulerService = ParkScheduler()
    effect = provide(Scheduler.context(scheduler))(
        WithFiber(lambda fiber: sync(lambda: roots.append(fiber)).flat_map(lambda _: never))
    )
    try:
        outcome = run_sync_exit(effect)
        assert isinstance(outcome, Failure)
        assert isinstance(outcome.cause.defects[0], AsyncFiberError)
        assert outcome.cause.defects[0].fiber is roots[0]
        assert [attempts, "AsyncFiberError"] == vendor["unusedDispatcher"]
    finally:
        if roots:
            await run(roots[0].interrupt())


def test_exited_sync_call_hands_off_other_dispatchers_to_the_caller(vendor: dict[str, object]):
    @gen
    def program():
        child = yield from fork(yield_now.as_(7))
        return (yield from child.join())

    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(program())
    error = boundary.value
    assert error.fiber.exit is None
    result = asyncio.run(error.await_exit())
    assert isinstance(result, Success) and result.value == vendor["syncChild"]


async def test_sync_boundary_leaves_masked_cleanup_owned_by_caller(vendor: dict[str, object]):
    gate = Deferred[None, Never]()
    started = Deferred[None, Never]()
    log: list[str] = []
    cleanup = (
        sync(lambda: log.append("cleanup:start"))
        .flat_map(lambda _: started.succeed(None))
        .flat_map(lambda _: gate.await_())
        .map(lambda _: log.append("cleanup:end"))
    )
    exit_ = run_sync_exit(never.ensuring(cleanup))
    assert isinstance(exit_, Failure)
    error = exit_.cause.defects[0]
    assert isinstance(error, AsyncFiberError)
    before = [error.fiber.exit is None, list(log)]
    closing = asyncio.create_task(error.interrupt())
    try:
        await run(started.await_())
        during = [error.fiber.exit is None, list(log)]
        assert not closing.done()
    finally:
        gate.done_unsafe(succeed(None))
        await closing
    assert isinstance(error.fiber.exit, Failure)
    assert [before, during, log, "Failure"] == vendor["syncBoundary"]


async def test_await_exit_second_cancel_detaches_observer_during_masked_cleanup(
    monkeypatch: pytest.MonkeyPatch,
):
    gate = Deferred[None, Never]()
    started = Deferred[None, Never]()
    fiber = run_fork(never.ensuring(started.succeed(None).flat_map(lambda _: gate.await_())))
    registered = asyncio.Event()
    detached: list[bool] = []
    original = Fiber[object, object].add_observer

    def capture(self: Fiber[object, object], callback: Observer) -> Callable[[], None]:
        remove = original(self, callback)
        if self is not fiber:
            return remove
        registered.set()

        def detach() -> None:
            remove()
            detached.append(True)

        return detach

    monkeypatch.setattr(Fiber, "add_observer", capture)
    waiter = asyncio.create_task(await_exit(fiber))
    try:
        await registered.wait()
        waiter.cancel()
        await run(started.await_())
        assert fiber.exit is None and not waiter.done()

        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert fiber.exit is None
        assert detached == [True]
    finally:
        gate.done_unsafe(succeed(None))
    assert isinstance(fiber.exit, Failure) and fiber.exit.cause.is_interrupted_only


def test_sync_boundary_outside_loop_hands_async_cleanup_to_caller_loop():
    released: list[bool] = []
    cleanup = sleep(1).map(lambda _: released.append(True))
    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(never.ensuring(cleanup))
    assert boundary.value.fiber.exit is None and released == []
    asyncio.run(boundary.value.interrupt())
    outcome = boundary.value.fiber.exit
    assert isinstance(outcome, Failure) and outcome.cause.is_interrupted_only
    assert released == [True]


@pytest.mark.parametrize("kind", ["sequential", "concurrent", "managed"])
def test_sync_boundary_claims_caller_loop_before_a_foreign_thread_can_resume_it(kind: str):
    callbacks: list[Callable[[Effect[int, Never, Never]], None]] = []

    def register(resume: Callable[[Effect[int, Never, Never]], None]) -> None:
        callbacks.append(resume)

    resumed_on: list[asyncio.AbstractEventLoop] = []

    def record(n: int) -> int:
        resumed_on.append(asyncio.get_running_loop())
        return n

    effect = async_(register).map(record)
    runtime = ManagedRuntime.make(Layer.effect(ValueBinding, effect)) if kind == "managed" else None
    with pytest.raises(AsyncFiberError) as boundary:
        if runtime is None:
            concurrency = 2 if kind == "concurrent" else 1
            run_sync(for_each([effect], lambda item, _: item, concurrency=concurrency))
        else:
            runtime.run_sync(Value().use())

    async def adopt():
        owner = asyncio.get_running_loop()
        worker = threading.Thread(target=callbacks[0], args=(succeed(7),))
        completion = asyncio.create_task(boundary.value.await_exit())
        owner.call_soon(worker.start)
        try:
            result = await asyncio.wait_for(completion, 1)
            assert isinstance(result, Success), result
            assert result.value == (7 if runtime is not None else [7])
            assert resumed_on == [owner]
        finally:
            await asyncio.to_thread(worker.join)
            if runtime is not None:
                await runtime.dispose()

    asyncio.run(adopt())


@pytest.mark.parametrize("queued", [False, True])
def test_managed_sync_handoff_can_finish_the_shared_build_from_the_second_waiter(queued: bool):
    callbacks: list[Callable[[Effect[int, Never, Never]], None]] = []
    resumed_on: list[asyncio.AbstractEventLoop] = []

    def register(resume: Callable[[Effect[int, Never, Never]], None]) -> None:
        callbacks.append(resume)

    def record(n: int) -> int:
        resumed_on.append(asyncio.get_running_loop())
        return n

    build = (yield_now.as_(42) if queued else async_(register)).map(record)
    runtime = ManagedRuntime.make(Layer.effect(ValueBinding, build))
    with pytest.raises(AsyncFiberError) as first:
        runtime.run_sync(Value().use())
    with pytest.raises(AsyncFiberError) as second:
        runtime.run_sync(Value().use())

    async def adopt() -> None:
        loop = asyncio.get_running_loop()
        completion = asyncio.create_task(second.value.await_exit())
        worker = None
        if not queued:
            assert len(callbacks) == 1
            worker = threading.Thread(target=callbacks[0], args=(succeed(42),))
            loop.call_soon(worker.start)
        try:
            result = await asyncio.wait_for(completion, 1)
            assert isinstance(result, Success) and result.value == 42
            initial = first.value.fiber.exit
            assert isinstance(initial, Success) and initial.value == 42
            assert resumed_on == [loop]
        finally:
            if worker is not None:
                await asyncio.to_thread(worker.join)
            await runtime.dispose()

    asyncio.run(adopt())


@pytest.mark.parametrize("first_exit", [False, True])
def test_sync_race_handoff_claims_foreign_resume_and_awaits_loser_cleanup(first_exit: bool):
    callbacks: list[Callable[[Effect[int, Never, Never]], None]] = []
    resumed_on: list[asyncio.AbstractEventLoop] = []
    cleaned: list[bool] = []

    def register(resume: Callable[[Effect[int, Never, Never]], None]) -> None:
        callbacks.append(resume)

    def record(n: int) -> int:
        resumed_on.append(asyncio.get_running_loop())
        return n

    winner = async_(register).map(record)
    loser = never.ensuring(sleep(1).map(lambda _: cleaned.append(True)))
    with pytest.raises(AsyncFiberError) as boundary:
        run_sync((race_first if first_exit else race)(winner, loser))

    async def adopt() -> None:
        loop = asyncio.get_running_loop()
        worker = threading.Thread(target=callbacks[0], args=(succeed(7),))
        completion = asyncio.create_task(boundary.value.await_exit())
        loop.call_soon(worker.start)
        try:
            result = await asyncio.wait_for(completion, 1)
            assert isinstance(result, Success) and result.value == 7
            assert resumed_on == [loop]
            assert cleaned == [True]
        finally:
            await asyncio.to_thread(worker.join)

    asyncio.run(adopt())


def test_sync_handoff_preserves_the_dispatch_order_of_queued_racers():
    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(race_first(yield_now.as_(1), yield_now.as_(2)))
    result = asyncio.run(boundary.value.await_exit())
    assert isinstance(result, Success) and result.value == 1


@pytest.mark.parametrize("start_on_other_loop", [False, True])
def test_managed_sync_handoff_rejects_another_loop_without_binding_the_waiter(
    start_on_other_loop: bool,
):
    callbacks: list[Callable[[Effect[int, Never, Never]], None]] = []

    def register(resume: Callable[[Effect[int, Never, Never]], None]) -> None:
        callbacks.append(resume)

    runtime = ManagedRuntime.make(Layer.effect(ValueBinding, async_(register)))
    with pytest.raises(AsyncFiberError) as first:
        runtime.run_sync(Value().use())

    def second_waiter() -> AsyncFiberError:
        with pytest.raises(AsyncFiberError) as second:
            runtime.run_sync(Value().use())
        return second.value

    outside_waiter = None if start_on_other_loop else second_waiter()

    async def reject() -> None:
        waiter = outside_waiter if outside_waiter is not None else second_waiter()
        try:
            with pytest.raises(RuntimeError, match="owned by another asyncio loop"):
                await asyncio.wait_for(waiter.await_exit(), 1)
        finally:
            if outside_waiter is None:
                waiter.fiber.interrupt_unsafe()

    async def adopt() -> None:
        first.value.fiber.bind_current_loop()
        try:
            await asyncio.to_thread(lambda: asyncio.run(reject()))
            waiter = outside_waiter if outside_waiter is not None else first.value
            completion = asyncio.create_task(waiter.await_exit())
            asyncio.get_running_loop().call_soon(callbacks[0], succeed(42))
            result = await asyncio.wait_for(completion, 1)
            assert isinstance(result, Success) and result.value == 42
        finally:
            await runtime.dispose()

    asyncio.run(adopt())


def test_sync_handoff_finds_queued_child_starts_after_the_parent_switches_scheduler():
    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(
            fork(yield_now.as_(42)).flat_map(
                lambda child: provide(Scheduler.context(MixedScheduler()))(child.join())
            )
        )

    async def adopt() -> None:
        result = await asyncio.wait_for(boundary.value.await_exit(), 1)
        assert isinstance(result, Success) and result.value == 42

    asyncio.run(adopt())


@pytest.mark.parametrize("daemon_first", [True, False])
@pytest.mark.parametrize("interrupt_daemon", [True, False])
def test_sync_handoff_leaves_an_unrelated_start_in_the_shared_dispatcher(
    daemon_first: bool, interrupt_daemon: bool
):
    daemons: list[Fiber[int, Never]] = []
    daemon_loops: list[asyncio.AbstractEventLoop] = []
    order: list[str] = []

    def started() -> int:
        daemon_loops.append(asyncio.get_running_loop())
        return 7

    def mark(label: str, priority: int):
        return with_dispatcher(
            lambda dispatcher: sync(
                lambda: dispatcher.schedule_task(lambda: order.append(label), priority)
            )
        )

    @gen
    def program():
        yield from mark("late", 1)
        if daemon_first:
            daemons.append((yield from fork_daemon(sync(started))))
        yield from mark("first", 0)
        child = yield from fork(
            sync(lambda: order.append("child")).flat_map(lambda _: yield_now.as_(42))
        )
        yield from mark("second", 0)
        if not daemon_first:
            daemons.append((yield from fork_daemon(sync(started))))
        yield from mark("early", -1)
        return (yield from provide(Scheduler.context(MixedScheduler()))(child.join()))

    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(program())

    async def supervised_only() -> None:
        result = await asyncio.wait_for(boundary.value.await_exit(), 1)
        assert isinstance(result, Success) and result.value == 42
        assert order == ["early", "first", "child", "second", "late"]
        assert daemon_loops == []
        assert daemons[0].loop_is_unbound()

    asyncio.run(supervised_only())

    async def explicitly_use_daemon() -> None:
        daemon = daemons[0]
        if interrupt_daemon:
            await run(daemon.interrupt())
            result = await await_exit(daemon)
            assert isinstance(result, Failure) and result.cause.is_interrupted_only
            assert daemon_loops == []
        else:
            result = await asyncio.wait_for(await_exit(daemon), 1)
            assert isinstance(result, Success) and result.value == 7
            assert daemon_loops == [asyncio.get_running_loop()]

    asyncio.run(explicitly_use_daemon())


@pytest.mark.parametrize("mixed", [False, True])
def test_sync_handoff_keeps_adopted_tasks_flushable(mixed: bool):
    dispatchers: list[SchedulerDispatcher] = []
    daemons: list[Fiber[int, Never]] = []
    order: list[str] = []
    snapshots: list[list[str]] = []
    other_loop_snapshots: list[list[str]] = []

    def start_child() -> int:
        order.append("child")
        dispatcher = dispatchers[0]

        def next_task() -> None:
            order.append("next")
            dispatcher.schedule_task(lambda: order.append("nested"), 0)
            dispatcher.flush()

        dispatcher.schedule_task(next_task, -1)
        return 42

    def queue_marks() -> None:
        dispatcher = dispatchers[0]
        for label, priority in (("last", 1), ("first", -1), ("same priority", 0)):
            dispatcher.schedule_task(lambda label=label: order.append(label), priority)

    @gen
    def program():
        yield from with_dispatcher(lambda dispatcher: sync(lambda: dispatchers.append(dispatcher)))
        if mixed:
            yield from sync(queue_marks)
            daemons.append((yield from fork_daemon(sync(lambda: order.append("daemon")).as_(7))))
        child = yield from fork(sync(start_child))
        return (yield from provide(Scheduler.context(MixedScheduler()))(child.join()))

    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(program())

    async def flush_from_other_loop() -> None:
        dispatchers[0].flush()
        other_loop_snapshots.append(order.copy())

    def flush_twice() -> None:
        dispatcher = dispatchers[0]
        if mixed:
            # The owner's loop cannot run its scheduled drain while this callback is active.
            worker = threading.Thread(target=lambda: asyncio.run(flush_from_other_loop()))
            worker.start()
            worker.join()
            dispatcher.schedule_task(lambda: order.append("new"), 0)
        for _ in range(2):
            dispatcher.flush()
            snapshots.append(order.copy())

    async def adopt_child() -> None:
        completion = asyncio.create_task(boundary.value.await_exit())
        asyncio.get_running_loop().call_soon(flush_twice)
        result = await asyncio.wait_for(completion, 1)
        assert isinstance(result, Success) and result.value == 42

    asyncio.run(adopt_child())
    expected = (
        ["first", "same priority", "child", "new", "last", "next", "nested"]
        if mixed
        else ["child", "next", "nested"]
    )
    assert snapshots == [expected, expected]
    assert order == expected

    if mixed:
        assert other_loop_snapshots == [[]]
        assert daemons[0].loop_is_unbound()

        async def adopt_daemon() -> None:
            result = await asyncio.wait_for(await_exit(daemons[0]), 1)
            assert isinstance(result, Success) and result.value == 7

        asyncio.run(adopt_daemon())
        assert order == [*expected, "daemon"]


def test_sync_handoff_leaves_an_unrelated_daemon_unbound():
    callbacks: list[Callable[[Effect[int, Never, Never]], None]] = []
    threads: list[int] = []

    def register(resume: Callable[[Effect[int, Never, Never]], None]) -> None:
        callbacks.append(resume)

    def record_thread(_: int) -> None:
        threads.append(threading.get_ident())

    daemon = async_(register).map(record_thread)
    effect = fork_daemon(daemon, start_immediately=True).flat_map(lambda _: async_(register))
    with pytest.raises(AsyncFiberError) as boundary:
        run_sync(effect)

    async def adopt() -> None:
        def resume_both() -> None:
            for callback in callbacks:
                callback(succeed(7))

        worker = threading.Thread(target=resume_both)
        completion = asyncio.create_task(boundary.value.await_exit())
        asyncio.get_running_loop().call_soon(worker.start)
        try:
            result = await asyncio.wait_for(completion, 1)
            assert isinstance(result, Success) and result.value == 7
        finally:
            await asyncio.to_thread(worker.join)
        assert threads == [worker.ident]

    asyncio.run(adopt())


async def test_sync_runner_leaves_detached_work_on_the_ambient_loop():
    fiber = run_sync(fork_daemon(yield_now.as_(7)))
    assert fiber.exit is None
    result = await await_exit(fiber)
    assert isinstance(result, Success) and result.value == 7


@pytest.mark.parametrize("yields", [False, True])
def test_managed_sync_runner_builds_cold_and_reuses_warm_context(yields: bool):
    layer = (
        Layer.effect(ValueBinding, yield_now.as_(42)) if yields else Layer.succeed(ValueBinding, 42)
    )
    runtime = ManagedRuntime.make(layer)
    try:
        if yields:
            with pytest.raises(AsyncFiberError) as boundary:
                runtime.run_sync(Value().use())
            outcome = asyncio.run(boundary.value.await_exit())
            assert isinstance(outcome, Success) and outcome.value == 42
        else:
            assert runtime.run_sync(Value().use()) == 42
        assert runtime.run_sync(Value().use()) == 42
    finally:
        asyncio.run(runtime.dispose())


@pytest.mark.parametrize("discard", [False, True])
async def test_traversal_reentrant_completion_reserves_each_slot_once(
    discard: bool,
    vendor: dict[str, object],
):
    gates = [Deferred[int, Never](), Deferred[int, Never]()]
    admitted: list[int] = []

    def step(item: int, _: int) -> Effect[int, str, Never]:
        admitted.append(item)
        if item < 2:
            return gates[item].await_()
        if admitted.count(item) == 1:
            gates[1].done_unsafe(succeed(1))
            return fail("slot 2 failed")
        return succeed(2)

    group = run_fork(for_each(range(3), step, concurrency=2, discard=discard))
    gates[0].done_unsafe(succeed(0))
    outcome = await await_exit(group)
    assert admitted == [0, 1, 2]
    assert isinstance(outcome, Failure) and outcome.cause.failures == ["slot 2 failed"]
    assert vendor["reentrantTraversal"] == [[[0, 1, 2, 2], "Success"]] * 2
