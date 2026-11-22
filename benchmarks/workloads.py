"""Benchmark workloads: real peffect programs whose results are checked before they count.

Each repetition builds and runs one program with ``run_exit`` and times only that await
(``timed``); servers and fixtures it needs are set up outside the timed region. Every
repetition returns an ``Outcome`` whose counts must equal the workload's ``expected`` counts,
and it raises ``CheckFailed`` on any wrong value, error identity or unreleased resource, so a
failed, skipped or cached run cannot be reported as faster work.

Latency workloads record per-item samples with the fiber's live monotonic clock; that
instrumentation is their own workload, so it does not tax the throughput numbers.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, Never

from examples.http_worker import (
    Failed,
    Fetched,
    Fetcher,
    HttpError,
    Job,
    Permanent,
    Transient,
    fetcher_layer,
    program,
)
from examples.http_worker_server import Action, ScriptedServer, document
from peffect import (
    Cache,
    Clock,
    Deferred,
    Done,
    Effect,
    Exit,
    Failure,
    Fiber,
    Layer,
    Queue,
    Ref,
    Semaphore,
    Success,
    Tag,
    TagBinding,
    acquire_release,
    add_finalizer,
    async_,
    exit_,
    fail,
    for_each,
    fork,
    fork_scoped,
    gen,
    monotonic_time_nanos,
    never,
    provide,
    provide_layer,
    run,
    run_exit,
    scoped,
    succeed,
    suspend,
    sync,
    yield_now,
)
from peffect.duration import Duration, to_millis
from peffect.pull import catch_done
from peffect.retry import retry
from peffect.schedule import exponential, recurs, up_to

type Scale = Literal["tiny", "default"]
type Category = Literal["success", "intended-failure"]
type Repetition = Callable[[], Coroutine[Any, Any, Outcome]]


class CheckFailed(Exception):
    """A repetition produced a wrong value, error or resource state; it has no timing."""


def check(ok: bool, message: str) -> None:
    if not ok:
        raise CheckFailed(message)


@dataclass(frozen=True)
class Outcome:
    elapsed_ns: int
    counts: dict[str, int]
    samples_ns: tuple[int, ...] = ()


@dataclass(frozen=True)
class Workload:
    name: str
    category: Category
    unit: str  # what one op is
    timing: str  # what the timed region covers
    sizes: Mapping[str, int]
    ops: int
    expected: Mapping[str, int]
    repetition: Repetition = field(compare=False)
    latency: bool = False  # True: primary metric is the per-item p50 sample

    def config(self) -> dict[str, object]:
        return {
            "name": self.name,
            "category": self.category,
            "unit": self.unit,
            "timing": self.timing,
            "sizes": dict(self.sizes),
            "ops": self.ops,
            "expected": dict(self.expected),
            "latency": self.latency,
        }


async def timed[A, E](eff: Effect[A, E, Never]) -> tuple[int, Exit[A, E]]:
    """The one timed region: run ``eff`` to its Exit. Wall time, so the run loop's waits count."""
    start = time.perf_counter_ns()
    result = await run_exit(eff)
    return time.perf_counter_ns() - start, result


def value_of[A, E](result: Exit[A, E]) -> A:
    if not isinstance(result, Success):
        raise CheckFailed(f"expected success, got {result!r}")
    return result.value


async def run_value[A, E](eff: Effect[A, E, Never]) -> tuple[int, A]:
    elapsed, result = await timed(eff)
    return elapsed, value_of(result)


# -- synchronous chains ----------------------------------------------------------------------------


def _inc(x: int) -> int:
    return x + 1


def _inc_effect(x: int) -> Effect[int, Never, Never]:
    return succeed(x + 1)


def map_chain(n: int) -> Repetition:
    def build() -> Effect[int, Never, Never]:
        eff = succeed(0)
        for _ in range(n):
            eff = eff.map(_inc)
        return eff

    async def rep() -> Outcome:
        elapsed, value = await run_value(suspend(build))
        check(value == n, f"map chain ended at {value}, wanted {n}")
        return Outcome(elapsed, {"steps": value})

    return rep


def flat_map_chain(n: int) -> Repetition:
    def build() -> Effect[int, Never, Never]:
        eff = succeed(0)
        for _ in range(n):
            eff = eff.flat_map(_inc_effect)
        return eff

    async def rep() -> Outcome:
        elapsed, value = await run_value(suspend(build))
        check(value == n, f"flat_map chain ended at {value}, wanted {n}")
        return Outcome(elapsed, {"steps": value})

    return rep


@gen
def _gen_sum(n: int):
    total = 0
    for i in range(n):
        total += yield from succeed(i)
    return total


def gen_loop(n: int) -> Repetition:
    async def rep() -> Outcome:
        elapsed, total = await run_value(_gen_sum(n))
        check(total == n * (n - 1) // 2, f"gen sum {total}")
        return Outcome(elapsed, {"yields": n})

    return rep


# -- suspension and wake ---------------------------------------------------------------------------


def async_wake_chain(n: int) -> Repetition:
    """n sequential async_ suspensions, each resumed by a later loop callback (a real park)."""

    async def rep() -> Outcome:
        loop = asyncio.get_running_loop()
        resumed = [0]

        def wake(i: int) -> Effect[int, Never, Never]:
            def register(resume: Callable[[Effect[int, Never, Never]], None]) -> None:
                def deliver() -> None:
                    resumed[0] += 1
                    resume(succeed(i))

                loop.call_soon(deliver)

            return async_(register)

        def step(i: int, acc: int) -> Effect[int, Never, Never]:
            if i == n:
                return succeed(acc)
            return wake(i).flat_map(lambda v: step(i + 1, acc + v))

        elapsed, total = await run_value(suspend(lambda: step(0, 0)))
        check(total == n * (n - 1) // 2, f"async chain sum {total}")
        return Outcome(elapsed, {"wakes": resumed[0]})

    return rep


def _relay(
    source: Deferred[int, Never], target: Deferred[int, Never]
) -> Effect[bool, Never, Never]:
    return source.await_().flat_map(lambda v: target.succeed(v + 1))


@gen
def _deferred_chain(n: int):
    gates: list[Deferred[int, Never]] = []
    for _ in range(n + 1):
        gates.append((yield from Deferred[int, Never].make()))
    fibers: list[Fiber[bool, Never]] = []
    for i in range(n):
        fibers.append((yield from fork(_relay(gates[i], gates[i + 1]), start_immediately=True)))
    yield from gates[0].succeed(0)
    last = yield from gates[n].await_()
    completed = 0
    for fiber in fibers:
        completed += 1 if (yield from fiber.join()) else 0
    return last, completed


def deferred_wake_chain(n: int) -> Repetition:
    """n parked fibers; completing the first Deferred wakes each in turn."""

    async def rep() -> Outcome:
        elapsed, (last, completed) = await run_value(_deferred_chain(n))
        check(last == n, f"relay ended at {last}")
        return Outcome(elapsed, {"wakes": completed})

    return rep


# -- fork, join, interruption ----------------------------------------------------------------------


@gen
def _fork_join(n: int):
    fibers: list[Fiber[int, Never]] = []
    for i in range(n):
        fibers.append((yield from fork(succeed(i))))
    total = 0
    for fiber in fibers:
        total += yield from fiber.join()
    return total


def fork_join(n: int) -> Repetition:
    async def rep() -> Outcome:
        elapsed, total = await run_value(_fork_join(n))
        check(total == n * (n - 1) // 2, f"joined sum {total}")
        return Outcome(elapsed, {"joined": n})

    return rep


@gen
def _interrupt_parked(n: int, finalized: set[int]):
    def finalizer(i: int) -> Effect[None, Never, Never]:
        return sync(lambda: finalized.add(i))

    fibers: list[Fiber[Never, Never]] = []
    for i in range(n):
        fibers.append((yield from fork(never.ensuring(finalizer(i)), start_immediately=True)))
    interrupted = 0
    for fiber in fibers:
        yield from fiber.interrupt()
        result = yield from fiber.await_()
        interrupted += 1 if isinstance(result, Failure) and result.cause.is_interrupted else 0
    return interrupted


def fork_interrupt_finalize(n: int) -> Repetition:
    """Fork n parked fibers, interrupt each, and require its finalizer to have run."""

    async def rep() -> Outcome:
        finalized: set[int] = set()
        elapsed, interrupted = await run_value(_interrupt_parked(n, finalized))
        check(finalized == set(range(n)), f"{n - len(finalized)} finalizers did not run")
        return Outcome(elapsed, {"interrupted": interrupted, "finalized": len(finalized)})

    return rep


# -- Queue and Semaphore ---------------------------------------------------------------------------


@gen
def _consumer(inbox: Queue[int, Done], seen: list[int], stopped: list[int], index: int):
    def loop() -> Effect[None, Done, Never]:
        return (
            inbox.take()
            .flat_map(lambda v: sync(lambda: seen.append(v)))
            .flat_map(lambda _: suspend(loop))
        )

    yield from catch_done(suspend(loop), lambda _: succeed(None)).ensuring(
        sync(lambda: stopped.append(index))
    )


@gen
def _pipeline(items: int, producers: int, consumers: int, capacity: int, seen: list[int]):
    inbox = yield from Queue[int, Done].bounded(capacity)
    stopped: list[int] = []
    yield from add_finalizer(lambda _: inbox.shutdown().as_(None))
    readers: list[Fiber[None, Never]] = []
    for c in range(consumers):
        readers.append((yield from fork_scoped(_consumer(inbox, seen, stopped, c))))
    writers: list[Fiber[list[int], Never]] = []
    for p in range(producers):
        writers.append((yield from fork_scoped(inbox.offer_all(range(p, items, producers)))))
    for writer in writers:
        leftover = yield from writer.join()
        check(leftover == [], f"{len(leftover)} items refused by an open queue")
    yield from inbox.end()
    yield from inbox.await_()
    for reader in readers:
        yield from reader.join()
    return len(stopped)


def queue_throughput(items: int, producers: int, consumers: int, capacity: int) -> Repetition:
    async def rep() -> Outcome:
        seen: list[int] = []
        elapsed, stopped = await run_value(
            scoped(_pipeline(items, producers, consumers, capacity, seen))
        )
        check(sorted(seen) == list(range(items)), "items lost or duplicated")
        return Outcome(elapsed, {"items": len(seen), "consumers_stopped": stopped})

    return rep


@gen
def _latency_pipeline(items: int, capacity: int, samples: list[int]):
    inbox = yield from Queue[tuple[int, int], Done].bounded(capacity)
    yield from add_finalizer(lambda _: inbox.shutdown().as_(None))

    def receive(message: tuple[int, int]) -> Effect[None, Never, Never]:
        return monotonic_time_nanos.map(lambda now: samples.append(now - message[1]))

    def loop() -> Effect[None, Done, Never]:
        return inbox.take().flat_map(receive).flat_map(lambda _: suspend(loop))

    reader = yield from fork_scoped(catch_done(suspend(loop), lambda _: succeed(None)))
    for i in range(items):
        sent = yield from monotonic_time_nanos
        yield from inbox.offer((i, sent))
    yield from inbox.end()
    yield from reader.join()


def queue_latency(items: int, capacity: int) -> Repetition:
    """One producer, one consumer. Sample: offer call start → take returned, per item."""

    async def rep() -> Outcome:
        samples: list[int] = []
        elapsed, _ = await run_value(scoped(_latency_pipeline(items, capacity, samples)))
        check(all(s >= 0 for s in samples), "negative latency sample")
        return Outcome(elapsed, {"items": len(samples)}, tuple(samples))

    return rep


def semaphore_contention(fibers: int, permits: int) -> Repetition:
    """``fibers`` concurrent holders of ``permits`` permits; each yields while holding one."""

    async def rep() -> Outcome:
        state = {"holding": 0, "peak": 0, "entered": 0}

        def enter() -> None:
            state["holding"] += 1
            state["entered"] += 1
            state["peak"] = max(state["peak"], state["holding"])

        def leave() -> None:
            state["holding"] -= 1

        @gen
        def contend():
            sem = yield from Semaphore.make(permits)
            critical = sync(enter).flat_map(lambda _: yield_now).flat_map(lambda _: sync(leave))
            yield from for_each(
                range(fibers), lambda _i, _n: sem.with_permits(1)(critical), concurrency="unbounded"
            )
            return sem.free

        elapsed, free = await run_value(contend())
        check(free == permits, f"{permits - free} permits leaked")
        check(state["holding"] == 0, "a holder never left")
        return Outcome(elapsed, {"entered": state["entered"], "peak_holders": state["peak"]})

    return rep


# -- Context and Layer -----------------------------------------------------------------------------


class BenchValue(Tag[int], key="peffect-bench/Value"): ...


class BenchValueBinding(TagBinding[int, BenchValue]): ...


@gen
def _lookups(n: int):
    total = 0
    for _ in range(n):
        total += yield from BenchValue()
    return total


def context_lookup(n: int) -> Repetition:
    async def rep() -> Outcome:
        elapsed, total = await run_value(provide(BenchValueBinding.context(3))(_lookups(n)))
        check(total == 3 * n, f"lookup sum {total}")
        return Outcome(elapsed, {"lookups": n})

    return rep


@gen
def _nested_provides(n: int):
    total = 0
    for i in range(n):
        total += yield from provide(BenchValueBinding.context(i))(BenchValue().use())
    outer = yield from BenchValue()
    return total, outer


def context_provide(n: int) -> Repetition:
    """n provide calls inside an outer provide; the outer service must be restored after each."""

    async def rep() -> Outcome:
        elapsed, (total, outer) = await run_value(
            provide(BenchValueBinding.context(-1))(_nested_provides(n))
        )
        check(total == n * (n - 1) // 2, f"provided sum {total}")
        check(outer == -1, f"outer service not restored: {outer}")
        return Outcome(elapsed, {"provides": n, "restored": 1})

    return rep


@dataclass
class _Connection:
    id: int


class _Shared(Tag[_Connection], key="peffect-bench/Shared"): ...


class _SharedBinding(TagBinding[_Connection, _Shared]): ...


class _Left(Tag[int], key="peffect-bench/Left"): ...


class _LeftBinding(TagBinding[int, _Left]): ...


class _Right(Tag[int], key="peffect-bench/Right"): ...


class _RightBinding(TagBinding[int, _Right]): ...


def layer_shared_build(cycles: int) -> Repetition:
    """Each cycle builds Left and Right, both depending on one Shared layer, then disposes."""

    async def rep() -> Outcome:
        state = {"opened": 0, "closed": 0}

        def open_connection() -> _Connection:
            state["opened"] += 1
            return _Connection(state["opened"])

        def close(_c: _Connection, _exit: Exit[object, object]) -> Effect[None, Never, Never]:
            return sync(lambda: state.__setitem__("closed", state["closed"] + 1))

        shared = Layer.effect(_SharedBinding, acquire_release(sync(open_connection), close))
        left = Layer.effect(_LeftBinding, _Shared().use().map(lambda c: c.id)).pipe(
            Layer.provide(shared)
        )
        right = Layer.effect(_RightBinding, _Shared().use().map(lambda c: c.id)).pipe(
            Layer.provide(shared)
        )
        app = Layer.merge_all(left, right)

        @gen
        def use():
            a = yield from _Left()
            b = yield from _Right()
            check(a == b, f"Left saw connection {a}, Right saw {b}")
            check(state["opened"] - state["closed"] == 1, "shared layer not held exactly once")
            return a

        @gen
        def cycle_all():
            for _ in range(cycles):
                yield from provide_layer(app)(use())

        elapsed, _ = await run_value(cycle_all())
        return Outcome(elapsed, {"builds": state["opened"], "releases": state["closed"]})

    return rep


# -- Cache -----------------------------------------------------------------------------------------


def _counting_lookup(lookups: list[int]) -> Callable[[int], Effect[int, Never, Never]]:
    def lookup(key: int) -> Effect[int, Never, Never]:
        return sync(lambda: lookups.append(key)).as_(key * 2)

    return lookup


def cache_hits(gets: int) -> Repetition:
    async def rep() -> Outcome:
        lookups: list[int] = []

        @gen
        def hits():
            cache = yield from Cache[int, int].make(lookup=_counting_lookup(lookups), capacity=16)
            yield from cache.get(1)  # the one miss; every timed get after it is a hit
            total = 0
            for _ in range(gets):
                total += yield from cache.get(1)
            return total

        elapsed, total = await run_value(hits())
        check(total == 2 * gets, f"hit sum {total}")
        return Outcome(elapsed, {"gets": gets, "lookups": len(lookups)})

    return rep


def cache_misses(keys: int) -> Repetition:
    async def rep() -> Outcome:
        lookups: list[int] = []

        @gen
        def misses():
            cache = yield from Cache[int, int].make(lookup=_counting_lookup(lookups), capacity=keys)
            total = 0
            for key in range(keys):
                total += yield from cache.get(key)
            return total, (yield from cache.size())

        elapsed, (total, size) = await run_value(misses())
        check(total == keys * (keys - 1), f"miss sum {total}")
        check(size == keys, f"cache holds {size} entries")
        return Outcome(elapsed, {"gets": keys, "lookups": len(lookups)})

    return rep


def cache_contention(keys: int, callers: int) -> Repetition:
    """Per key: ``callers`` fibers request it while its lookup is parked on a gate."""

    async def rep() -> Outcome:
        lookups: list[int] = []

        @gen
        def contend():
            gates: dict[int, Deferred[None, Never]] = {}
            for key in range(keys):
                gates[key] = yield from Deferred[None, Never].make()

            def lookup(key: int) -> Effect[int, Never, Never]:
                record = sync(lambda: lookups.append(key))
                return record.flat_map(lambda _: gates[key].await_()).as_(key * 2)

            cache = yield from Cache[int, int].make(lookup=lookup, capacity=keys)
            total = 0
            for key in range(keys):
                waiters: list[Fiber[int, Never]] = []
                for _ in range(callers):
                    waiters.append((yield from fork(cache.get(key), start_immediately=True)))
                yield from gates[key].succeed(None)
                for waiter in waiters:
                    total += yield from waiter.join()
            return total

        elapsed, total = await run_value(contend())
        check(total == callers * keys * (keys - 1), f"contended sum {total}")
        return Outcome(elapsed, {"gets": keys * callers, "lookups": len(lookups)})

    return rep


# -- Schedule and retry ----------------------------------------------------------------------------


@gen
def _step_recurs(n: int):
    step = yield from recurs(n).step
    outputs: list[int] = []
    for _ in range(n):
        output, _delay = yield from step(0.0, None)
        outputs.append(output)
    final = yield from exit_(step(0.0, None))
    return outputs, final


def schedule_step(n: int) -> Repetition:
    """Step ``recurs(n)`` n times, then once more to see it stop with Done."""

    async def rep() -> Outcome:
        elapsed, (outputs, final) = await run_value(_step_recurs(n))
        check(outputs == list(range(n)), "recurs outputs out of order")
        stopped = isinstance(final, Failure) and len(final.cause.failures) == 1
        check(stopped, f"recurs({n}) did not stop with Done: {final!r}")
        return Outcome(elapsed, {"steps": len(outputs), "stopped": 1})

    return rep


@dataclass
class RecordingClock:
    """A Clock whose sleep returns at once and records the requested delay (ClockService)."""

    sleeps: list[float] = field(default_factory=list[float])

    def current_time_millis_unsafe(self) -> float:
        return 0.0

    def current_time_nanos_unsafe(self) -> int:
        return 0

    def monotonic_time_nanos_unsafe(self) -> int:
        return 0

    @property
    def current_time_millis(self) -> Effect[float, Never, Never]:
        return succeed(0.0)

    @property
    def current_time_nanos(self) -> Effect[int, Never, Never]:
        return succeed(0)

    @property
    def monotonic_time_nanos(self) -> Effect[int, Never, Never]:
        return succeed(0)

    def sleep(self, duration: Duration) -> Effect[None, Never, Never]:
        return sync(lambda: self.sleeps.append(to_millis(duration)))


def retry_recovers(jobs: int, failures: int) -> Repetition:
    """Each job fails ``failures`` times with Transient, then succeeds under exponential retry."""

    async def rep() -> Outcome:
        clock = RecordingClock()
        attempts = [0]

        def job(index: int, _n: int) -> Effect[int, Transient, Never]:
            tries = [0]

            def once() -> Effect[int, Transient, Never]:
                tries[0] += 1
                attempts[0] += 1
                return fail(Transient("flaky")) if tries[0] <= failures else succeed(index)

            policy = up_to(exponential("100 millis"), times=failures)
            return retry(suspend(once), policy)

        eff = provide(Clock.context(clock))(for_each(range(jobs), job))
        elapsed, values = await run_value(eff)
        check(values == list(range(jobs)), "retried values out of order")
        expected_delays = [100.0 * 2**i for i in range(failures)] * jobs
        check(clock.sleeps == expected_delays, f"backoff delays {clock.sleeps[:4]}...")
        return Outcome(
            elapsed,
            {"recovered": len(values), "attempts": attempts[0], "sleeps": len(clock.sleeps)},
        )

    return rep


def retry_exhausted(jobs: int, retries: int) -> Repetition:
    """Intended failure: every attempt fails; each job must end with its own last error."""

    async def rep() -> Outcome:
        clock = RecordingClock()
        errors = [
            [Transient(f"job {j} attempt {a}") for a in range(retries + 1)] for j in range(jobs)
        ]

        def job(index: int) -> Effect[Exit[int, Transient], Never, Never]:
            tries = [0]

            def once() -> Effect[int, Transient, Never]:
                tries[0] += 1
                return fail(errors[index][tries[0] - 1])

            return exit_(retry(suspend(once), recurs(retries)))

        eff = provide(Clock.context(clock))(for_each(range(jobs), lambda i, _n: job(i)))
        elapsed, exits = await run_value(eff)
        exhausted = 0
        for index, result in enumerate(exits):
            failures = result.cause.failures if isinstance(result, Failure) else []
            check(len(failures) == 1, f"job {index} ended with {result!r}")
            check(failures[0] is errors[index][retries], f"job {index} lost its last error")
            exhausted += 1
        return Outcome(elapsed, {"exhausted": exhausted, "sleeps": len(clock.sleeps)})

    return rep


# -- HTTP worker end to end ------------------------------------------------------------------------


def _routes(keys: int) -> dict[str, list[Action]]:
    return {f"/documents/k{i}": [document(f"k{i}", f"title {i}")] for i in range(keys)}


async def _closed(server: ScriptedServer) -> None:
    await server.wait_until(lambda s: s.open_connections == 0 and s.in_flight == 0)


def http_worker(jobs: int, keys: int, workers: int) -> Repetition:
    """examples/http_worker.program over loopback: ``keys`` distinct documents, the rest
    repeated keys the Cache must serve. Timed: layer build (client open), jobs, client close."""

    async def rep() -> Outcome:
        async with ScriptedServer(_routes(keys)) as server:
            stopped = await run(Ref[list[str]].make([]))
            work = [Job(i, f"k{i % keys}") for i in range(jobs)]
            elapsed, outcomes = await run_value(
                program(fetcher_layer(server.url), work, workers, stopped)
            )
            fetched = [o for o in outcomes if isinstance(o, Fetched)]
            check(len(fetched) == jobs, f"{jobs - len(fetched)} jobs failed: {outcomes[:3]}")
            check(
                all(o.title == f"title {o.job.id % keys}" for o in fetched),
                "wrong document for a job",
            )
            await _closed(server)
            names = await run(stopped.get())
            return Outcome(
                elapsed,
                {
                    "fetched": len(fetched),
                    "requests": sum(server.hits.values()),
                    "workers_stopped": len(names),
                },
            )

    return rep


def http_latency(requests: int, concurrency: int) -> Repetition:
    """Sample: Fetcher.get call → Document returned, on a cache miss (one loopback GET,
    decode, validate, cache commit). ``concurrency`` callers at once."""

    async def rep() -> Outcome:
        samples: list[int] = []

        @gen
        def fetch_all():
            fetcher = yield from Fetcher()

            def one(index: int, _n: int) -> Effect[None, HttpError, Never]:
                def done(start: int) -> Effect[None, HttpError, Never]:
                    got = fetcher.get(f"k{index}")
                    return got.flat_map(
                        lambda doc: monotonic_time_nanos.map(
                            lambda end: _record(samples, doc.title == f"title {index}", end - start)
                        )
                    )

                return monotonic_time_nanos.flat_map(done)

            yield from for_each(range(requests), one, concurrency=concurrency)

        async with ScriptedServer(_routes(requests)) as server:
            eff = provide_layer(fetcher_layer(server.url))(fetch_all())
            elapsed, _ = await run_value(eff)
            await _closed(server)
            return Outcome(
                elapsed,
                {"samples": len(samples), "requests": sum(server.hits.values())},
                tuple(samples),
            )

    return rep


def _record(samples: list[int], correct: bool, sample: int) -> None:
    check(correct, "wrong document returned")
    samples.append(sample)


def http_permanent_errors(jobs: int, workers: int) -> Repetition:
    """Intended failure: every key is missing (404), a Permanent error that is never retried."""

    async def rep() -> Outcome:
        async with ScriptedServer({}) as server:
            stopped = await run(Ref[list[str]].make([]))
            work = [Job(i, f"missing{i}") for i in range(jobs)]
            elapsed, outcomes = await run_value(
                program(fetcher_layer(server.url), work, workers, stopped)
            )
            permanent = [
                o for o in outcomes if isinstance(o, Failed) and o.error == Permanent("status 404")
            ]
            check(len(permanent) == jobs, f"unexpected outcomes: {outcomes[:3]}")
            await _closed(server)
            return Outcome(
                elapsed, {"permanent_404": len(permanent), "requests": sum(server.hits.values())}
            )

    return rep


# -- the suite -----------------------------------------------------------------------------------

_SIZES: dict[Scale, dict[str, int]] = {
    "tiny": {"chain": 50, "fan": 32, "items": 40, "gets": 50, "http": 6, "keys": 3},
    "default": {
        "chain": 20_000,
        "fan": 2_000,
        "items": 20_000,
        "gets": 20_000,
        "http": 200,
        "keys": 50,
    },
}

_RUN = "await run_exit(program)"
_CALLERS = 16  # cache_contention: concurrent callers per key


def suite(scale: Scale) -> list[Workload]:
    """Every workload at ``scale``. Sizes are part of the recorded config."""
    s = _SIZES[scale]
    chain, fan, items, gets, http, keys = (
        s["chain"], s["fan"], s["items"], s["gets"], s["http"], s["keys"]
    )  # fmt: skip
    hot = fan // _CALLERS
    built = f"{_RUN}, chain built inside"
    no_server = f"{_RUN}; server set up outside"

    def ok(name: str, unit: str, timing: str, sizes: dict[str, int], ops: int,
           expected: dict[str, int], rep: Repetition,
           latency: bool = False) -> Workload:  # fmt: skip
        return Workload(name, "success", unit, timing, sizes, ops, expected, rep, latency)

    return [
        ok("sync_map_chain", "map step", built, {"steps": chain}, chain, {"steps": chain},
           map_chain(chain)),
        ok("sync_flat_map_chain", "flat_map step", built, {"steps": chain}, chain,
           {"steps": chain}, flat_map_chain(chain)),
        ok("gen_loop", "yield from succeed", _RUN, {"yields": chain}, chain, {"yields": chain},
           gen_loop(chain)),
        ok("async_wake_chain", "async_ park + loop wake", _RUN, {"wakes": fan}, fan,
           {"wakes": fan}, async_wake_chain(fan)),
        ok("deferred_wake_chain", "parked fiber woken by Deferred", _RUN, {"fibers": fan}, fan,
           {"wakes": fan}, deferred_wake_chain(fan)),
        ok("fork_join", "fork + join", _RUN, {"fibers": fan}, fan, {"joined": fan},
           fork_join(fan)),
        ok("fork_interrupt_finalize", "fork parked, interrupt, finalizer", _RUN,
           {"fibers": fan}, fan, {"interrupted": fan, "finalized": fan},
           fork_interrupt_finalize(fan)),
        ok("queue_throughput", "item through bounded Queue", _RUN,
           {"items": items, "producers": 2, "consumers": 4, "capacity": 64}, items,
           {"items": items, "consumers_stopped": 4}, queue_throughput(items, 2, 4, 64)),
        ok("queue_latency", "item offer to take", "per item: offer start -> take return",
           {"items": items, "capacity": 16}, items, {"items": items},
           queue_latency(items, 16), latency=True),
        ok("semaphore_contention", "permit acquire+release", _RUN,
           {"fibers": fan, "permits": 2}, fan, {"entered": fan, "peak_holders": 2},
           semaphore_contention(fan, 2)),
        ok("context_lookup", "service lookup", _RUN, {"lookups": chain}, chain,
           {"lookups": chain}, context_lookup(chain)),
        ok("context_provide", "provide + lookup + restore", _RUN, {"provides": fan}, fan,
           {"provides": fan, "restored": 1}, context_provide(fan)),
        ok("layer_shared_build", "build+dispose of 3 layers, shared dep", _RUN,
           {"cycles": fan}, fan, {"builds": fan, "releases": fan}, layer_shared_build(fan)),
        ok("cache_hits", "Cache.get hit", _RUN, {"gets": gets}, gets,
           {"gets": gets, "lookups": 1}, cache_hits(gets)),
        ok("cache_misses", "Cache.get miss + lookup", _RUN, {"keys": gets}, gets,
           {"gets": gets, "lookups": gets}, cache_misses(gets)),
        ok("cache_contention", "Cache.get sharing a parked lookup", _RUN,
           {"keys": hot, "callers": _CALLERS}, hot * _CALLERS,
           {"gets": hot * _CALLERS, "lookups": hot}, cache_contention(hot, _CALLERS)),
        ok("schedule_step", "recurs step", _RUN, {"steps": chain}, chain,
           {"steps": chain, "stopped": 1}, schedule_step(chain)),
        ok("retry_recovers", "job: 2 failures, 2 backoffs, success", _RUN,
           {"jobs": fan, "failures": 2}, fan,
           {"recovered": fan, "attempts": 3 * fan, "sleeps": 2 * fan}, retry_recovers(fan, 2)),
        ok("http_worker", "job through examples/http_worker.program",
           f"{no_server}; covers layer build, jobs, client close",
           {"jobs": http, "keys": keys, "workers": 4}, http,
           {"fetched": http, "requests": keys, "workers_stopped": 4},
           http_worker(http, keys, 4)),
        ok("http_latency", "Fetcher.get miss over loopback",
           "per request: Fetcher.get call -> Document returned",
           {"requests": http, "concurrency": 4}, http, {"samples": http, "requests": http},
           http_latency(http, 4), latency=True),
        Workload("retry_exhausted", "intended-failure", "job: 3 failed attempts, last error kept",
                 _RUN, {"jobs": fan, "retries": 2}, fan, {"exhausted": fan, "sleeps": 2 * fan},
                 retry_exhausted(fan, 2)),
        Workload("http_permanent_errors", "intended-failure", "job failing 404, not retried",
                 no_server, {"jobs": http, "workers": 4}, http,
                 {"permanent_404": http, "requests": http}, http_permanent_errors(http, 4)),
    ]  # fmt: skip
