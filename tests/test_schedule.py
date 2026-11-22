"""Schedule constructors, combinators and steppers.

Upstream is pinned at vendor/effect-v4 289a53f7, packages/effect/test/Schedule.test.ts; each
ported case names its line and title. "source" cases are derived from Schedule.ts and name the
lines they pin. Adaptations: ``Schedule.identity<A>()`` is not exported at this pin, so the
upTo cases use ``passthrough(forever)``, which has the same steps (input out, zero delay);
``Pull.matchEffect(..., onDone)`` is ``catch_done``; ``runDelays`` is `run_delays` below.
"""

from collections.abc import Callable, Iterable
from typing import Any, Never

import pytest

import peffect.duration as D
from peffect import (
    Effect,
    Layer,
    Tag,
    fail,
    fork,
    gen,
    provide,
    provide_layer,
    run,
    scoped,
    succeed,
    suspend,
)
from peffect.cause import Done
from peffect.duration import Duration
from peffect.pull import catch_done, done
from peffect.schedule import (
    InputMetadata,
    Metadata,
    Schedule,
    exponential,
    forever,
    from_step,
    from_step_with_metadata,
    passthrough,
    recurs,
    spaced,
    to_step,
    to_step_with_metadata,
    to_step_with_sleep,
    up_to,
    while_,
)
from peffect.testing import TestClock

TEST_ENV = Layer.merge_all(TestClock.layer())


async def it_effect(body: Effect[Any, Any, Any]) -> Any:
    """`it.effect`: scoped, with a TestClock."""
    return await run(provide_layer(TEST_ENV)(scoped(body)))


def run_delays[In](
    schedule: Schedule[Any, In, Any, Any], inputs: Iterable[In]
) -> Effect[Any, Any, Any]:
    """Schedule.test.ts:701-716 runDelays: step each input on a forked fiber while the TestClock
    jumps to infinity; a completion records a zero delay and stops."""

    @gen
    def collect():
        step = yield from to_step_with_metadata(schedule)
        out: list[Duration] = []

        @gen
        def each():
            for value in inputs:
                meta = yield from step(value)
                out.append(meta.duration)

        def stopped(_: object) -> Effect[None, Never, Never]:
            out.append(D.zero)
            return succeed(None)

        yield from catch_done(each(), stopped)
        return out

    @gen
    def driver():
        fiber = yield from fork(collect())
        yield from TestClock.set_time(float("inf"))
        return (yield from fiber.join())

    return driver()


@gen
def each_outcome(
    step: Callable[[float, Any], Effect[Any, Any, Any]], calls: Iterable[tuple[float, Any]]
):
    """Step once per ``(now, input)``, collecting each `outcome` in order."""
    results: list[Any] = []
    for now, value in calls:
        results.append((yield from outcome(step(now, value))))
    return results


def outcome[A, L](step: Effect[A, Any, Any]) -> Effect[A | tuple[str, Any], Any, Any]:
    """The step's value, or ``("done", leftover)``."""

    def finished(leftover: L) -> Effect[tuple[str, Any], Never, Never]:
        return succeed(("done", leftover))

    return catch_done(step, finished)


# -- upTo ------------------------------------------------------------------------------------------


async def test_up_to_limits_by_times() -> None:
    """Schedule.test.ts:459 "upTo - limits by times"."""

    @gen
    def body():
        step = yield from to_step(up_to(passthrough(forever), times=2))
        return (yield from each_outcome(step, [(0, x) for x in "abc"]))

    assert await it_effect(body()) == [("a", D.zero), ("b", D.zero), ("done", "c")]


async def test_up_to_limits_by_duration() -> None:
    """Schedule.test.ts:479 "upTo - limits by duration": elapsed is measured from this run's
    first step, inclusive at the limit."""

    @gen
    def body():
        step = yield from to_step(up_to(passthrough(forever), duration="1 second"))
        return (yield from each_outcome(step, [(0, "a"), (1_000, "b"), (1_001, "c")]))

    assert await it_effect(body()) == [("a", D.zero), ("b", D.zero), ("done", "c")]


async def test_up_to_first_exhausted_option() -> None:
    """Schedule.test.ts:499 "upTo - limits by the first exhausted option"."""

    @gen
    def body():
        step = yield from to_step(up_to(passthrough(forever), duration="1 hour", times=1))
        return (yield from each_outcome(step, [(0, "a"), (0, "b")]))

    assert await it_effect(body()) == [("a", D.zero), ("done", "b")]


async def test_up_to_without_options_is_unchanged() -> None:
    """Schedule.test.ts:514 "upTo - leaves the schedule unchanged when no options"."""

    @gen
    def body():
        step = yield from to_step(up_to(passthrough(forever)))
        return (yield from each_outcome(step, [(0, "a"), (0, "b")]))

    assert await it_effect(body()) == [("a", D.zero), ("b", D.zero)]


def test_up_to_decodes_duration_eagerly() -> None:
    """source Schedule.ts:1361: upTo decodes its duration when called."""
    with pytest.raises(ValueError, match="Invalid Input"):
        up_to(forever, duration="soon")


# -- constructors ----------------------------------------------------------------------------------


async def test_spaced_constant_delays() -> None:
    """Schedule.test.ts:554 "spaced - constant delays"."""
    out = await it_effect(run_delays(spaced(D.seconds(1)), [None] * 5))
    assert out == [D.seconds(1)] * 5


async def test_spaced_outputs_recurrence_count() -> None:
    """source Schedule.ts:1241-1244 (and its doc example): outputs count from 0."""

    @gen
    def body():
        step = yield from to_step(spaced("2 seconds"))
        return (yield from each_outcome(step, [(0, None)] * 3))

    expected = [(n, D.seconds(2)) for n in range(3)]
    assert await it_effect(body()) == expected


async def test_recurs_steps_then_completes_with_count() -> None:
    """source Schedule.ts:1211-1212: recurs(n) allows n zero-delay steps, then completes with
    the count of the step that failed the check."""

    @gen
    def body():
        step = yield from to_step(recurs(2))
        return (yield from each_outcome(step, [(0, None)] * 3))

    assert await it_effect(body()) == [(0, D.zero), (1, D.zero), ("done", 2)]


async def test_recurs_zero_completes_on_first_step() -> None:
    """source: recurs(0) never recurs; its first step is a completion."""

    @gen
    def body():
        step = yield from to_step(recurs(0))
        return (yield from outcome(step(0, None)))

    assert await it_effect(body()) == ("done", 0)


async def test_exponential_doubles_from_base() -> None:
    """source Schedule.ts:885-896 (and toStep's doc example :337): base * 2 ** n, output is
    the delay."""
    out = await it_effect(run_delays(exponential("100 millis"), [None] * 4))
    assert out == [D.millis(100), D.millis(200), D.millis(400), D.millis(800)]


async def test_exponential_custom_factor_and_bounded_by_up_to() -> None:
    """source: a bounded backoff stops after `times` delays; the completion records zero."""
    policy = up_to(exponential("10 millis", factor=3), times=3)
    out = await it_effect(run_delays(policy, [None] * 10))
    assert out == [D.millis(10), D.millis(30), D.millis(90), D.zero]


async def test_exponential_overflow_is_an_infinite_delay() -> None:
    """Python adaptation: JavaScript's Math.pow overflows to Infinity; float pow raises, which
    would be a defect here. The step's delay is infinite instead."""

    @gen
    def body():
        step = yield from to_step(exponential(1))
        last = None
        for _ in range(1_100):
            last = yield from step(0, None)
        return last

    output, delay = await it_effect(body())
    assert delay == D.infinity and output == D.infinity


def test_constructors_decode_inputs_eagerly() -> None:
    """source Schedule.ts:887, :1242: invalid durations raise when the schedule is built."""
    with pytest.raises(ValueError, match="Invalid Input"):
        spaced("often")
    with pytest.raises(ValueError, match="Invalid Input"):
        exponential("quickly")


# -- steppers and metadata ------------------------------------------------------------------------


async def test_to_step_with_metadata_reads_clock_and_sleeps() -> None:
    """source Schedule.ts:392-418: time comes from the fiber's Clock before the step, and the
    stepper sleeps the delay on it before returning the metadata."""

    @gen
    def stepping():
        step = yield from to_step_with_metadata(exponential(100))
        metas: list[Metadata[Duration, object]] = []
        for n in range(3):
            metas.append((yield from step(f"in{n}")))
        return metas

    @gen
    def body():
        fiber = yield from fork(stepping())
        yield from TestClock.adjust(99)
        assert fiber.exit is None  # still sleeping the first 100 ms
        yield from TestClock.adjust(1_000)
        return (yield from fiber.join())

    metas = await it_effect(body())
    assert metas == [
        Metadata("in0", 1, 0, 0, 0, 0, D.millis(100), D.millis(100)),
        Metadata("in1", 2, 0, 100, 100, 100, D.millis(200), D.millis(200)),
        Metadata("in2", 3, 0, 300, 300, 200, D.millis(400), D.millis(400)),
    ]


async def test_to_step_with_sleep_returns_outputs() -> None:
    """Schedule.ts:428-441 doc example: toStepWithSleep(recurs(3)) gives [0, 1]."""

    @gen
    def body():
        step = yield from to_step_with_sleep(recurs(3))
        return [(yield from step("first")), (yield from step("second"))]

    assert await it_effect(body()) == [0, 1]


async def test_each_allocation_has_its_own_state() -> None:
    """source Schedule.ts:262-287: per-run state lives in the allocated stepper, so two
    steppers of one schedule value count independently."""
    policy = up_to(exponential(10), times=2)

    @gen
    def body():
        first = yield from to_step(policy)
        second = yield from to_step(policy)
        a1 = yield from outcome(first(0, None))
        a2 = yield from outcome(first(0, None))
        b1 = yield from outcome(second(0, None))
        a3 = yield from outcome(first(0, None))
        return [a1, a2, b1, a3]

    assert await it_effect(body()) == [
        (D.millis(10), D.millis(10)),
        (D.millis(20), D.millis(20)),
        (D.millis(10), D.millis(10)),
        ("done", D.millis(40)),
    ]


async def test_while_sees_metadata_and_stops_with_output() -> None:
    """source Schedule.ts:1400-1412: the predicate sees input, output, delay and attempt; a
    false verdict completes with that step's output."""
    seen: list[Metadata[int, str]] = []

    def check(meta: Metadata[int, str]) -> bool:
        seen.append(meta)
        return meta.input != "stop"

    @gen
    def body():
        step = yield from to_step(while_(spaced(5), check))
        return (yield from each_outcome(step, [(0, "go"), (7, "stop")]))

    assert await it_effect(body()) == [(0, D.millis(5)), ("done", 1)]
    assert [(m.input, m.attempt, m.elapsed, m.output, m.duration) for m in seen] == [
        ("go", 1, 0, 0, D.millis(5)),
        ("stop", 2, 7, 1, D.millis(5)),
    ]


class Boom(Exception): ...


async def test_while_effectful_predicate_failure_fails_step() -> None:
    """source Schedule.ts:1407-1410: an effectful verdict's failure fails the step."""

    def check(_: Metadata[int, object]) -> Effect[bool, Boom, Never]:
        return fail(Boom())

    @gen
    def body():
        step = yield from to_step(while_(forever, check))
        return (yield from step(0, None).catch_all(lambda e: succeed(type(e).__name__)))

    assert await it_effect(body()) == "Boom"


# -- custom steppers: allocation and step failures, environment -----------------------------------


class Budget(Tag[int], key="test/schedule/Budget"): ...


class Exhausted(Exception): ...


def budgeted() -> Schedule[int, str, Exhausted, Budget]:
    """A custom stepper: allocation reads a service and owns a counter; a step past the
    budget fails with a typed error, an input of "end" completes."""

    @gen
    def allocate():
        budget = yield from Budget()
        used = [0]

        def step(
            _now: float, input: str
        ) -> Effect[tuple[int, Duration], Exhausted | Done[int], Never]:
            if input == "end":
                return done(used[0])
            used[0] += 1
            if used[0] > budget:
                return fail(Exhausted(used[0]))
            return succeed((used[0], D.millis(1)))

        return step

    return from_step(allocate())


async def test_custom_stepper_environment_and_typed_step_failure() -> None:
    """source Schedule.ts:262-274: the allocation's environment is the schedule's R; a typed
    step failure is a failure, not completion."""

    @gen
    def body():
        step = yield from to_step(budgeted())
        first = yield from outcome(step(0, "a"))
        second = yield from outcome(step(0, "b")).catch_all(lambda e: succeed(repr(e)))
        return first, second

    program = provide(Budget.context(1))(body())
    assert await it_effect(program) == ((1, D.millis(1)), "Exhausted(2)")


async def test_custom_stepper_completion_carries_leftover() -> None:
    @gen
    def body():
        step = yield from to_step(budgeted())
        yield from step(0, "a")
        return (yield from outcome(step(0, "end")))

    assert await it_effect(provide(Budget.context(5))(body())) == ("done", 1)


async def test_allocation_failure_is_deferred_to_each_step() -> None:
    """source Schedule.ts:358-368: toStep never fails; each step fails with the allocation's
    cause, and the allocation is not retried."""
    allocations: list[int] = []

    def allocate() -> Effect[
        Callable[[float, object], Effect[tuple[int, Duration], Never, Never]], Boom, Never
    ]:
        allocations.append(1)
        return fail(Boom())

    policy = from_step(suspend(allocate))

    @gen
    def body():
        step = yield from to_step(policy)
        results: list[object] = []
        for _ in range(2):
            results.append(
                (yield from step(0, None).catch_all(lambda e: succeed(type(e).__name__)))
            )
        return results

    assert await it_effect(body()) == ["Boom", "Boom"]
    assert allocations == [1]


async def test_from_step_with_metadata_counts_per_run() -> None:
    """source Schedule.ts:322-331: metadata is per allocation."""

    def step(meta: InputMetadata[str]) -> Effect[tuple[str, Duration], Done[str], Never]:
        if meta.attempt > 2:
            return done("finished")
        return succeed((f"{meta.attempt}:{meta.input}", D.millis(250)))

    policy = from_step_with_metadata(succeed(step))

    @gen
    def body():
        results: list[list[Any]] = []
        for _ in range(2):
            stepper = yield from to_step(policy)
            results.append((yield from each_outcome(stepper, [(0, x) for x in "xyz"])))
        return results

    run_once = [("1:x", D.millis(250)), ("2:y", D.millis(250)), ("done", "finished")]
    assert await it_effect(body()) == [run_once, run_once]
