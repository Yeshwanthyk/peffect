"""retry / repeat driven by a Schedule.

Upstream is pinned at vendor/effect-v4 289a53f7: packages/effect/src/internal/schedule.ts
(repeatOrElse :13-46, retryOrElse :48-80, repeat :82-127, retry :129-174, buildFromOptions
:209-233), the recoverable-error filter internal/effect.ts:194-200, and the repeat/retry cases of
packages/effect/test/Effect.test.ts. Cases ported from a test name it; the rest pin the source.
Delays are driven by the TestClock: fork the retrying work, then adjust.
"""

from typing import Any, Never

import pytest

import peffect.duration as D
from peffect import (
    Effect,
    Exit,
    Failure,
    Layer,
    Tag,
    current_time_millis,
    die,
    exit_,
    fail,
    fail_cause,
    fork,
    gen,
    provide,
    provide_layer,
    run,
    scoped,
    succeed,
    suspend,
    sync,
)
from peffect.cause import Cause, Die, Done, Fail
from peffect.duration import Duration
from peffect.option import Option, Some
from peffect.retry import repeat, repeat_or_else, retry, retry_or_else
from peffect.schedule import (
    CurrentMetadata,
    Metadata,
    Schedule,
    exponential,
    forever,
    from_step,
    recurs,
    spaced,
    up_to,
    while_,
)
from peffect.testing import TestClock

TEST_ENV = Layer.merge_all(TestClock.layer())


async def it_effect(body: Effect[Any, Any, Any]) -> Any:
    """`it.effect`: scoped, with a TestClock."""
    return await run(provide_layer(TEST_ENV)(scoped(body)))


class Transient(Exception): ...


class Fatal(Exception): ...


def scripted[E](log: list[float], errors: list[E], value: str = "ok") -> Effect[str, E, Never]:
    """Each run records the Clock time, then fails with the next scripted error, or succeeds
    with ``value`` once the script runs out."""

    @gen
    def attempt():
        log.append((yield from current_time_millis))
        index = len(log) - 1
        if index < len(errors):
            return (yield from fail(errors[index]))
        return value

    return suspend(attempt)


def cause_of(exit: Exit[Any, Any]) -> Cause[Any]:
    assert isinstance(exit, Failure)
    cause: Cause[Any] = exit.cause
    return cause


def reasons(exit: Exit[Any, Any]) -> tuple[Any, ...]:
    return cause_of(exit).reasons


def interrupted_only(exit: Exit[Any, Any]) -> bool:
    return cause_of(exit).is_interrupted_only


# -- retry: delays, exhaustion, options ------------------------------------------------------------


async def test_retry_exponential_exact_delays_and_last_error() -> None:
    """retryOrElse :48-80: step with each error, sleep its delay on the Clock, run again; on
    completion fail with the last error."""
    log: list[float] = []
    errors = [Transient(n) for n in range(4)]
    effect = retry(scripted(log, errors), up_to(exponential("100 millis"), times=3))

    @gen
    def body():
        fiber = yield from fork(exit_(effect))
        seen: list[list[float]] = []
        for step in (99, 1, 199, 1, 399, 1):
            yield from TestClock.adjust(step)
            seen.append(list(log))
        return seen, (yield from fiber.join())

    seen, exit = await it_effect(body())
    assert seen == [
        [0],
        [0, 100],
        [0, 100],
        [0, 100, 300],
        [0, 100, 300],
        [0, 100, 300, 700],
    ]
    assert reasons(exit) == (Fail(errors[3]),)


async def test_retry_recurs_zero_runs_once() -> None:
    log: list[float] = []
    exit = await it_effect(exit_(retry(scripted(log, [Transient()]), recurs(0))))
    assert len(log) == 1
    assert isinstance(exit, Failure)


async def test_retry_success_needs_no_retry() -> None:
    """Effect.test.ts "retry/nothing on success"."""
    log: list[float] = []
    assert await it_effect(retry(scripted(log, []), times=10_000)) == "ok"
    assert log == [0]


async def test_retry_recurs_runs_n_plus_one_attempts() -> None:
    """Effect.test.ts "retry/recurs": recurs(3) means 3 retries after the first attempt."""
    log: list[float] = []
    errors = [Transient(n) for n in range(9)]
    exit = await it_effect(exit_(retry(scripted(log, errors), recurs(3))))
    assert len(log) == 4
    assert reasons(exit) == (Fail(errors[3]),)


async def test_retry_times_option_caps_retries() -> None:
    log: list[float] = []
    errors = [Transient(n) for n in range(9)]
    exit = await it_effect(exit_(retry(scripted(log, errors), times=3)))
    assert len(log) == 4
    assert reasons(exit) == (Fail(errors[3]),)


async def test_retry_while_retries_only_selected_errors() -> None:
    """buildFromOptions :209-233: ``while_`` is checked after each step; an error it rejects
    fails at once."""
    log: list[float] = []
    errors: list[Transient | Fatal] = [Transient(), Transient(), Fatal()]

    def transient(error: Transient | Fatal) -> bool:
        return isinstance(error, Transient)

    exit = await it_effect(exit_(retry(scripted(log, errors), while_=transient)))
    assert len(log) == 3
    assert reasons(exit) == (Fail(errors[2]),)


async def test_retry_until_stops_at_first_accepted_error() -> None:
    log: list[float] = []
    errors: list[Transient | Fatal] = [Transient(), Fatal(), Transient()]

    def fatal(error: Transient | Fatal) -> bool:
        return isinstance(error, Fatal)

    exit = await it_effect(exit_(retry(scripted(log, errors), until=fatal)))
    assert len(log) == 2
    assert reasons(exit) == (Fail(errors[1]),)


async def test_retry_effectful_predicate_failure_fails_the_retry() -> None:
    """Effect.test.ts "retry/until - error" and "while - error": a predicate's failure fails the
    retry after the first attempt."""
    log: list[float] = []
    boom = Fatal("boom")

    def check(_: Transient) -> Effect[bool, Fatal, Never]:
        return fail(boom)

    exit = await it_effect(exit_(retry(scripted(log, [Transient()]), while_=check)))
    assert len(log) == 1
    assert reasons(exit) == (Fail(boom),)


async def test_retry_effectful_predicate_runs_after_each_error() -> None:
    log: list[float] = []
    checked: list[int] = []
    errors = [Transient(n) for n in range(5)]

    def check(error: Transient) -> Effect[bool, Never, Never]:
        return sync(lambda: checked.append(error.args[0]) or error.args[0] < 2)

    exit = await it_effect(exit_(retry(scripted(log, errors), while_=check)))
    assert checked == [0, 1, 2]
    assert reasons(exit) == (Fail(errors[2]),)


async def test_retry_or_else_receives_last_error_and_schedule_output() -> None:
    log: list[float] = []
    errors = [Transient(n) for n in range(5)]

    def fallback(error: Transient, output: int) -> Effect[str, Never, Never]:
        return succeed(f"{error.args[0]}/{output}")

    assert await it_effect(retry_or_else(scripted(log, errors), recurs(2), fallback)) == "2/2"
    assert len(log) == 3


# -- retry: what is recoverable (internal/effect.ts:194-200) ---------------------------------------


async def test_retry_does_not_retry_defects() -> None:
    log: list[float] = []
    boom = RuntimeError("defect")

    @gen
    def attempt():
        log.append((yield from current_time_millis))
        return (yield from die(boom))

    exit = await it_effect(exit_(retry(suspend(attempt), recurs(5))))
    assert len(log) == 1
    assert reasons(exit) == (Die(boom),)


async def test_retry_does_not_retry_pure_interruption() -> None:
    log: list[float] = []

    @gen
    def attempt():
        log.append((yield from current_time_millis))
        return (yield from fail_cause(Cause.interrupt()))

    exit = await it_effect(exit_(retry(suspend(attempt), recurs(5))))
    assert len(log) == 1
    assert interrupted_only(exit)


async def test_retry_recovers_typed_failure_alongside_interruption() -> None:
    """findRecoverableError picks the first Fail unless a Die is present; an Interrupt next to
    a typed failure does not block recovery."""
    log: list[float] = []

    @gen
    def attempt():
        log.append((yield from current_time_millis))
        if len(log) == 1:
            return (yield from fail_cause(Cause.fail(Transient()) + Cause.interrupt()))
        return "ok"

    assert await it_effect(retry(suspend(attempt), recurs(5))) == "ok"
    assert len(log) == 2


async def test_retry_does_not_retry_typed_failure_with_defect() -> None:
    """Effect.test.ts "retry does not retry typed failures accompanied by finalizer defects":
    the cause passes through with typed failures elected to defects."""
    log: list[float] = []
    error, defect = Transient(), RuntimeError("cleanup failed")

    @gen
    def attempt():
        log.append((yield from current_time_millis))
        return (yield from fail_cause(Cause.fail(error) + Cause.die(defect)))

    exit = await it_effect(exit_(retry(suspend(attempt), recurs(5))))
    assert len(log) == 1
    assert reasons(exit) == (Die(error), Die(defect))


async def test_retry_interrupted_during_backoff_stops_and_cleans_up() -> None:
    log: list[float] = []
    cleanup: list[str] = []
    effect = retry(scripted(log, [Transient()] * 5), spaced("1 second")).ensuring(
        sync(lambda: cleanup.append("done"))
    )

    @gen
    def body():
        fiber = yield from fork(effect)
        yield from TestClock.adjust(500)
        yield from fiber.interrupt()
        yield from TestClock.adjust(10_000)
        return fiber.exit

    exit = await it_effect(body())
    assert log == [0]
    assert cleanup == ["done"]
    assert interrupted_only(exit)


# -- CurrentMetadata -------------------------------------------------------------------------------


def recording_meta(
    seen: list[Metadata[object, object]], fail_until: int
) -> Effect[int, Transient, Never]:
    @gen
    def attempt():
        meta = yield from CurrentMetadata()
        seen.append(meta)
        if len(seen) <= fail_until:
            return (yield from fail(Transient()))
        return len(seen)

    return suspend(attempt)


async def test_retry_exposes_current_metadata_per_attempt() -> None:
    """Effect.test.ts "retry/CurrentMetadata": the default before the first step, then the
    metadata of the step that led to each attempt."""
    seen: list[Metadata[object, object]] = []
    assert await it_effect(retry(recording_meta(seen, 3), recurs(5))) == 4
    assert [(m.attempt, m.output) for m in seen] == [(0, None), (1, 0), (2, 1), (3, 2)]
    assert all(isinstance(m.input, Transient) for m in seen[1:])


OUTER = Metadata("outer", 99, 0, 0, 0, 0, "outer-output", D.zero)


@pytest.mark.parametrize(
    "inner",
    [
        pytest.param(succeed("ok"), id="success"),
        pytest.param(fail(Transient()), id="exhausted"),
        pytest.param(die(RuntimeError("defect")), id="defect"),
        pytest.param(fail_cause(Cause.interrupt()), id="interrupt"),
    ],
)
async def test_retry_and_repeat_restore_outer_metadata(inner: Effect[Any, Any, Never]) -> None:
    """Each run sees its own metadata through `provide`, which restores the caller's value
    however that run ends."""

    @gen
    def body():
        after: list[object] = []
        for driven in (retry(inner, recurs(2)), repeat(inner, recurs(2))):
            yield from exit_(driven)
            after.append((yield from CurrentMetadata()))
        return after

    assert await it_effect(provide(CurrentMetadata.context(OUTER))(body())) == [OUTER, OUTER]


async def test_nested_retry_sees_inner_then_outer_metadata() -> None:
    outer_seen: list[tuple[int, int]] = []
    inner_runs = [0]

    @gen
    def inner_attempt():
        inner_runs[0] += 1
        if inner_runs[0] % 2 == 1:
            return (yield from fail(Transient()))
        return "inner ok"

    @gen
    def outer_attempt():
        before = yield from CurrentMetadata()
        yield from retry(suspend(inner_attempt), recurs(1))
        after = yield from CurrentMetadata()
        outer_seen.append((before.attempt, after.attempt))
        if len(outer_seen) < 3:
            return (yield from fail(Fatal()))
        return "outer ok"

    assert await it_effect(retry(suspend(outer_attempt), recurs(5))) == "outer ok"
    assert outer_seen == [(0, 0), (1, 1), (2, 2)]


# -- independent runs, environment, custom steppers ------------------------------------------------


async def test_one_policy_drives_concurrent_and_repeated_runs_independently() -> None:
    policy = up_to(spaced(100), times=2)
    logs: list[list[float]] = [[], [], []]

    @gen
    def body():
        first = yield from fork(exit_(retry(scripted(logs[0], [Transient()] * 9), policy)))
        yield from TestClock.adjust(50)
        second = yield from fork(exit_(retry(scripted(logs[1], [Transient()] * 9), policy)))
        yield from TestClock.adjust(1_000)
        yield from first.join()
        yield from second.join()
        rerun = yield from fork(exit_(retry(scripted(logs[2], [Transient()] * 9), policy)))
        yield from TestClock.adjust(1_000)
        yield from rerun.join()

    await it_effect(body())
    assert logs == [[0, 100, 200], [50, 150, 250], [1050, 1150, 1250]]


async def test_rerunning_one_retry_effect_restarts_the_schedule() -> None:
    log: list[float] = []
    errors: list[Transient] = [Transient()] * 9
    effect = exit_(retry(scripted(log, errors), recurs(1)))

    @gen
    def body():
        yield from effect
        yield from effect

    await it_effect(body())
    assert len(log) == 4


class Limit(Tag[int], key="test/retry/Limit"): ...


class SetupFailed(Exception): ...


class StepFailed(Exception): ...


def limited() -> Schedule[int, object, Never, Limit]:
    """A schedule whose decision reads a service: R propagates to the retry."""

    @gen
    def within(meta: Metadata[int, object]):
        limit = yield from Limit()
        return meta.attempt <= limit

    return while_(forever, within)


async def test_schedule_environment_propagates_to_retry() -> None:
    log: list[float] = []
    effect = retry(scripted(log, [Transient()] * 9), limited())
    exit = await it_effect(provide(Limit.context(2))(exit_(effect)))
    assert len(log) == 3
    assert isinstance(exit, Failure)


def stepper(*, setup_fails: bool) -> Schedule[int, object, SetupFailed | StepFailed, Never]:
    """A custom effectful stepper: allocation may fail; the second step fails."""

    @gen
    def allocate():
        if setup_fails:
            yield from fail(SetupFailed())
        count = [0]

        def step(_now: float, _input: object) -> Effect[tuple[int, Duration], StepFailed, Never]:
            count[0] += 1
            if count[0] > 1:
                return fail(StepFailed())
            return succeed((count[0], D.zero))

        return step

    return from_step(allocate())


async def test_custom_stepper_setup_failure_fails_the_retry() -> None:
    log: list[float] = []
    exit = await it_effect(
        exit_(retry(scripted(log, [Transient()] * 9), stepper(setup_fails=True)))
    )
    assert len(log) == 1
    assert [type(r.error) for r in reasons(exit)] == [SetupFailed]


async def test_custom_stepper_step_failure_fails_the_retry() -> None:
    log: list[float] = []
    exit = await it_effect(
        exit_(retry(scripted(log, [Transient()] * 9), stepper(setup_fails=False)))
    )
    assert len(log) == 2
    assert [type(r.error) for r in reasons(exit)] == [StepFailed]


# -- repeat ----------------------------------------------------------------------------------------


def counter(log: list[float]) -> Effect[int, Never, Never]:
    @gen
    def run_once():
        log.append((yield from current_time_millis))
        return len(log)

    return suspend(run_once)


async def test_repeat_bare_schedule_returns_its_output() -> None:
    """Effect.test.ts "repeat/recurs": recurs(3) runs 4 times and returns 3."""
    log: list[float] = []
    assert await it_effect(repeat(counter(log), recurs(3))) == 3
    assert len(log) == 4


async def test_repeat_spaced_delays_on_the_clock() -> None:
    log: list[float] = []

    @gen
    def body():
        fiber = yield from fork(repeat(counter(log), up_to(spaced("1 second"), times=2)))
        yield from TestClock.adjust(999)
        early = list(log)
        yield from TestClock.adjust(2_000)
        return early, (yield from fiber.join())

    early, result = await it_effect(body())
    assert early == [0]
    assert log == [0, 1000, 2000]
    assert result == 2


async def test_repeat_times_returns_last_value() -> None:
    """Effect.test.ts "repeat/times": times=2 runs 3 times; options return the last value."""
    log: list[float] = []
    assert await it_effect(repeat(counter(log), times=2)) == 3


async def test_repeat_until_and_while() -> None:
    until_log: list[float] = []
    while_log: list[float] = []
    assert await it_effect(repeat(counter(until_log), until=lambda n: n >= 3)) == 3
    assert await it_effect(repeat(counter(while_log), while_=lambda n: n < 3)) == 3


async def test_repeat_runs_at_least_once() -> None:
    log: list[float] = []
    assert await it_effect(repeat(counter(log), while_=lambda _: False)) == 1
    assert len(log) == 1


async def test_repeat_effectful_until() -> None:
    log: list[float] = []

    def done_at_three(n: int) -> Effect[bool, Never, Never]:
        return succeed(n >= 3)

    assert await it_effect(repeat(counter(log), recurs(10), until=done_at_three)) == 3


async def test_repeat_failure_fails_the_repeat() -> None:
    log: list[float] = []
    errors = [Fatal()]
    exit = await it_effect(exit_(repeat(scripted(log, errors), recurs(5))))
    assert reasons(exit) == (Fail(errors[0]),)
    assert len(log) == 1


async def test_repeat_or_else_receives_error_and_last_metadata() -> None:
    """repeatOrElse :13-46: ``None`` before the first step, then the last step's metadata."""
    log: list[float] = []
    received: list[Option[Metadata[int, int]]] = []

    @gen
    def run_once():
        log.append((yield from current_time_millis))
        if len(log) == 3:
            return (yield from fail(Fatal()))
        return len(log)

    def fallback(error: Fatal, meta: Option[Metadata[int, int]]) -> Effect[int, Never, Never]:
        received.append(meta)
        return succeed(-1)

    assert await it_effect(repeat_or_else(suspend(run_once), recurs(9), fallback)) == -1
    [meta] = received
    assert isinstance(meta, Some)
    assert meta.value.attempt == 2

    received.clear()
    assert await it_effect(repeat_or_else(fail(Fatal()), recurs(9), fallback)) == -1
    assert received == [None]


async def test_repeat_of_an_effect_failing_with_done_fails_with_done() -> None:
    """Effect.test.ts "repeat/fails with Done": a Done raised by the effect is a failure, not
    the schedule's completion."""
    exit = await it_effect(exit_(repeat(fail(Done(42)), recurs(3))))
    assert repr(reasons(exit)) == repr((Fail(Done(42)),))  # Done compares by identity


async def test_repeat_elects_typed_failure_with_defect() -> None:
    error, defect = Fatal(), RuntimeError("cleanup failed")
    exit = await it_effect(
        exit_(repeat(fail_cause(Cause.fail(error) + Cause.die(defect)), recurs(3)))
    )
    assert reasons(exit) == (Die(error), Die(defect))


async def test_repeat_many_recurrences_is_stack_safe() -> None:
    log: list[float] = []
    assert await it_effect(repeat(counter(log), recurs(20_000))) == 20_000


# -- the HTTP worker composition ------------------------------------------------------------------


class ConnectError(Exception): ...


class ServiceUnavailable(Exception): ...


class NotFound(Exception): ...


type HttpError = ConnectError | ServiceUnavailable | NotFound


def is_transient(error: HttpError) -> bool:
    return isinstance(error, (ConnectError, ServiceUnavailable))


def fetch_with_retries(log: list[float], errors: list[HttpError]) -> Effect[str, HttpError, Never]:
    """Selected transient errors, retried with a bounded exponential delay."""
    return retry(
        scripted(log, errors, "body"),
        up_to(exponential("100 millis"), times=3),
        while_=is_transient,
    )


async def test_http_retry_recovers_transient_errors_with_backoff() -> None:
    log: list[float] = []

    @gen
    def body():
        fiber = yield from fork(fetch_with_retries(log, [ConnectError(), ServiceUnavailable()]))
        yield from TestClock.adjust(1_000)
        return (yield from fiber.join())

    assert await it_effect(body()) == "body"
    assert log == [0, 100, 300]


async def test_http_retry_fails_fast_on_permanent_error() -> None:
    log: list[float] = []
    missing = NotFound()

    @gen
    def body():
        fiber = yield from fork(exit_(fetch_with_retries(log, [ServiceUnavailable(), missing])))
        yield from TestClock.adjust(100)
        return (yield from fiber.join())

    exit = await it_effect(body())
    assert log == [0, 100]
    assert reasons(exit) == (Fail(missing),)


async def test_http_retry_gives_up_after_bounded_attempts() -> None:
    log: list[float] = []
    last = ServiceUnavailable(3)
    errors: list[HttpError] = [ConnectError(), ConnectError(), ConnectError(), last]

    @gen
    def body():
        fiber = yield from fork(exit_(fetch_with_retries(log, errors)))
        yield from TestClock.adjust(10_000)
        return (yield from fiber.join())

    exit = await it_effect(body())
    assert log == [0, 100, 300, 700]
    assert reasons(exit) == (Fail(last),)


@pytest.mark.parametrize("option", ["times", "while_", "until"])
async def test_repeat_explicit_none_returns_last_value(option: str) -> None:
    def stop(_now: float, _input: int) -> Effect[tuple[str, Duration], Done[str], Never]:
        return fail(Done("schedule output"))

    policy = from_step(succeed(stop))
    assert await run(repeat(succeed(10), policy)) == "schedule output"
    if option == "times":
        result = repeat(succeed(10), policy, times=None)
    elif option == "while_":
        result = repeat(succeed(10), policy, while_=None)
    else:
        result = repeat(succeed(10), policy, until=None)
    assert await run(result) == 10
