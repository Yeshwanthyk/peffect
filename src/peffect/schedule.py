"""Schedules: recurrence policies stepped once per decision, with a fresh stepper per run.

    policy = up_to(exponential("100 millis"), times=3)     # 100, 200, 400 ms, then done
    yield from retry(fetch(), policy, while_=lambda e: isinstance(e, Transient))
    yield from repeat(poll(), spaced("30 seconds"))

A ``Schedule[Out, In, E, R]`` holds one effect that *allocates* a step function. Every run
(each retry, repeat or `to_step`) runs that effect again, so per-run state such as the attempt
count lives in the new stepper and two runs of one schedule never share it. A step receives
the time and an input and either succeeds with ``(output, delay)`` or fails with
``Done(output)`` to stop: completion is a typed failure in the Pull style
(``peffect.pull``), so a step can also fail with a real ``E``.

Pinned Effect v4 (vendor/effect-v4, 289a53f7) packages/effect/src/Schedule.ts:
Schedule/InputMetadata/Metadata/CurrentMetadata :55-113, fromStep :262-274, metadataFn
:276-287, fromStepWithMetadata :322-331, toStep :358-368, toStepWithMetadata :392-418,
toStepWithSleep :443-452, exponential :885-896, passthrough :1166-1175, recurs :1211-1212,
spaced :1241-1244, upTo :1339-1368, while :1370-1412, forever :1509.

Python adaptations: data-first functions instead of ``dual``/``pipe``; ``while_`` because
``while`` is a keyword; snake_case metadata fields. ``exponential`` past float range is an
infinite delay, as JavaScript's ``Math.pow`` overflow is, rather than an ``OverflowError``.
Not ported: jitter (needs Random), fixed/windowed/fibonacci/during/cron, the
both/either/andThen algebra, map/tap/addDelay/modifyDelay, refinement-narrowing overloads of
``while``, and ``identity``.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, Never, TypeVar, final, overload

from .cause import Cause, Done
from .clock import ClockService, clock_with, sleep
from .context import Reference
from .core import Effect, fail_cause, succeed, suspend
from .duration import Duration, Input, from_input_unsafe, millis, order, to_millis, zero
from .pull import catch_done, done

type StepFn[Out, In, E, R] = Callable[[float, In], Effect[tuple[Out, Duration], E | Done[Out], R]]
"""``(now_millis, input)`` to ``(output, delay)``, or a ``Done(output)`` failure to stop."""

type _Stepped[Out, E, R] = Effect[tuple[Out, Duration], E | Done[Out], R]

type MetadataStepFn[Out, In, E, R] = Callable[[In], Effect[Metadata[Out, In], E | Done[Out], R]]
"""A stepper that reads the Clock, steps, sleeps the delay, and returns the step's metadata."""


@final
class Schedule[Out, In, E = Never, R = Never]:
    """A recurrence policy: ``Out`` per step, consuming ``In``, failing with ``E``, needing ``R``.

    ``In`` is contravariant: a ``Schedule[X, object]`` accepts any input, while a schedule over
    ``Transient`` errors cannot drive a retry whose effect may also fail with ``Fatal``. Build
    one with the constructors below or `from_step`; the step effect is run again per execution.
    """

    __slots__ = ("_step",)

    def __init__(self, step: Effect[StepFn[Out, In, E, R], E, R]) -> None:
        self._step = step

    @property
    def step(self) -> Effect[StepFn[Out, In, E, R], E, R]:
        """The effect that allocates a fresh step function (Schedule.ts:139-144)."""
        return self._step


# Explicit covariant variables, as cause.Fail: inferred variance would be invariant because
# Python 3.13 dataclasses synthesize ``__replace__``, which takes the field types.
In_co = TypeVar("In_co", covariant=True)
Out_co = TypeVar("Out_co", covariant=True)


@dataclass(frozen=True, slots=True)
class InputMetadata(Generic[In_co]):
    """What a metadata-aware step sees (Schedule.ts:63-70). ``attempt`` counts this stepper's
    steps from 1; times are the Clock's milliseconds."""

    input: In_co
    attempt: int
    start: float
    now: float
    elapsed: float
    elapsed_since_previous: float


@dataclass(frozen=True, slots=True)
class Metadata(InputMetadata[In_co], Generic[Out_co, In_co]):
    """InputMetadata plus the step's output and delay (Schedule.ts:78-81)."""

    output: Out_co
    duration: Duration


@final
class CurrentMetadata(Reference[Metadata[object, object]], key="effect/Schedule/CurrentMetadata"):
    """The metadata of the schedule step that led to the current run of a retried or repeated
    effect (Schedule.ts:101-113). The first run sees the default: attempt 0, ``None`` input and
    output, zero times and delay. Retry and repeat provide it per run and restore the outer
    value however the run ends."""

    @classmethod
    def default(cls) -> Metadata[object, object]:
        return Metadata(
            input=None,
            attempt=0,
            start=0,
            now=0,
            elapsed=0,
            elapsed_since_previous=0,
            output=None,
            duration=zero,
        )


@final
class _Attempts:
    """One stepper's counter (metadataFn, Schedule.ts:276-287). Owned by the stepper that
    allocated it, so it is per run."""

    __slots__ = ("attempt", "previous", "start")

    def __init__(self) -> None:
        self.attempt = 0
        self.start: float | None = None
        self.previous: float | None = None

    def next[In](self, now: float, input: In) -> InputMetadata[In]:
        start = now if self.start is None else self.start
        self.start = start
        since_previous = 0 if self.previous is None else now - self.previous
        self.previous = now
        self.attempt += 1
        return InputMetadata(input, self.attempt, start, now, now - start, since_previous)


def _with_output[Out, In](
    meta: InputMetadata[In], output: Out, delay: Duration
) -> Metadata[Out, In]:
    return Metadata(
        input=meta.input,
        attempt=meta.attempt,
        start=meta.start,
        now=meta.now,
        elapsed=meta.elapsed,
        elapsed_since_previous=meta.elapsed_since_previous,
        output=output,
        duration=delay,
    )


# -- constructors and destructors -----------------------------------------------------------------


# Exact-Done-first overloads (as peffect.pull.catch_done): a step that only completes must not
# put Done into the schedule's E. The allocation and the step share E and R.
@overload
def from_step[Out, In, E, R](
    step: Effect[Callable[[float, In], Effect[tuple[Out, Duration], Done[Out], R]], E, R],
) -> Schedule[Out, In, E, R]: ...
@overload
def from_step[Out, In, E, R](
    step: Effect[Callable[[float, In], Effect[tuple[Out, Duration], E | Done[Out], R]], E, R],
) -> Schedule[Out, In, E, R]: ...
def from_step[Out, In, E, R](
    step: Effect[Callable[[float, In], Effect[tuple[Out, Duration], E | Done[Out], R]], E, R],
) -> Schedule[Out, In, E, R]:
    """A schedule from an effect that allocates its step function (fromStep, :262-274). The
    allocation runs once per execution; put per-run state inside it."""
    return Schedule(step)


type _MetaStep[Out, In, E, R] = Callable[
    [InputMetadata[In]], Effect[tuple[Out, Duration], E | Done[Out], R]
]


@overload
def from_step_with_metadata[Out, In, E, R](
    step: Effect[Callable[[InputMetadata[In]], Effect[tuple[Out, Duration], Done[Out], R]], E, R],
) -> Schedule[Out, In, E, R]: ...
@overload
def from_step_with_metadata[Out, In, E, R](
    step: Effect[_MetaStep[Out, In, E, R], E, R],
) -> Schedule[Out, In, E, R]: ...
def from_step_with_metadata[Out, In, E, R](
    step: Effect[_MetaStep[Out, In, E, R], E, R],
) -> Schedule[Out, In, E, R]:
    """`from_step` whose step receives this run's attempt and timing (:322-331)."""

    def allocate(f: _MetaStep[Out, In, E, R]) -> StepFn[Out, In, E, R]:
        attempts = _Attempts()
        return lambda now, input: f(attempts.next(now, input))

    return from_step(step.map(allocate))


def to_step[Out, In, E, R](
    schedule: Schedule[Out, In, E, R],
) -> Effect[StepFn[Out, In, E, R], Never, R]:
    """Allocate a step function. A failing allocation is deferred: every step then fails with
    its cause (toStep, :358-368)."""

    def deferred(cause: Cause[E]) -> Effect[StepFn[Out, In, E, R], Never, Never]:
        def failing(_now: float, _input: In) -> Effect[tuple[Out, Duration], E | Done[Out], R]:
            return fail_cause(cause)

        return succeed(failing)

    return schedule.step.catch_cause(deferred)


def to_step_with_metadata[Out, In, E, R](
    schedule: Schedule[Out, In, E, R],
) -> Effect[MetadataStepFn[Out, In, E, R], Never, R]:
    """Allocate a stepper that reads the Clock's time, steps, sleeps the returned delay on the
    fiber's Clock, then returns the step's Metadata (toStepWithMetadata, :392-418)."""

    def with_clock(clock: ClockService) -> Effect[MetadataStepFn[Out, In, E, R], Never, R]:
        def allocate(step: StepFn[Out, In, E, R]) -> MetadataStepFn[Out, In, E, R]:
            attempts = _Attempts()

            def run(input: In) -> Effect[Metadata[Out, In], E | Done[Out], R]:
                def go() -> Effect[Metadata[Out, In], E | Done[Out], R]:
                    now = clock.current_time_millis_unsafe()

                    def after(
                        result: tuple[Out, Duration],
                    ) -> Effect[Metadata[Out, In], Never, Never]:
                        output, delay = result
                        meta = _with_output(attempts.next(now, input), output, delay)
                        return sleep(delay).as_(meta)

                    return step(now, input).flat_map(after)

                return suspend(go)

            return run

        return to_step(schedule).map(allocate)

    return clock_with(with_clock)


def to_step_with_sleep[Out, In, E, R](
    schedule: Schedule[Out, In, E, R],
) -> Effect[Callable[[In], Effect[Out, E | Done[Out], R]], Never, R]:
    """`to_step_with_metadata`, keeping only each step's output (:443-452)."""

    def allocate(
        step: MetadataStepFn[Out, In, E, R],
    ) -> Callable[[In], Effect[Out, E | Done[Out], R]]:
        return lambda input: step(input).map(lambda meta: meta.output)

    return to_step_with_metadata(schedule).map(allocate)


# -- combinators -----------------------------------------------------------------------------------


# One E/R shared by the schedule and the predicate: pyright reports a union of two
# function-scoped typevars that both solve to Never as Unknown; one shared typevar widens.
def while_[Out, In, E, R](
    self: Schedule[Out, In, E, R],
    predicate: Callable[[Metadata[Out, In]], bool | Effect[bool, E, R]],
) -> Schedule[Out, In, E, R]:
    """Continue while ``predicate`` holds for the step's metadata; when it doesn't, stop with
    that step's output (while, :1370-1412). The predicate may be effectful; its failure fails
    the step. Metadata counts this combinator's steps, per run."""

    def allocate(step: StepFn[Out, In, E, R]) -> StepFn[Out, In, E, R]:
        attempts = _Attempts()

        def checked(now: float, input: In) -> _Stepped[Out, E, R]:
            def check(result: tuple[Out, Duration]) -> _Stepped[Out, E, R]:
                output, delay = result
                verdict = predicate(_with_output(attempts.next(now, input), output, delay))
                decided = verdict if isinstance(verdict, Effect) else succeed(verdict)

                def keep_or_stop(ok: bool) -> Effect[tuple[Out, Duration], Done[Out], Never]:
                    return succeed(result) if ok else done(output)

                return decided.flat_map(keep_or_stop)

            return step(now, input).flat_map(check)

        return checked

    return from_step(to_step(self).map(allocate))


def passthrough[Out, In, E, R](self: Schedule[Out, In, E, R]) -> Schedule[In, In, E, R]:
    """Same decisions and delays, but each output (and the completion) is the step's input
    (passthrough, :1166-1175). Repeat uses it to return the last value."""

    def allocate(step: StepFn[Out, In, E, R]) -> StepFn[In, In, E, R]:
        def forwarded(now: float, input: In) -> Effect[tuple[In, Duration], E | Done[In], R]:
            def stop(_output: Out) -> Effect[Never, Done[In], Never]:
                return done(input)

            def replace(result: tuple[Out, Duration]) -> tuple[In, Duration]:
                return (input, result[1])

            return catch_done(step(now, input).map(replace), stop)

        return forwarded

    return from_step(to_step(self).map(allocate))


def up_to[Out, In, E, R](
    self: Schedule[Out, In, E, R], *, times: int | None = None, duration: Input | None = None
) -> Schedule[Out, In, E, R]:
    """Stop after ``times`` steps, or once more than ``duration`` has elapsed since this run's
    first step, whichever comes first (upTo, :1339-1368). ``duration`` is decoded now: invalid
    input raises ValueError here. With neither option, ``self`` unchanged in behavior."""
    limit = None if duration is None else from_input_unsafe(duration)

    def within(meta: Metadata[Out, In]) -> bool:
        if times is not None and meta.attempt > times:
            return False
        return limit is None or order(millis(meta.elapsed), limit) <= 0

    return while_(self, within)


# -- constructors ----------------------------------------------------------------------------------


def spaced(duration: Input) -> Schedule[int, object]:
    """Recur forever, ``duration`` after each run ends; outputs the recurrence count from 0
    (spaced, :1241-1244). ``duration`` is decoded now."""
    delay = from_input_unsafe(duration)

    def step(meta: InputMetadata[object]) -> Effect[tuple[int, Duration], Never, Never]:
        return succeed((meta.attempt - 1, delay))

    return from_step_with_metadata(succeed(step))


forever: Schedule[int, object] = spaced(zero)
"""Recur forever with no delay; outputs the recurrence count from 0 (:1509)."""


def recurs(times: int) -> Schedule[int, object]:
    """Recur ``times`` times with no delay, so the effect runs ``times + 1`` times in total;
    ``recurs(0)`` still runs it once (recurs, :1211-1212)."""

    def within(meta: Metadata[int, object]) -> bool:
        return meta.attempt <= times

    return while_(forever, within)


def exponential(base: Input, factor: float = 2) -> Schedule[Duration, object]:
    """Recur forever with delays ``base * factor ** n`` for n = 0, 1, ...; outputs each delay
    (exponential, :885-896). ``base`` is decoded now. Bound it with `up_to` for retries."""
    base_millis = to_millis(from_input_unsafe(base))

    def step(meta: InputMetadata[object]) -> Effect[tuple[Duration, Duration], Never, Never]:
        try:
            scale = math.pow(factor, meta.attempt - 1)
        except OverflowError:
            scale = math.inf
        delay = millis(base_millis * scale)
        return succeed((delay, delay))

    return from_step_with_metadata(succeed(step))


__all__ = [
    "CurrentMetadata",
    "InputMetadata",
    "Metadata",
    "MetadataStepFn",
    "Schedule",
    "StepFn",
    "exponential",
    "forever",
    "from_step",
    "from_step_with_metadata",
    "passthrough",
    "recurs",
    "spaced",
    "to_step",
    "to_step_with_metadata",
    "to_step_with_sleep",
    "up_to",
    "while_",
]
