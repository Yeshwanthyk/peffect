"""Retry on typed failures and repeat on successes, driven by a Schedule.

    transient = lambda e: isinstance(e, (ConnectError, ServiceUnavailable))
    body = yield from retry(fetch(url), up_to(exponential("100 millis"), times=3), while_=transient)
    yield from repeat(poll_once(), spaced("30 seconds"))

`retry` runs the effect; on a recoverable typed failure it steps the schedule with that error,
sleeps the delay on the fiber's Clock, and runs the effect again. When the schedule completes it
fails with the last error. `repeat` runs the effect; on success it steps with the value, sleeps,
and runs again, returning the schedule's completion output. Each run allocates its own stepper,
so one policy value can drive any number of concurrent or repeated runs.

What is recoverable is upstream's findRecoverableError (internal/effect.ts:194-200): the first
typed failure, unless the cause also holds a defect, in which case the cause passes through with
its typed failures elected to defects. Interruption alongside a typed failure does not block
recovery; a cause with only interruption is not retried. Interrupting the retrying fiber during
a backoff interrupts the sleep.

Every run of the effect sees `CurrentMetadata` for the step that led to it (the default on the
first run); the caller's value is restored however that run ends.

Options (``schedule`` positional or keyword, then keyword-only ``while_``/``until``/``times``)
follow buildFromOptions: given any option, the schedule is wrapped in `passthrough` so a
repeat returns the last value, and the options are checked after each step in that order.

Pinned Effect v4 (vendor/effect-v4, 289a53f7) packages/effect/src/internal/schedule.ts:
repeatOrElse :13-46, retryOrElse :48-80, repeat :82-127, retry :129-174, buildFromOptions
:209-233; option types Effect.ts:4182-4215. Not ported: the builder-function overload,
refinement narrowing of ``while``/``until`` in E, ``schedule_from``.
"""

from __future__ import annotations

from collections.abc import Callable
from enum import Enum
from typing import Any, Never, overload

from .cause import Cause, Done, Fail
from .context import provide
from .core import Effect, Exit, Failure, Success, exit_, fail, succeed
from .option import Option, Some
from .pull import filter_done
from .schedule import (
    CurrentMetadata,
    Metadata,
    Schedule,
    forever,
    passthrough,
    to_step_with_metadata,
    while_,
)

type Predicate[In, E, R] = Callable[[In], bool | Effect[bool, E, R]]
"""A ``while_``/``until`` option: a plain bool, or an effect whose failure fails the run."""


class _Omitted(Enum):
    OPTION = 0


def _with_metadata[A, E, R](
    self: Effect[A, E, R], meta: Metadata[object, object] | None
) -> Effect[A, E, R]:
    """Run ``self`` seeing ``meta`` (the default before the first step); `provide` restores
    the caller's CurrentMetadata on every exit, including interruption."""
    current = CurrentMetadata.default() if meta is None else meta
    return provide(CurrentMetadata.context(current))(self)


def _recover[A, E, R, E2](
    self: Effect[A, E, R], handler: Callable[[E], Effect[A, E2, R]]
) -> Effect[A, E2, R]:
    """catchCauseFilter(findRecoverableError) (internal/effect.ts:194-200, :2741-2756): the
    first typed failure goes to ``handler`` unless a defect is present; then the cause passes
    through with its typed failures elected to defects. Interrupt-only causes pass through.

    Like upstream, the passed-through cause is typed as carrying no E (``Cause[Any]`` here):
    election leaves only a Done as a Fail, and the drivers' own types already admit it."""

    def recover(cause: Cause[Any]) -> Effect[A, E2, R]:
        if cause.defects:
            return Failure(cause.elect_defects())
        for reason in cause.reasons:
            if isinstance(reason, Fail):
                return handler(reason.error)
        return Failure(cause)

    return self.catch_cause(recover)


def _decide[In, E, R](
    check: Predicate[In, E, R] | None, *, negate: bool
) -> Callable[[Metadata[object, In]], Effect[bool, E, R]] | None:
    if check is None:
        return None

    def decided(meta: Metadata[object, In]) -> Effect[bool, E, R]:
        verdict = check(meta.input)
        effect = verdict if isinstance(verdict, Effect) else succeed(verdict)
        return effect.map(lambda ok: not ok) if negate else effect

    return decided


def _within(times: int | None) -> Callable[[Metadata[object, object]], bool] | None:
    if times is None:
        return None

    def within(meta: Metadata[object, object]) -> bool:
        return meta.attempt <= times

    return within


def _policy[In, E, R](
    schedule: Schedule[object, In, E, R] | None,
    while_option: Predicate[In, E, R] | None,
    until: Predicate[In, E, R] | None,
    times: int | None,
) -> Schedule[object, In, E, R]:
    """buildFromOptions (internal/schedule.ts:209-233): checks run in this order after the
    schedule's own step. A bare schedule is used as given."""
    options: tuple[Callable[[Metadata[object, In]], bool | Effect[bool, E, R]] | None, ...] = (
        _decide(while_option, negate=False),
        _decide(until, negate=True),
        _within(times),
    )
    checks = [check for check in options if check is not None]
    if schedule is not None and not checks:
        return schedule
    policy: Schedule[object, In, E, R] = passthrough(forever if schedule is None else schedule)
    for check in checks:
        policy = while_(policy, check)
    return policy


# -- retry ----------------------------------------------------------------------------------------


def retry_or_else[A, E, R, B, E2](
    self: Effect[A, E, R],
    schedule: Schedule[B, E, E2, R],
    or_else: Callable[[E, B], Effect[A, E2, R]],
) -> Effect[A, E2, R]:
    """Retry ``self`` on recoverable failures while ``schedule`` continues; when it completes,
    run ``or_else(last_error, schedule_output)`` (retryOrElse, internal/schedule.ts:48-80).
    A schedule failure fails the result. Defects and pure interruption pass through."""

    def with_step(
        step: Callable[[E], Effect[Metadata[B, E], E2 | Done[B], R]],
    ) -> Effect[A, E2, R]:
        def attempt(meta: Metadata[B, E] | None) -> Effect[A, E2, R]:
            def on_error(error: E) -> Effect[A, E2, R]:
                def decide(stepped: Exit[Metadata[B, E], E2 | Done[B]]) -> Effect[A, E2, R]:
                    if isinstance(stepped, Success):
                        return attempt(stepped.value)
                    halted = filter_done(stepped.cause)
                    if isinstance(halted, Failure):
                        return halted
                    return or_else(error, halted.value.value)  # exhausted: the last error

                return exit_(step(error)).flat_map(decide)

            return _recover(_with_metadata(self, meta), on_error)

        return attempt(None)

    return to_step_with_metadata(schedule).flat_map(with_step)


def retry[A, E, R, E2 = Never](
    self: Effect[A, E, R],
    schedule: Schedule[object, E, E2, R] | None = None,
    *,
    while_: Predicate[E, E2, R] | None = None,
    until: Predicate[E, E2, R] | None = None,
    times: int | None = None,
) -> Effect[A, E | E2, R]:
    """Run ``self``; on a recoverable typed failure, step ``schedule`` (default: forever, no
    delay), wait, and run again. Exhaustion fails with the last error (retry, :129-174).

    ``while_`` retries only errors it accepts, ``until`` stops at the first it accepts, and
    ``times`` caps the retries; each is checked after the schedule's own step. A predicate's
    failure fails the retry. Defects and pure interruption are never retried."""
    policy = _policy(schedule, while_, until, times)

    def give_up(error: E, _output: object) -> Effect[A, E | E2, R]:
        return fail(error)

    return retry_or_else(self, policy, give_up)


# -- repeat ---------------------------------------------------------------------------------------


def repeat_or_else[A, E, R, B, E2](
    self: Effect[A, E, R],
    schedule: Schedule[B, A, E, R],
    or_else: Callable[[E, Option[Metadata[B, A]]], Effect[B, E2, R]],
) -> Effect[B, E2, R]:
    """Run ``self``, then step ``schedule`` with each success and run again until it completes;
    succeed with its completion output (repeatOrElse, internal/schedule.ts:13-46). A recoverable
    failure of ``self`` or of a step goes to ``or_else`` with the last step's metadata, ``None``
    before the first step. Defects and pure interruption pass through."""

    def with_step(
        step: Callable[[A], Effect[Metadata[B, A], E | Done[B], R]],
    ) -> Effect[B, E2, R]:
        meta: Metadata[B, A] | None = None  # owned by this run

        def loop(value: A) -> Effect[B, E, R]:
            def decide(stepped: Exit[Metadata[B, A], E | Done[B]]) -> Effect[B, E, R]:
                nonlocal meta
                if isinstance(stepped, Success):
                    meta = stepped.value
                    return _with_metadata(self, meta).flat_map(loop)
                halted = filter_done(stepped.cause)
                if isinstance(halted, Failure):
                    return halted
                return succeed(halted.value.value)

            return exit_(step(value)).flat_map(decide)

        def failed(error: E) -> Effect[B, E2, R]:
            return or_else(error, None if meta is None else Some(meta))

        return _recover(_with_metadata(self, None).flat_map(loop), failed)

    return to_step_with_metadata(schedule).flat_map(with_step)


@overload
def repeat[A, E, R, B](
    self: Effect[A, E, R], schedule: Schedule[B, A, E, R]
) -> Effect[B, E, R]: ...
@overload
def repeat[A, E, R](
    self: Effect[A, E, R],
    schedule: Schedule[object, A, E, R] | None = None,
    *,
    while_: Predicate[A, E, R] | None = None,
    until: Predicate[A, E, R] | None = None,
    times: int | None = None,
) -> Effect[A, E, R]: ...
def repeat(
    self: Effect[Any, Any, Any],
    schedule: Schedule[Any, Any, Any, Any] | None = None,
    *,
    while_: Predicate[Any, Any, Any] | _Omitted | None = _Omitted.OPTION,
    until: Predicate[Any, Any, Any] | _Omitted | None = _Omitted.OPTION,
    times: int | _Omitted | None = _Omitted.OPTION,
) -> Effect[Any, Any, Any]:
    """Run ``self``, then again after each success while ``schedule`` continues (repeat,
    :82-127). With a bare schedule, succeed with its completion output (``recurs(n)`` gives
    ``n``); with any option, with the last value. ``times=n`` runs ``self`` ``n + 1`` times.
    The first failure fails the repeat."""
    # Even an explicit None selects the options overload's last-value result.
    has_options = any(not isinstance(option, _Omitted) for option in (while_, until, times))
    policy = _policy(
        passthrough(schedule) if schedule is not None and has_options else schedule,
        None if isinstance(while_, _Omitted) else while_,
        None if isinstance(until, _Omitted) else until,
        None if isinstance(times, _Omitted) else times,
    )

    def give_up(error: object, _meta: object) -> Effect[Never, object, Never]:
        return fail(error)

    return repeat_or_else(self, policy, give_up)


__all__ = ["Predicate", "repeat", "repeat_or_else", "retry", "retry_or_else"]
