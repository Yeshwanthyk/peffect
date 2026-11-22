"""Synchronous operations on the core Exit cases, following Effect v4's Exit.ts.

The core cases can also run as Effects. Use these module functions to inspect or
transform an already available Exit immediately.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from inspect import getattr_static
from typing import Never, Protocol, TypeIs, overload

import peffect.option as option
import peffect.result as result

from .cause import Cause
from .core import EXIT_TYPE_ID as EXIT_TYPE_ID
from .core import Exit as Exit
from .core import Failure as Failure
from .core import Success as Success

void: Success[None] = Success(None)

_ABSENT_MARKER = object()


def succeed[A](value: A) -> Success[A]:
    return Success(value)


def fail_cause[E](cause: Cause[E]) -> Failure[E]:
    return Failure(cause)


def fail[E](error: E) -> Failure[E]:
    return Failure(Cause.fail(error))


def die(defect: object) -> Failure[Never]:
    return Failure(Cause.die(defect))


def interrupt(by: int | None = None) -> Failure[Never]:
    return Failure(Cause.interrupt(by))


def has_exit_brand(value: object) -> bool:
    """Check marker presence without promising a native Exit."""
    return getattr_static(value, EXIT_TYPE_ID, _ABSENT_MARKER) is not _ABSENT_MARKER


def is_exit(value: object) -> TypeIs[Exit[object, object]]:
    return issubclass(type(value), (Success, Failure))


def is_success[A, E](self: Exit[A, E]) -> TypeIs[Success[A]]:
    return issubclass(type(self), Success)


def is_failure[A, E](self: Exit[A, E]) -> TypeIs[Failure[E]]:
    return issubclass(type(self), Failure)


def has_fails(self: Exit[object, object]) -> bool:
    return isinstance(self, Failure) and self.cause.has_fails()


def has_dies(self: Exit[object, object]) -> bool:
    return isinstance(self, Failure) and self.cause.has_dies()


def has_interrupts(self: Exit[object, object]) -> bool:
    return isinstance(self, Failure) and self.cause.is_interrupted


def filter_success[A = Never, E = Never](self: Exit[A, E]) -> result.Result[Success[A], Failure[E]]:
    return result.succeed(self) if isinstance(self, Success) else result.fail(self)


def filter_value[A = Never, E = Never](self: Exit[A, E]) -> result.Result[A, Failure[E]]:
    return result.succeed(self.value) if isinstance(self, Success) else result.fail(self)


def filter_failure[A = Never, E = Never](self: Exit[A, E]) -> result.Result[Failure[E], Success[A]]:
    return result.succeed(self) if isinstance(self, Failure) else result.fail(self)


def filter_cause[A = Never, E = Never](self: Exit[A, E]) -> result.Result[Cause[E], Success[A]]:
    return result.succeed(self.cause) if isinstance(self, Failure) else result.fail(self)


def find_error[A = Never, E = Never](self: Exit[A, E]) -> result.Result[E, Exit[A, E]]:
    if isinstance(self, Failure):
        found = self.cause.find_error()
        if isinstance(found, result.Success):
            return found
    return result.fail(self)


def find_defect[A = Never, E = Never](self: Exit[A, E]) -> result.Result[object, Exit[A, E]]:
    if isinstance(self, Failure):
        found = self.cause.find_defect()
        if isinstance(found, result.Success):
            return found
    return result.fail(self)


@overload
def match[B, C, A = Never, E = Never](
    *, on_failure: Callable[[Cause[E]], C], on_success: Callable[[A], B]
) -> Callable[[Exit[A, E]], B | C]: ...
@overload
def match[B, C, A = Never, E = Never](
    self: Exit[A, E], *, on_failure: Callable[[Cause[E]], C], on_success: Callable[[A], B]
) -> B | C: ...
def match[A, E, B, C](
    self: Exit[A, E] | None = None,
    *,
    on_failure: Callable[[Cause[E]], C],
    on_success: Callable[[A], B],
) -> B | C | Callable[[Exit[A, E]], B | C]:
    """Call one arm immediately with an Exit, or defer until an Exit is supplied."""
    if self is None:
        return lambda outcome: match(outcome, on_failure=on_failure, on_success=on_success)
    return on_success(self.value) if isinstance(self, Success) else on_failure(self.cause)


class _Map[A, B](Protocol):
    def __call__[E = Never](self, outcome: Exit[A, E], /) -> Exit[B, E]: ...


@overload
def map[A, B](f: Callable[[A], B], /) -> _Map[A, B]: ...
@overload
def map[B, A = Never, E = Never](self: Exit[A, E], f: Callable[[A], B]) -> Exit[B, E]: ...
def map[A, B, E](
    self: Exit[A, E] | Callable[[A], B], f: Callable[[A], B] | None = None
) -> Exit[B, E] | _Map[A, B]:
    if is_exit(self):
        if f is None:
            raise TypeError("map requires a callback")
        return Success(f(self.value)) if isinstance(self, Success) else self

    def apply[F = Never](outcome: Exit[A, F], /) -> Exit[B, F]:
        return map(outcome, self)

    return apply


class _MapError[E, F](Protocol):
    def __call__[A = Never](self, outcome: Exit[A, E], /) -> Exit[A, F]: ...


@overload
def map_error[E, F](f: Callable[[E], F], /) -> _MapError[E, F]: ...
@overload
def map_error[F, A = Never, E = Never](self: Exit[A, E], f: Callable[[E], F]) -> Exit[A, F]: ...
def map_error[A, E, F](
    self: Exit[A, E] | Callable[[E], F], f: Callable[[E], F] | None = None
) -> Exit[A, F] | _MapError[E, F]:
    if is_exit(self):
        if f is None:
            raise TypeError("map_error requires a callback")
        return Failure(self.cause.map(f)) if isinstance(self, Failure) else self

    def apply[B = Never](outcome: Exit[B, E], /) -> Exit[B, F]:
        return map_error(outcome, self)

    return apply


@overload
def map_both[B, F, A = Never, E = Never](
    *, on_failure: Callable[[E], F], on_success: Callable[[A], B]
) -> Callable[[Exit[A, E]], Exit[B, F]]: ...
@overload
def map_both[B, F, A = Never, E = Never](
    self: Exit[A, E], *, on_failure: Callable[[E], F], on_success: Callable[[A], B]
) -> Exit[B, F]: ...
def map_both[A, E, B, F](
    self: Exit[A, E] | None = None,
    *,
    on_failure: Callable[[E], F],
    on_success: Callable[[A], B],
) -> Exit[B, F] | Callable[[Exit[A, E]], Exit[B, F]]:
    if self is None:
        return lambda outcome: map_both(outcome, on_failure=on_failure, on_success=on_success)
    if isinstance(self, Success):
        return Success(on_success(self.value))
    return Failure(self.cause.map(on_failure))


def as_void[E = Never](self: Exit[object, E]) -> Exit[None, E]:
    return Success(None) if isinstance(self, Success) else self


def as_void_all[E = Never](exits: Iterable[Exit[object, E]]) -> Exit[None, E]:
    """Concatenate failure reasons in input order, retaining duplicates."""
    reasons = tuple(
        reason
        for outcome in exits
        if isinstance(outcome, Failure)
        for reason in outcome.cause.reasons
    )
    return Failure(Cause(reasons)) if reasons else void


def get_success[A = Never](self: Exit[A, object]) -> option.Option[A]:
    return option.Some(self.value) if isinstance(self, Success) else None


def get_cause[E = Never](self: Exit[object, E]) -> option.Option[Cause[E]]:
    return option.Some(self.cause) if isinstance(self, Failure) else None


def find_error_option[E = Never](self: Exit[object, E]) -> option.Option[E]:
    return self.cause.find_error_option() if isinstance(self, Failure) else None
