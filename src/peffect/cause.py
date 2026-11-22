"""Cause: everything that went wrong, as data.

A failed effect doesn't carry one exception; it carries a Cause: an ordered tuple of reasons.

    Fail(error)        an expected, typed failure. Its type is the E in Effect[A, E, R].
    Die(defect)        an unexpected problem. Its payload is not in E.
    Interrupt(by)      the fiber was asked to stop (by fiber id `by`).

One Cause can hold several: a request failed AND its cleanup crashed AND a sibling was interrupted.
Flat like Effect v4 (src/Cause.ts:79-82); `+` keeps order and drops exact duplicates
(src/internal/core.ts:283-323).

A Die's defect can be any value, as in v4 (`Die.defect: unknown`). When a defect is present,
a finalizer's combine elects non-completion Fails to Dies (`elect_defects`), preserving
their payloads.
"""

from __future__ import annotations as _future_annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, fields, replace
from inspect import getattr_static
from typing import (
    TYPE_CHECKING,
    ClassVar,
    Final,
    Generic,
    Never,
    Protocol,
    Self,
    TypeIs,
    TypeVar,
    cast,
    final,
    overload,
)

from . import option, result

if TYPE_CHECKING:
    from .context import Context

E_co = TypeVar("E_co", covariant=True)

CAUSE_TYPE_ID: Final = "~effect/Cause"
REASON_TYPE_ID: Final = "~effect/Cause/Reason"
_ABSENT_MARKER = object()


@final
class Done[A = None]:
    """Normal input completion, carried as Fail(Done(value)), not as a new Reason.

    Effect v4 internal/core.ts:739-767. Python None represents the void leftover.
    The read-only payload follows Some's immutable, covariant representation.
    """

    __slots__ = ("_value",)
    __match_args__ = ("value",)
    _value: A
    _void: ClassVar[Self | None] = None

    def __new__(cls, value: A | None = None) -> Self:
        if value is None:
            if cls._void is None:
                cls._void = super().__new__(cls)
            return cls._void
        return super().__new__(cls)

    @overload
    def __init__(self: Done[None]) -> None: ...
    @overload
    def __init__(self, value: A) -> None: ...
    def __init__(self, value: object = None) -> None:
        object.__setattr__(self, "_value", value)

    @property
    def value(self) -> A:
        return self._value

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError(f"Done is immutable: cannot set {name!r}")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"Done is immutable: cannot delete {name!r}")

    def __repr__(self) -> str:
        return f"Done({self._value!r})"

    def __reduce__(self) -> tuple[type[Done[A]], tuple[A]]:
        return type(self), (self._value,)


def is_done(value: object) -> TypeIs[Done[object]]:
    """Recognize the nominal Python completion value (Cause.ts:1286)."""
    return isinstance(value, Done)


@dataclass(frozen=True, slots=True, kw_only=True)
class _AnnotatedReason:
    # The default must be constructible while core and fiber are importing.
    annotation_snapshot: Context[Never] | None = field(default=None, repr=False)

    def __setstate__(self, state: list[object]) -> None:
        # Older frozen slot dataclasses serialized only the reason payload.
        if len(state) == 1:
            state = [None, *state]
        for slot, value in zip(fields(self), state, strict=True):
            object.__setattr__(self, slot.name, value)

    @property
    def annotations(self) -> Mapping[str, object]:
        return _annotation_context(self.annotation_snapshot).services

    def annotate(self, annotations: Context[Never], *, overwrite: bool = False) -> Self:
        if not annotations.services:
            return self
        current = self.annotation_snapshot
        if current is None:
            # An annotation operation owns a fresh snapshot, even when two reasons
            # receive the same input. Interrupt equality observes that distinction.
            merged = annotations | annotations
        else:
            if not overwrite and annotations.services.keys() <= current.services.keys():
                return self
            merged = current | annotations
            if not overwrite:
                # Restoring old values keeps the existing keys in their original positions.
                merged = merged | current
        return replace(self, annotation_snapshot=merged)


setattr(_AnnotatedReason, REASON_TYPE_ID, REASON_TYPE_ID)


@final
@dataclass(frozen=True, slots=True, eq=False)
class Fail(_AnnotatedReason, Generic[E_co]):
    error: E_co
    __setstate__ = _AnnotatedReason.__setstate__

    def __eq__(self, other: object) -> bool:
        return (
            type(other) is Fail
            and self.error == cast(Fail[object], other).error
            and _annotation_context(self.annotation_snapshot)
            == _annotation_context(other.annotation_snapshot)
        )

    def __hash__(self) -> int:
        return hash((self.error, _annotation_context(self.annotation_snapshot)))


@final
@dataclass(frozen=True, slots=True, eq=False)
class Die(_AnnotatedReason):
    defect: object
    __setstate__ = _AnnotatedReason.__setstate__

    def __eq__(self, other: object) -> bool:
        return (
            type(other) is Die
            and self.defect == other.defect
            and _annotation_context(self.annotation_snapshot)
            == _annotation_context(other.annotation_snapshot)
        )

    def __hash__(self) -> int:
        return hash((self.defect, _annotation_context(self.annotation_snapshot)))


@final
@dataclass(frozen=True, slots=True, eq=False)
class Interrupt(_AnnotatedReason):
    by: int | None = None
    __setstate__ = _AnnotatedReason.__setstate__

    def __eq__(self, other: object) -> bool:
        return (
            type(other) is Interrupt
            and self.by == other.by
            and self.annotations is other.annotations
        )

    def __hash__(self) -> int:
        return hash((self.by,))


type Reason[E] = Fail[E] | Die | Interrupt


def _annotation_context(snapshot: Context[Never] | None) -> Context[Never]:
    if snapshot is not None:
        return snapshot
    from .context import Context

    return Context.empty()


def reason_annotations(reason: Reason[object]) -> Context[Never]:
    return _annotation_context(reason.annotation_snapshot).copy()


def has_reason_brand(value: object) -> bool:
    """Check marker presence without promising a native Reason."""
    return getattr_static(value, REASON_TYPE_ID, _ABSENT_MARKER) is not _ABSENT_MARKER


def is_reason(value: object) -> TypeIs[Reason[object]]:
    return issubclass(type(value), (Fail, Die, Interrupt))


def is_fail_reason[E](reason: Reason[E]) -> TypeIs[Fail[E]]:
    return issubclass(type(reason), Fail)


def is_die_reason(reason: Reason[object]) -> TypeIs[Die]:
    return issubclass(type(reason), Die)


def is_interrupt_reason(reason: Reason[object]) -> TypeIs[Interrupt]:
    return issubclass(type(reason), Interrupt)


@final
@dataclass(frozen=True, slots=True)
class Cause(Generic[E_co]):
    reasons: tuple[Fail[E_co] | Die | Interrupt, ...] = ()

    # -- constructors -----------------------------------------------------------------------------
    @staticmethod
    def fail[E](error: E) -> Cause[E]:
        return Cause((Fail(error),))

    @staticmethod
    def die(defect: object) -> Cause[Never]:
        return Cause((Die(defect),))

    @staticmethod
    def interrupt(by: int | None = None) -> Cause[Never]:
        return Cause((Interrupt(by),))

    # -- combine ----------------------------------------------------------------------------------
    def __add__[E2](self, other: Cause[E2]) -> Cause[E_co | E2]:
        if not self.reasons:
            return other
        if not other.reasons:
            return self
        out: list[Fail[E_co | E2] | Die | Interrupt] = []
        for reason in (*self.reasons, *other.reasons):
            if reason not in out:
                out.append(reason)
        combined = Cause(tuple(out))
        return self if combined == self else combined

    def elect_defects(self) -> Cause[E_co]:
        """If a Die is present, each non-Done Fail becomes a Die holding its error, in place.
        Effect v4: causeElectDefects, internal/effect.ts:184-191."""
        if not (self.defects and self.failures):
            return self
        return Cause(
            tuple(
                Die(r.error, annotation_snapshot=r.annotation_snapshot)
                if isinstance(r, Fail) and not is_done(r.error)
                else r
                for r in self.reasons
            )
        )

    def without_fails(self) -> Cause[Never]:
        return Cause(tuple(r for r in self.reasons if not isinstance(r, Fail)))

    def map[E2](self, f: Callable[[E_co], E2]) -> Cause[E2]:
        """Map each typed failure in order, retaining all other reasons and duplicates."""
        reasons: list[Reason[E2]] = []
        changed = False
        for reason in self.reasons:
            if isinstance(reason, Fail):
                reason = Fail(f(reason.error), annotation_snapshot=reason.annotation_snapshot)
                changed = True
            reasons.append(reason)
        # Without a Fail the original cause carries no value of type E_co.
        return Cause(tuple(reasons)) if changed else cast("Cause[Never]", self)

    def annotate(self, annotations: Context[Never], *, overwrite: bool = False) -> Cause[E_co]:
        if not annotations.services:
            return self
        return Cause(
            tuple(reason.annotate(annotations, overwrite=overwrite) for reason in self.reasons)
        )

    # -- queries ----------------------------------------------------------------------------------
    @property
    def failures(self) -> list[E_co]:
        return [r.error for r in self.reasons if isinstance(r, Fail)]

    @property
    def defects(self) -> list[object]:
        return [r.defect for r in self.reasons if isinstance(r, Die)]

    def has_fails(self) -> bool:
        return any(isinstance(reason, Fail) for reason in self.reasons)

    def has_dies(self) -> bool:
        return any(isinstance(reason, Die) for reason in self.reasons)

    def find_fail(self) -> result.Result[Fail[E_co], Cause[Never]]:
        for reason in self.reasons:
            if isinstance(reason, Fail):
                return result.succeed(reason)
        # The search established that the original cause carries no typed errors.
        return result.fail(cast("Cause[Never]", self))

    def find_error(self) -> result.Result[E_co, Cause[Never]]:
        found = self.find_fail()
        if isinstance(found, result.Success):
            return result.succeed(found.success.error)
        return found

    def find_error_option(self) -> option.Option[E_co]:
        return result.get_success(self.find_error())

    def find_die(self) -> result.Result[Die, Cause[E_co]]:
        for reason in self.reasons:
            if isinstance(reason, Die):
                return result.succeed(reason)
        return result.fail(self)

    def find_defect(self) -> result.Result[object, Cause[E_co]]:
        found = self.find_die()
        if isinstance(found, result.Success):
            return result.succeed(found.success.defect)
        return found

    def find_interrupt(self) -> result.Result[Interrupt, Cause[E_co]]:
        for reason in self.reasons:
            if isinstance(reason, Interrupt):
                return result.succeed(reason)
        return result.fail(self)

    def interruptors(self) -> frozenset[int]:
        return frozenset(
            r.by for r in self.reasons if isinstance(r, Interrupt) and r.by is not None
        )

    def filter_interruptors(self) -> result.Result[set[int], Cause[E_co]]:
        """An anonymous interruption counts as a match with no fiber ID."""
        if self.is_interrupted:
            return result.succeed(set(self.interruptors()))
        return result.fail(self)

    @property
    def is_interrupted(self) -> bool:
        return any(isinstance(r, Interrupt) for r in self.reasons)

    @property
    def is_interrupted_only(self) -> bool:
        return bool(self.reasons) and all(isinstance(r, Interrupt) for r in self.reasons)

    def squash(self) -> BaseException:
        """One exception for a Python boundary. Lossy, like v4's squash
        (internal/effect.ts:289-299): first typed failure, else first defect, else interruption."""
        for r in self.reasons:
            if isinstance(r, Fail):
                err = r.error
                return err if isinstance(err, BaseException) else FailureError(err)
        for r in self.reasons:
            if isinstance(r, Die):
                d = r.defect
                return d if isinstance(d, BaseException) else DefectError(d)
        return Interrupted(self)


setattr(Cause, CAUSE_TYPE_ID, CAUSE_TYPE_ID)


@overload
def map[E, F](f: Callable[[E], F], /) -> Callable[[Cause[E]], Cause[F]]: ...
@overload
def map[E, F](self: Cause[E], f: Callable[[E], F]) -> Cause[F]: ...
def map[E, F](
    self: Cause[E] | Callable[[E], F], f: Callable[[E], F] | None = None
) -> Cause[F] | Callable[[Cause[E]], Cause[F]]:
    if is_cause(self):
        if f is None:
            raise TypeError("map requires a callback")
        return self.map(f)
    return lambda cause: cause.map(self)


class _Combine[F](Protocol):
    def __call__[E = Never](self, cause: Cause[E], /) -> Cause[E | F]: ...


@overload
def combine[E](other: Cause[E], /) -> _Combine[E]: ...
@overload
def combine[E, F](self: Cause[E], other: Cause[F]) -> Cause[E | F]: ...
def combine[E, F](self: Cause[E], other: Cause[F] | None = None) -> Cause[E | F] | _Combine[E]:
    if other is not None:
        return self + other

    def apply[Left = Never](left: Cause[Left], /) -> Cause[Left | E]:
        return left + self

    return apply


class _Annotate(Protocol):
    def __call__[E = Never](self, cause: Cause[E], /) -> Cause[E]: ...


@overload
def annotate(annotations: Context[Never], /, *, overwrite: bool = False) -> _Annotate: ...
@overload
def annotate[E](
    self: Cause[E], annotations: Context[Never], *, overwrite: bool = False
) -> Cause[E]: ...
def annotate[E](
    self: Cause[E] | Context[Never],
    annotations: Context[Never] | None = None,
    *,
    overwrite: bool = False,
) -> Cause[E] | _Annotate:
    if is_cause(self):
        if annotations is None:
            raise TypeError("annotate requires a Context")
        return self.annotate(annotations, overwrite=overwrite)

    def apply[F = Never](cause: Cause[F], /) -> Cause[F]:
        return cause.annotate(self, overwrite=overwrite)

    return apply


def annotations(cause: Cause[object]) -> Context[Never]:
    from .context import Context

    merged = Context.empty()
    for reason in cause.reasons:
        merged = merged | reason_annotations(reason)
    return merged.copy(copy_services=True)


def has_cause_brand(value: object) -> bool:
    """Check marker presence without promising a native Cause."""
    return getattr_static(value, CAUSE_TYPE_ID, _ABSENT_MARKER) is not _ABSENT_MARKER


def is_cause(value: object) -> TypeIs[Cause[object]]:
    return issubclass(type(value), Cause)


class FailureError(Exception):
    """A typed failure that isn't an exception, raised at the run() boundary."""

    def __init__(self, error: object) -> None:
        super().__init__(error)
        self.error = error


class DefectError(Exception):
    """The exception raised at the run() boundary for a non-exception defect."""

    def __init__(self, defect: object) -> None:
        super().__init__(defect)
        self.defect = defect


class Interrupted(Exception):
    def __init__(self, cause: Cause[object]) -> None:
        super().__init__("fiber interrupted")
        self.cause = cause
