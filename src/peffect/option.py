"""Option: a value that may be absent, with presence carried by a wrapper, not by the value.

Pinned Effect v4 Option.ts:266-385 and internal/option.ts:28-100: `some(a)` is `Some(a)`,
`none()` is `None`. `Some(None)` is present, so a computation returning None stays
distinguishable from no result. Constructors, guards, eliminators and the core transformations
are ported as data-first module functions (S1), then the iteration, sequencing and lifting
families (S2a), and the Result-dependent rows (S2d); see docs/parity/ledger.toml for the remaining
rows. peffect.result imports this module and this module imports peffect.result; each binds the
other as a module object (`import peffect.result as _result`) and reads it only when a function
runs, so either can be imported first.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import suppress
from typing import Any, TypeIs, cast, final, overload

import peffect.result as _result


@final
class Some[A]:
    """A present value. Equality and hashing use Python payload semantics; unhashable payloads
    remain unhashable, unlike upstream. Covariant like
    upstream's `Some<out A>` (Option.ts:133): the value is a read-only property and the instance
    rejects every write, so a Some[int] is a Some[object]. A frozen dataclass would type `value`
    as a mutable field and make A invariant."""

    __slots__ = ("_value",)
    __match_args__ = ("value",)

    def __init__(self, value: A) -> None:
        object.__setattr__(self, "_value", value)

    @property
    def value(self) -> A:
        return self._value

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError(f"Some is immutable: cannot set {name!r}")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"Some is immutable: cannot delete {name!r}")

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Some) and bool(self.value == cast(Some[object], other).value)

    def __hash__(self) -> int:
        return hash((Some, self._value))

    def __repr__(self) -> str:
        return f"Some({self._value!r})"


type Option[A] = Some[A] | None


# == constructors and guards ====================================================================
# Option is `Some[A] | None` (coordinator decision). Every function below is data-first; reach
# them through the module (`from peffect import option` then `option.map(o, f)`). Data-last
# forms are open under decision D6. A bare Python None is both "absent" and the payload a JS
# null would be, so a type that unions a raw None with an inner Option (`Option[None | Option[X]]`)
# cannot tell `Some(None)` (present null) from `Some(none())` (present, inner absent); nesting
# whose static type names each layer stays distinct.


def none() -> None:
    """Option.ts:266 `none()`: the absent Option."""
    return None


def some[A](value: A) -> Some[A]:
    """Option.ts:297 `some(a)`: present, even when `a` is None."""
    return Some(value)


def is_option(input: object) -> TypeIs[Option[object]]:
    """Option.ts:329 `isOption`. Representation gap: every None is an Option here, so this is
    True for a raw None where upstream's `isOption(null)` is false."""
    return input is None or isinstance(input, Some)


def is_none[A](self: Option[A]) -> TypeIs[None]:
    """Option.ts:357 `isNone`."""
    return self is None


def is_some[A](self: Option[A]) -> TypeIs[Some[A]]:
    """Option.ts:385 `isSome`."""
    return self is not None


def from_nullish_or[A](a: A | None) -> Option[A]:
    """Option.ts:798 `fromNullishOr`: `a == null` (null or undefined) is absent. Python has one
    nullish value, None. The single-sided `fromNullOr` / `fromUndefinedOr` are not ported: JS
    keeps the other nullish value present, which None cannot express."""
    return None if a is None else Some(a)


# == eliminators ===============================================================================


def match[A, B, C](
    self: Option[A], *, on_none: Callable[[], B], on_some: Callable[[A], C]
) -> B | C:
    """Option.ts:418 `match(self, { onNone, onSome })`; exactly one callback runs."""
    return on_none() if self is None else on_some(self.value)


def get_or_else[A, B](self: Option[A], on_none: Callable[[], B]) -> A | B:
    """Option.ts:602 `getOrElse`; `on_none` runs only when absent."""
    return on_none() if self is None else self.value


def get_or_throw_with[A](self: Option[A], on_none: Callable[[], BaseException]) -> A:
    """Option.ts:1048 `getOrThrowWith`: raises what `on_none` returns. Upstream throws any value;
    Python raises only exceptions, so `on_none` returns one."""
    if self is None:
        raise on_none()
    return self.value


def get_or_throw[A](self: Option[A]) -> A:
    """Option.ts:1092 `getOrThrow`: upstream throws `new Error(...)`; this raises Exception with
    the same message."""
    return get_or_throw_with(self, lambda: Exception("getOrThrow called on a None"))


def to_array[A](self: Option[A]) -> list[A]:
    """Option.ts:1821 `toArray`."""
    return [] if self is None else [self.value]


def contains[A](self: Option[A], a: A) -> bool:
    """Option.ts:2179 `contains`: upstream compares with `Equal.equals`; peffect's Equal is `==`
    (so `True == 1` and NaN never equal itself, where upstream differs)."""
    return self is not None and bool(self.value == a)


def exists[A](self: Option[A], predicate: Callable[[A], bool]) -> bool:
    """Option.ts:2217 `exists`; the predicate runs only when present. Upstream's refinement
    overload narrows `self` to `Option<B>`; TypeIs cannot bind B to a subtype of A, so this
    returns a plain bool."""
    return self is not None and predicate(self.value)


# == transformations ===========================================================================


def map[A, B](self: Option[A], f: Callable[[A], B]) -> Option[B]:
    """Option.ts:1124 `map`: `f` returning None keeps the result present (`Some(None)`)."""
    return None if self is None else Some(f(self.value))


def flat_map[A, B](self: Option[A], f: Callable[[A], Option[B]]) -> Option[B]:
    """Option.ts:1256 `flatMap`."""
    return None if self is None else f(self.value)


def flatten[A](self: Option[Option[A]]) -> Option[A]:
    """Option.ts:1396 `flatten`: removes one layer."""
    return None if self is None else self.value


@overload
def filter[A, B](self: Option[A], predicate: Callable[[A], TypeIs[B]]) -> Option[B]: ...
@overload
def filter[A](self: Option[A], predicate: Callable[[A], bool]) -> Option[A]: ...
def filter(self: Option[Any], predicate: Callable[[Any], bool]) -> Option[Any]:
    """Option.ts:1949 `filter`."""
    return Some(self.value) if self is not None and predicate(self.value) else None


def or_else[A, B](self: Option[A], that: Callable[[], Option[B]]) -> Option[A | B]:
    """Option.ts:640 `orElse`: `that` runs only when absent; a present self is returned as is."""
    return that() if self is None else self


def or_else_some[A, B](self: Option[A], on_none: Callable[[], B]) -> Option[A | B]:
    """Option.ts:676 `orElseSome`."""
    return Some(on_none()) if self is None else self


def zip_right[B](self: Option[object], that: Option[B]) -> Option[B]:
    """Option.ts:1427 `zipRight`: `that` when self is present."""
    return None if self is None else that


def zip_left[A](self: Option[A], that: Option[object]) -> Option[A]:
    """Option.ts:1461 `zipLeft`: self's value when both are present."""
    return None if self is None or that is None else Some(self.value)


def zip_with[A, B, C](self: Option[A], that: Option[B], f: Callable[[A, B], C]) -> Option[C]:
    """Option.ts:1740 `zipWith`: `f` runs only when both are present."""
    return None if self is None or that is None else Some(f(self.value, that.value))


@overload
def lift_predicate[A, B](self: A, predicate: Callable[[A], TypeIs[B]]) -> Option[B]: ...
@overload
def lift_predicate[A](self: A, predicate: Callable[[A], bool]) -> Option[A]: ...
def lift_predicate(self: object, predicate: Callable[[Any], bool]) -> Option[Any]:
    """Option.ts:2095 `liftPredicate(self, predicate)`."""
    return Some(self) if predicate(self) else None


# == iteration =================================================================================
# A JS `for...of` that leaves early (return, or a throw from the loop body) calls the iterator's
# `return()`; one that runs out, or whose `next()` throws, does not. CPython only finalizes a
# generator when its last reference drops, so a caller holding it would see it left suspended.
# These functions close the iterator at exactly the exits where upstream calls `return()`,
# duck-typing `close` the way JS looks up `return`. On an early return a failing close
# propagates; after a body error the body's error wins, as in JS IteratorClose. Adaptation: only
# an `Exception` from that close is dropped; a BaseException (KeyboardInterrupt, cancellation)
# still propagates.


def _close(iterator: Iterator[object]) -> None:
    close = getattr(iterator, "close", None)
    if callable(close):
        close()


def _close_after_error(iterator: Iterator[object]) -> None:
    with suppress(Exception):
        _close(iterator)


def from_iterable[A](collection: Iterable[A]) -> Option[A]:
    """Option.ts:504 `fromIterable`: the first element, pulling only that one."""
    iterator = iter(collection)
    for a in iterator:
        _close(iterator)
        return Some(a)
    return None


def first_some_of[A](collection: Iterable[Option[A]]) -> Option[A]:
    """Option.ts:755 `firstSomeOf`: the first present element itself (not a copy); stops there."""
    iterator = iter(collection)
    out: Option[A] = None
    for out in iterator:
        if out is not None:
            _close(iterator)
            return out
    return out


def _present_values[A](collection: Iterable[Option[A]]) -> list[A] | None:
    """Every value in order, or None at the first absent element, closing the iterator there."""
    iterator = iter(collection)
    out: list[A] = []
    for o in iterator:
        if o is None:
            _close(iterator)
            return None
        out.append(o.value)
    return out


def product_many[A](
    self: Option[A], collection: Iterable[Option[A]]
) -> Option[tuple[A, *tuple[A, ...]]]:
    """Option.ts:1619 `productMany`: an absent self returns before the collection is iterated
    (a generator stays unstarted); the first absent element stops the pull."""
    if self is None:
        return None
    rest = _present_values(collection)
    return None if rest is None else Some((self.value, *rest))


def _all_record[K, A](record: Mapping[K, Option[A]]) -> Option[dict[K, A]]:
    values: dict[K, A] = {}
    for key in record:
        o = record[key]
        if o is None:
            return None
        values[key] = o.value
    return Some(values)


@overload
def all[K, A](input: Mapping[K, Option[A]]) -> Option[dict[K, A]]: ...
@overload
def all[A](input: Iterable[Option[A]]) -> Option[list[A]]: ...
def all(input: Mapping[Any, Option[Any]] | Iterable[Option[Any]]) -> Option[Any]:
    """Option.ts:1677 `all`: every value when all are present, keyed like the input. Adaptation:
    a Mapping is upstream's record (dict out, in key order); any other iterable, a tuple
    included, gives a list, where upstream types an array input as a tuple."""
    if isinstance(input, Mapping):
        return _all_record(cast(Mapping[Any, Option[Any]], input))
    values = _present_values(input)
    return None if values is None else Some(values)


def _fold_step[A, B](iterator: Iterator[object], f: Callable[[B, A], B], out: B, a: A) -> B:
    try:
        return f(out, a)
    except BaseException:
        _close_after_error(iterator)
        raise


def reduce_compact[A, B](self: Iterable[Option[A]], b: B, f: Callable[[B, A], B]) -> B:
    """Option.ts:1777 `reduceCompact`: folds the present values, skipping absent ones; drains
    the iterable unless `f` raises, which closes it."""
    out = b
    iterator = iter(self)
    for oa in iterator:
        if oa is not None:
            out = _fold_step(iterator, f, out, oa.value)
    return out


# == pairing and sequencing ====================================================================


def product[A, B](self: Option[A], that: Option[B]) -> Option[tuple[A, B]]:
    """Option.ts:1577 `product`."""
    return None if self is None or that is None else Some((self.value, that.value))


def tap[A](self: Option[A], f: Callable[[A], Option[object]]) -> Option[A]:
    """Option.ts:1542 `tap`: runs `f` for its presence; keeps self's value in a fresh Some."""
    if self is None:
        return None
    value = self.value
    return None if f(value) is None else Some(value)


def as_[B](self: Option[object], b: B) -> Option[B]:
    """Option.ts:1156 `as` (a Python keyword): replaces a present value with `b`."""
    return None if self is None else Some(b)


def as_void(self: Option[object]) -> Option[None]:
    """Option.ts:1185 `asVoid`: upstream's `undefined` is None here."""
    return as_(self, None)


void_: Option[None] = Some(None)
"""Option.ts:1187 `void` (a Python keyword): a present None."""


@overload
def and_then[A, B](self: Option[A], f: Callable[[A], Option[B]]) -> Option[B]: ...
@overload
def and_then[A, B](self: Option[A], f: Callable[[A], B]) -> Option[B]: ...
@overload
def and_then[B](self: Option[object], f: Option[B]) -> Option[B]: ...
@overload
def and_then[B](self: Option[object], f: B) -> Option[B]: ...
def and_then(self: Option[Any], f: Any) -> Option[Any]:
    """Option.ts:1302 `andThen`: `f` is a function of the value or a value; an Option result is
    returned as is and any other result is wrapped. Gap: a None result is an Option here, so it
    gives absent where upstream's null gives `some(null)`."""
    if self is None:
        return None
    return _as_option(f(self.value) if callable(f) else f)


def _as_option(b: object) -> Option[object]:
    return b if is_option(b) else Some(b)


def compose_k[A, B, C](
    afb: Callable[[A], Option[B]], bfc: Callable[[B], Option[C]]
) -> Callable[[A], Option[C]]:
    """Option.ts:1503 `composeK`: Kleisli composition; `bfc` runs only when `afb` is present."""
    return lambda a: flat_map(afb(a), bfc)


def lift2[A, B, C](f: Callable[[A, B], C]) -> Callable[[Option[A], Option[B]], Option[C]]:
    """Option.ts:2057 `lift2`, data-first form `lift2(f)(self, that)`; data-last is D6."""
    return lambda self, that: zip_with(self, that, f)


# == lifting ===================================================================================


def lift_nullish_or[**P, B](f: Callable[P, B | None]) -> Callable[P, Option[B]]:
    """Option.ts:908 `liftNullishOr`: a None result is absent."""
    return lambda *args, **kwargs: from_nullish_or(f(*args, **kwargs))


def lift_throwable[**P, B](f: Callable[P, B]) -> Callable[P, Option[B]]:
    """Option.ts:1003 `liftThrowable`: a raised Exception is absent; a None result is present.
    Adaptation: upstream catches every throw; a BaseException (KeyboardInterrupt, SystemExit,
    asyncio.CancelledError) propagates so cancellation and shutdown are never swallowed."""

    def lifted(*args: P.args, **kwargs: P.kwargs) -> Option[B]:
        try:
            return Some(f(*args, **kwargs))
        except Exception:
            return None

    return lifted


def flat_map_nullish_or[A, B](self: Option[A], f: Callable[[A], B | None]) -> Option[B]:
    """Option.ts:1359 `flatMapNullishOr`: `f` runs only when present; a None result is absent."""
    return None if self is None else from_nullish_or(f(self.value))


def to_refinement[A](f: Callable[[A], Option[object]]) -> Callable[[A], bool]:
    """Option.ts:473 `toRefinement`: true when `f` gives a present value.

    Returns bool: Python cannot express upstream's B-subtype-of-A constraint here, so
    claiming TypeIs[B] would let a transforming callback narrow an unrelated input.
    """

    def guard(a: A) -> bool:
        return f(a) is not None

    return guard


def contains_with[A](is_equivalent: Callable[[A, A], bool]) -> Callable[[Option[A], A], bool]:
    """Option.ts:2143 `containsWith`, data-first form `contains_with(eq)(self, a)`."""
    return lambda self, a: self is not None and is_equivalent(self.value, a)


# == P02 S2d: Result-dependent operations ======================================================


def get_success[A](self: _result.Result[A, object]) -> Option[A]:
    """Option.ts:539 `getSuccess`, the same function as Result's."""
    return _result.get_success(self)


def get_failure[E](self: _result.Result[object, E]) -> Option[E]:
    """Option.ts:569 `getFailure`, the same function as Result's."""
    return _result.get_failure(self)


def or_else_result[A, B](
    self: Option[A], that: Callable[[], Option[B]]
) -> Option[_result.Result[B, A]]:
    """Option.ts:715 `orElseResult`. The channels are reversed: a present `self` becomes a
    Failure carrying its value, and only an absent one runs `that`, whose value becomes a
    Success."""
    if self is None:
        return map(that(), _result.succeed)
    return Some(_result.fail(self.value))


def partition_map[A, B, C](
    self: Option[A], f: Callable[[A], _result.Result[C, B]]
) -> tuple[Option[C], Option[B]]:
    """Option.ts:1858 `partitionMap`: `(passes, fails)`; `f` runs only when present."""
    if self is None:
        return (None, None)
    e = f(self.value)
    return (None, Some(e.failure)) if _result.is_failure(e) else (Some(e.success), None)


def filter_map[A, B](self: Option[A], f: Callable[[A], _result.Result[B, object]]) -> Option[B]:
    """Option.ts:1902 `filterMap` with a `Filter` (Filter.ts:46: `(input) => Result<Pass, Fail>`);
    a success keeps its value, a failure is absent. `f` runs only when present."""
    if self is None:
        return None
    passed = f(self.value)
    return Some(passed.success) if _result.is_success(passed) else None
