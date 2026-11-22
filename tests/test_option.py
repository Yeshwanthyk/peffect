"""Option at Effect v4 pin 289a53f7: only the constructor and value behaviour peffect uses.

Upstream: test/Option.test.ts; implementation src/Option.ts and internal/option.ts. Option is
`Some[A] | None` (coordinator decision): `Option.some(a)` is `Some(a)`, `Option.none()` is
`None`, `Option.isSome(o)` is `isinstance(o, Some)` and `Option.isNone(o)` is `o is None`.
`Equal.equals` is `==` and `Hash.hash` is `hash`. The data-first functions in peffect.option
(PARITY_PLAN P02 slices S1, S2a and S2d) are compared below against
examples/parity/option_reference.ts.
"""

import asyncio
import json
import math
import shutil
import subprocess
from collections.abc import Callable, Generator, Iterator
from pathlib import Path
from typing import Any, Never, assert_type, cast

import pytest

from peffect import Effect, gen, option, result, run, succeed
from peffect.cache import Cache
from peffect.option import Option, Some
from peffect.result import Failure, Result, Success

# == upstream: Option.test.ts ==================================================================


def test_verify_structural_equality():
    """Option.test.ts:107."""
    assert Some(1) == Some(1)
    assert Some(1) != Some(2)


def test_verify_hash_equality():
    """Option.test.ts:113."""
    assert hash(Some(1)) == hash(Some(1))


# == source-derived ============================================================================


def test_some_of_none_is_present():
    """internal/option.ts:88, :94-100: `some(undefined)` is a Some; presence is the tag, not the
    value. This is why Option is not `A | None`: `Some(None)` must differ from absent."""
    nested: Option[None] = Some(None)
    assert isinstance(nested, Some)
    assert nested.value is None


def test_some_equality_compares_the_value_and_the_tag():
    """internal/option.ts:32-36: equal iff the other is also a Some with an equal value."""

    class EqualToOne:
        def __eq__(self, other: object) -> bool:
            return other == 1

    assert Some((1, "a")) == Some((1, "a"))
    assert Some(1) == Some(1.0)
    assert Some(EqualToOne()) == Some(1)
    assert Some(1) != 1
    assert Some(Some(1)) != Some(1)


def test_some_value_is_matchable_and_immutable():
    """Some carries one `value` (Option.ts Some interface); peffect values are immutable."""
    match Some(3):
        case Some(value):
            assert value == 3
        case _:
            pytest.fail("Some pattern did not match")
    some = Some(3)
    for name in ("value", "_value", "other"):
        with pytest.raises(AttributeError):
            setattr(some, name, 4)
        with pytest.raises(AttributeError):
            delattr(some, name)
    assert some == Some(3)
    assert repr(some) == "Some(3)"


def test_some_and_option_widen_covariantly():
    """Option.ts:133 `Some<out A>`: a present int is a present object, with no copy. Checked by
    pyright (this file is type-checked); the narrowing direction is a should_fail block."""

    def widen_some(value: Some[int]) -> Some[object]:
        return value

    def widen_option(value: Option[int]) -> Option[object]:
        return value

    def widen_effect(
        eff: Effect[Option[int], ValueError, Never],
    ) -> Effect[Option[object], Exception, object]:
        return eff

    some = Some(1)
    assert widen_some(some) is some
    assert widen_option(None) is None
    built = succeed(Some(1))
    assert widen_effect(built) is built


# == P02 S1: data-first functions against the pinned vendor ====================================
# option_reference.ts prints, per scenario, the rendered result (or thrown message) and the
# callbacks called in order. Python None carries no layer tag, so `show` takes the number of
# Option layers the scenario's static type names; a depth-0 None renders like JS null.

PARITY = Path(__file__).resolve().parents[1] / "examples/parity"


def show(v: Any, depth: int = 1) -> object:
    if depth > 0:
        return "none" if v is None else {"some": show(v.value, depth - 1)}
    if isinstance(v, Success):
        return {"success": show(cast(Success[object], v).success, 0)}
    if isinstance(v, Failure):
        return {"failure": show(cast(Failure[object], v).failure, 0)}
    if v is None:
        return "null"
    if isinstance(v, float) and math.isnan(v):
        return "NaN"
    if isinstance(v, list | tuple):
        return show_items(list(cast(list[Any] | tuple[Any, ...], v)))
    if isinstance(v, dict):
        return {"record": [[k, show(x, 0)] for k, x in cast(dict[Any, Any], v).items()]}
    return v


def show_items(items: list[Any]) -> list[object]:
    return [show(x, 0) for x in items]


def counted[**P, B](calls: list[str], label: str, f: Callable[P, B]) -> Callable[P, B]:
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> B:
        calls.append(label)
        return f(*args, **kwargs)

    return wrapped


def boom(*_: object) -> Never:
    raise Exception("boom")


def is_zero(n: int) -> bool:
    return n == 0


def add(a: int, b: int) -> int:
    return a + b


def nested() -> list[Option[Option[Option[int]]]]:
    return [None, Some(None), Some(Some(None))]


def tracked[T](calls: list[str], items: list[T]) -> Generator[T]:
    try:
        for i, x in enumerate(items):
            calls.append(f"pull:{i}")
            yield x
    finally:
        calls.append("finally")


def close_boom[T](calls: list[str], items: list[T]) -> Generator[T]:
    try:
        for x in items:
            calls.append("pull")
            yield x
    finally:
        calls.append("finally")
        raise Exception("close boom")


DONE = object()


def after(g: Generator[Any], depth: int = 1) -> object:
    """Pull once more, then close: "done" when the function finished the generator."""
    x = next(g, DONE)
    g.close()
    return "done" if x is DONE else show(x, depth)


class Manual[T]:
    """A non-generator iterator logging __next__ and close, as the vendor logs next and return."""

    def __init__(self, calls: list[str], items: list[T], throw_at: int = -1) -> None:
        self.calls, self.items, self.throw_at, self.i = calls, items, throw_at, 0

    def __iter__(self) -> Iterator[T]:
        return self

    def __next__(self) -> T:
        self.calls.append("next")
        if self.i == self.throw_at:
            raise Exception("next boom")
        if self.i >= len(self.items):
            raise StopIteration
        self.i += 1
        return self.items[self.i - 1]

    def close(self) -> None:
        self.calls.append("return")


def attempt(run: Callable[[], object]) -> object:
    try:
        return {"value": run()}
    except Exception as e:
        return {"threw": str(e)}


def half(n: int) -> Option[int]:
    return Some(n // 2) if n % 2 == 0 else None


def parse(s: str) -> Option[int]:
    return Some(len(s)) if s else None


def positive(n: int) -> Option[int]:
    return Some(n) if n > 0 else None


def inc(n: int) -> int:
    return n + 1


def double(n: int) -> int:
    return n * 2


def same_parity(a: int, b: int) -> bool:
    return a % 2 == b % 2


def ok(n: int) -> Result[int, Never]:
    return result.succeed(n)


def ok_double(n: int) -> Result[int, Never]:
    return result.succeed(n * 2)


def ok_even(n: int) -> Result[str, Never]:
    return result.succeed(f"Even: {n}")


def ok_null(_: int) -> Result[None, Never]:
    return result.succeed(None)


def fail_e(n: int) -> Result[Never, str]:
    return result.fail(f"e{n}")


def fail_null(_: int) -> Result[Never, None]:
    return result.fail(None)


def fail_n(n: int) -> Result[Never, int]:
    return result.fail(n)


def pair(p: tuple[Option[Any], Option[Any]]) -> list[object]:
    return [show(p[0]), show(p[1])]


def two() -> Option[int]:
    return TWO


def null_some() -> Option[None]:
    return Some(None)


def absent() -> Option[int]:
    return ABSENT


def scenario_with_gen[T](
    items: list[T],
    run: Callable[[Generator[T]], object],
    probe: Callable[..., Generator[T]] = tracked,
) -> Callable[[list[str]], object]:
    def scenario(c: list[str]) -> object:
        g = probe(c, items)
        return [run(g), after(g)]

    return scenario


none, some = option.none, option.some
NAN = float("nan")
ABSENT: Option[int] = None  # upstream's none<number>(): an absent value with a known A
ONE, TWO = Some(1), Some(2)
type Scenario = Callable[[list[str]], object]

SCENARIOS: dict[str, Scenario] = {
    "is_some_none": lambda c: option.is_some(ABSENT),
    "is_some_null": lambda c: option.is_some(some(None)),
    "is_none_none": lambda c: option.is_none(none()),
    "is_none_false": lambda c: option.is_none(some(False)),
    "is_option_some": lambda c: option.is_option(some(0)),
    "from_nullish_null": lambda c: show(option.from_nullish_or(None)),
    "from_nullish_zero": lambda c: show(option.from_nullish_or(0)),
    "from_nullish_empty": lambda c: show(option.from_nullish_or("")),
    "from_nullish_false": lambda c: show(option.from_nullish_or(False)),
    "from_nullish_nan": lambda c: show(option.from_nullish_or(NAN)),
    "nested_shapes": lambda c: [show(x, 3) for x in [*nested(), Some(Some(Some(1)))]],
    "nested_pairwise_equal": lambda c: [[x == y for y in nested()] for x in nested()],
    "match_none": lambda c: option.match(
        ABSENT, on_none=counted(c, "onNone", lambda: "n"), on_some=counted(c, "onSome", str)
    ),
    "match_some_null": lambda c: show(
        option.match(
            some(None),
            on_none=counted(c, "onNone", lambda: "n"),
            on_some=counted(c, "onSome", lambda a: a),
        ),
        0,
    ),
    "match_throws": lambda c: option.match(
        some(1), on_none=counted(c, "onNone", lambda: 0), on_some=counted(c, "onSome", boom)
    ),
    "get_or_else_none": lambda c: option.get_or_else(ABSENT, counted(c, "onNone", lambda: 7)),
    "get_or_else_zero": lambda c: option.get_or_else(some(0), counted(c, "onNone", lambda: 7)),
    "get_or_else_null": lambda c: show(
        option.get_or_else(some(None), counted(c, "onNone", lambda: 7)), 0
    ),
    "get_or_else_throws": lambda c: option.get_or_else(ABSENT, counted(c, "onNone", boom)),
    "get_or_throw_none": lambda c: option.get_or_throw(ABSENT),
    "get_or_throw_false": lambda c: option.get_or_throw(some(False)),
    "get_or_throw_with_none": lambda c: option.get_or_throw_with(
        ABSENT, counted(c, "onNone", lambda: Exception("custom"))
    ),
    "get_or_throw_with_zero": lambda c: option.get_or_throw_with(
        some(0), counted(c, "onNone", lambda: Exception("custom"))
    ),
    "to_array_none": lambda c: show(option.to_array(ABSENT), 0),
    "to_array_null": lambda c: show(option.to_array(some(None)), 0),
    "contains_equal": lambda c: option.contains(some(1), 1),
    "contains_other": lambda c: option.contains(some(1), 2),
    "contains_none": lambda c: option.contains(ABSENT, 1),
    "contains_array": lambda c: option.contains(some([1, 2]), [1, 2]),
    "exists_none": lambda c: option.exists(ABSENT, counted(c, "p", is_zero)),
    "exists_zero": lambda c: option.exists(some(0), counted(c, "p", is_zero)),
    "exists_one": lambda c: option.exists(some(1), counted(c, "p", is_zero)),
    "map_none": lambda c: show(option.map(ABSENT, counted(c, "f", inc))),
    "map_some": lambda c: show(option.map(some(1), counted(c, "f", inc))),
    "map_to_null": lambda c: show(option.map(some(1), counted(c, "f", lambda _: None))),
    "map_throws": lambda c: show(option.map(some(1), counted(c, "f", boom))),
    "flat_map_none": lambda c: show(option.flat_map(ABSENT, counted(c, "f", some))),
    "flat_map_to_none": lambda c: show(option.flat_map(some(1), counted(c, "f", lambda _: None))),
    "flat_map_to_null": lambda c: show(
        option.flat_map(some(1), counted(c, "f", lambda _: some(None)))
    ),
    "flatten_none": lambda c: show(option.flatten(none())),
    "flatten_some_none": lambda c: show(option.flatten(some(none()))),
    "flatten_some_some_null": lambda c: show(option.flatten(some(some(None)))),
    "flatten_three_layers": lambda c: show(option.flatten(some(some(none()))), 2),
    "filter_keep_zero": lambda c: show(option.filter(some(0), counted(c, "p", is_zero))),
    "filter_drop": lambda c: show(option.filter(some(1), counted(c, "p", is_zero))),
    "filter_none": lambda c: show(option.filter(ABSENT, counted(c, "p", is_zero))),
    "filter_keep_null": lambda c: show(option.filter(some(None), counted(c, "p", lambda _: True))),
    "or_else_none": lambda c: show(option.or_else(ABSENT, counted(c, "that", lambda: some(2)))),
    "or_else_none_to_none": lambda c: show(option.or_else(none(), counted(c, "that", none))),
    "or_else_some": lambda c: show(option.or_else(some(0), counted(c, "that", lambda: some(2)))),
    "or_else_some_none": lambda c: show(
        option.or_else_some(ABSENT, counted(c, "onNone", lambda: None))
    ),
    "or_else_some_some": lambda c: show(
        option.or_else_some(some(False), counted(c, "onNone", lambda: None))
    ),
    "zip_right_both": lambda c: show(option.zip_right(some(1), some(2))),
    "zip_right_self_none": lambda c: show(option.zip_right(ABSENT, some(2))),
    "zip_right_that_none": lambda c: show(option.zip_right(some(1), ABSENT)),
    "zip_left_both": lambda c: show(option.zip_left(some(1), some(2))),
    "zip_left_self_none": lambda c: show(option.zip_left(ABSENT, some(2))),
    "zip_left_that_none": lambda c: show(option.zip_left(some(1), ABSENT)),
    "zip_with_both": lambda c: show(option.zip_with(some(1), some(2), counted(c, "f", add))),
    "zip_with_self_none": lambda c: show(option.zip_with(ABSENT, some(2), counted(c, "f", add))),
    "zip_with_that_none": lambda c: show(option.zip_with(some(1), ABSENT, counted(c, "f", add))),
    "lift_predicate_keep": lambda c: show(option.lift_predicate(0, counted(c, "p", is_zero))),
    "lift_predicate_drop": lambda c: show(option.lift_predicate(1, counted(c, "p", is_zero))),
    "lift_predicate_null": lambda c: show(
        option.lift_predicate(None, counted(c, "p", lambda _: True))
    ),
    # S2a iteration: pull counts and whether the iterator is closed (upstream for-of return()).
    "from_iterable_empty": lambda c: show(option.from_iterable([])),
    "from_iterable_first_null": lambda c: show(option.from_iterable([None, 1])),
    "from_iterable_gen": scenario_with_gen([1, 2, 3], lambda g: show(option.from_iterable(g))),
    "from_iterable_manual": lambda c: show(option.from_iterable(Manual(c, [1, 2]))),
    "from_iterable_close_throws": scenario_with_gen(
        [1, 2], lambda g: attempt(lambda: option.from_iterable(g)), close_boom
    ),
    "first_some_of_empty": lambda c: show(option.first_some_of([])),
    "first_some_of_all_none": lambda c: show(option.first_some_of([ABSENT, ABSENT])),
    "first_some_of_gen": scenario_with_gen(
        [ABSENT, Some(0), ONE], lambda g: show(option.first_some_of(g))
    ),
    "first_some_of_identity": lambda c: option.first_some_of([ABSENT, ONE]) is ONE,
    "first_some_of_manual": lambda c: show(option.first_some_of(Manual(c, [ABSENT, ONE, TWO]))),
    "first_some_of_next_throws": lambda c: option.first_some_of(Manual(c, [ABSENT, ABSENT], 1)),
    "product_many_all": lambda c: show(option.product_many(Some[int | None](1), [TWO, some(None)])),
    "product_many_empty": lambda c: show(option.product_many(ONE, [])),
    "product_many_self_none_gen": scenario_with_gen(
        [ONE], lambda g: show(option.product_many(ABSENT, g))
    ),
    "product_many_stop_gen": scenario_with_gen(
        [TWO, ABSENT, Some(3)], lambda g: show(option.product_many(ONE, g))
    ),
    "product_many_drain_manual": lambda c: show(option.product_many(ONE, Manual(c, [TWO]))),
    "all_array": lambda c: show(option.all([ONE, some(None)])),
    "all_array_none": lambda c: show(option.all([ONE, ABSENT])),
    "all_empty_array": lambda c: show(option.all([])),
    "all_gen_stop": scenario_with_gen([ONE, ABSENT, TWO], lambda g: show(option.all(g))),
    "all_gen_drain": scenario_with_gen([ONE, TWO], lambda g: show(option.all(g))),
    "all_manual_next_throws": lambda c: option.all(Manual(c, [ONE, TWO], 1)),
    "all_record": lambda c: show(option.all({"b": ONE, "a": some(None)})),
    "all_record_none": lambda c: show(option.all({"b": ONE, "a": ABSENT})),
    "all_empty_record": lambda c: show(option.all({})),
    "reduce_compact": lambda c: option.reduce_compact([ONE, ABSENT, TWO], 10, counted(c, "f", add)),
    "reduce_compact_empty": lambda c: option.reduce_compact([], 10, counted(c, "f", add)),
    "reduce_compact_gen_drains": lambda c: scenario_with_gen(
        [ONE, ABSENT], lambda g: option.reduce_compact(g, 0, counted(c, "f", add))
    )(c),
    "reduce_compact_f_throws_gen": lambda c: scenario_with_gen(
        [ONE, TWO], lambda g: attempt(lambda: option.reduce_compact(g, 0, counted(c, "f", boom)))
    )(c),
    "reduce_compact_f_and_close_throw": lambda c: scenario_with_gen(
        [ONE, TWO],
        lambda g: attempt(lambda: option.reduce_compact(g, 0, counted(c, "f", boom))),
        close_boom,
    )(c),
    "reduce_compact_manual_drain": lambda c: option.reduce_compact(
        Manual(c, [ONE, ABSENT]), 0, add
    ),
    "reduce_compact_manual_f_throws": lambda c: attempt(
        lambda: option.reduce_compact(Manual(c, [ONE]), 0, boom)
    ),
    # S2a pairing and sequencing
    "product_both": lambda c: show(option.product(some(None), ONE)),
    "product_self_none": lambda c: show(option.product(ABSENT, ONE)),
    "product_that_none": lambda c: show(option.product(ONE, ABSENT)),
    "tap_some": lambda c: show(option.tap(ONE, counted(c, "f", lambda _: some("x")))),
    "tap_f_none": lambda c: show(option.tap(ONE, counted(c, "f", lambda _: none()))),
    "tap_self_none": lambda c: show(option.tap(ABSENT, counted(c, "f", lambda _: some("x")))),
    "tap_fresh": lambda c: option.tap(ONE, lambda _: Some(0)) is ONE,
    "as_some": lambda c: show(option.as_(ONE, "b")),
    "as_none": lambda c: show(option.as_(ABSENT, "b")),
    "as_null": lambda c: show(option.as_(ONE, None)),
    # upstream's undefined is None here; both sides render "is the void value"
    "as_void_some": lambda c: show(option.map(option.as_void(ONE), lambda v: v is None)),
    "as_void_none": lambda c: show(option.as_void(ABSENT)),
    "void_value": lambda c: show(option.map(option.void_, lambda v: v is None)),
    "and_then_fn_option": lambda c: show(
        option.and_then(ONE, counted(c, "f", lambda n: some(n + 1)))
    ),
    "and_then_fn_value": lambda c: show(option.and_then(ONE, counted(c, "f", inc))),
    "and_then_fn_none": lambda c: show(option.and_then(ONE, counted(c, "f", lambda _: ABSENT))),
    "and_then_option_value": lambda c: show(option.and_then(ONE, some("x"))),
    "and_then_option_none": lambda c: show(option.and_then(ONE, ABSENT)),
    "and_then_plain_value": lambda c: show(option.and_then(ONE, "x")),
    "and_then_self_none": lambda c: show(option.and_then(ABSENT, counted(c, "f", inc))),
    "and_then_identity": lambda c: [
        option.and_then(ONE, lambda _: TWO) is TWO,
        option.and_then(ONE, TWO) is TWO,
    ],
    "compose_k_both": lambda c: show(
        option.compose_k(counted(c, "afb", parse), counted(c, "bfc", half))("ab")
    ),
    "compose_k_first_none": lambda c: show(
        option.compose_k(counted(c, "afb", parse), counted(c, "bfc", half))("")
    ),
    "compose_k_second_none": lambda c: show(
        option.compose_k(counted(c, "afb", parse), counted(c, "bfc", half))("a")
    ),
    "lift2_both": lambda c: show(option.lift2(counted(c, "f", add))(ONE, TWO)),
    "lift2_none": lambda c: show(option.lift2(counted(c, "f", add))(ABSENT, TWO)),
    # S2a lifting
    "lift_nullish_or_value": lambda c: show(option.lift_nullish_or(counted(c, "f", add))(1, 2)),
    "lift_nullish_or_null": lambda c: show(option.lift_nullish_or(counted(c, "f", lambda: None))()),
    "lift_nullish_or_zero": lambda c: show(option.lift_nullish_or(lambda: 0)()),
    "lift_throwable_ok": lambda c: show(option.lift_throwable(counted(c, "f", double))(2)),
    "lift_throwable_throws": lambda c: show(option.lift_throwable(counted(c, "f", boom))()),
    "lift_throwable_null": lambda c: show(option.lift_throwable(lambda: None)()),
    "flat_map_nullish_or_null": lambda c: show(
        option.flat_map_nullish_or(ONE, counted(c, "f", lambda _: None))
    ),
    "flat_map_nullish_or_zero": lambda c: show(
        option.flat_map_nullish_or(ONE, counted(c, "f", lambda _: 0))
    ),
    "flat_map_nullish_or_none": lambda c: show(
        option.flat_map_nullish_or(ABSENT, counted(c, "f", lambda _: 0))
    ),
    "to_refinement": lambda c: [
        (guard := option.to_refinement(counted(c, "f", positive)))(1),
        guard(0),
    ],
    "contains_with_match": lambda c: option.contains_with(counted(c, "eq", same_parity))(ONE, 3),
    "contains_with_other": lambda c: option.contains_with(counted(c, "eq", same_parity))(ONE, 2),
    "contains_with_none": lambda c: option.contains_with(counted(c, "eq", same_parity))(ABSENT, 1),
    "get_success_success": lambda c: show(option.get_success(result.succeed(1))),
    "get_success_null": lambda c: show(option.get_success(result.succeed(None))),
    "get_success_failure": lambda c: show(option.get_success(result.fail("a"))),
    "get_failure_failure": lambda c: show(option.get_failure(result.fail("a"))),
    "get_failure_success": lambda c: show(option.get_failure(result.succeed(1))),
    "or_else_result_some": lambda c: show(option.or_else_result(ONE, counted(c, "that", two))),
    "or_else_result_some_null": lambda c: show(
        option.or_else_result(Some(None), counted(c, "that", two))
    ),
    "or_else_result_some_that_throws": lambda c: show(
        option.or_else_result(ONE, counted(c, "that", boom))
    ),
    "or_else_result_none_some": lambda c: show(
        option.or_else_result(ABSENT, counted(c, "that", two))
    ),
    "or_else_result_none_null": lambda c: show(
        option.or_else_result(ABSENT, counted(c, "that", null_some))
    ),
    "or_else_result_none_none": lambda c: show(
        option.or_else_result(ABSENT, counted(c, "that", absent))
    ),
    "or_else_result_that_throws": lambda c: show(
        option.or_else_result(ABSENT, counted(c, "that", boom))
    ),
    "partition_map_none": lambda c: pair(option.partition_map(ABSENT, counted(c, "f", ok))),
    "partition_map_success": lambda c: pair(option.partition_map(ONE, counted(c, "f", ok_double))),
    "partition_map_failure": lambda c: pair(option.partition_map(ONE, counted(c, "f", fail_e))),
    "partition_map_success_null": lambda c: pair(
        option.partition_map(ONE, counted(c, "f", ok_null))
    ),
    "partition_map_failure_null": lambda c: pair(
        option.partition_map(ONE, counted(c, "f", fail_null))
    ),
    "partition_map_throws": lambda c: pair(option.partition_map(ONE, counted(c, "f", boom))),
    "filter_map_none": lambda c: show(option.filter_map(ABSENT, counted(c, "f", ok))),
    "filter_map_success": lambda c: show(option.filter_map(TWO, counted(c, "f", ok_even))),
    "filter_map_success_null": lambda c: show(option.filter_map(TWO, counted(c, "f", ok_null))),
    "filter_map_failure": lambda c: show(option.filter_map(Some(3), counted(c, "f", fail_n))),
    "filter_map_throws": lambda c: show(option.filter_map(ONE, counted(c, "f", boom))),
    "gap_null_vs_inner_none": lambda c: some(None) == some(none()),
    "gap_is_option_null": lambda c: option.is_option(None),
    "gap_contains_nan": lambda c: option.contains(some(NAN), NAN),
    "gap_contains_bool_number": lambda c: option.contains(some(True), 1),
    "gap_and_then_null": lambda c: show(option.and_then(ONE, lambda _: None)),
}

# Unresolved representation/equality gaps: Python's answer differs from the vendor's on purpose,
# pinned as (vendor result, Python result). A change that closes one fails here and must update
# docs/parity/ledger.toml with it.
GAPS: dict[str, tuple[object, object]] = {
    # One None is both a present null payload and an absent inner Option.
    "gap_null_vs_inner_none": (False, True),
    # Every None is an Option; upstream's isOption(null) is false.
    "gap_is_option_null": (False, True),
    # peffect's Equal is ==: NaN != NaN, and True == 1.
    "gap_contains_nan": (True, False),
    "gap_contains_bool_number": (False, True),
    # A None result is an Option, so and_then gives absent where upstream's null gives some(null).
    "gap_and_then_null": ({"some": "null"}, "none"),
}


def observe(scenario: Scenario) -> dict[str, object]:
    calls: list[str] = []
    try:
        return {"result": scenario(calls), "calls": calls}
    except Exception as e:  # the vendor side records any throw the same way
        return {"threw": str(e), "calls": calls}


def canonical(value: object) -> str:
    # json keeps False and 0 apart, which == on dicts would not.
    return json.dumps(value, sort_keys=True)


@pytest.fixture(scope="module")
def vendor() -> dict[str, dict[str, object]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the Option reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "option_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    parsed: dict[str, dict[str, object]] = json.loads(done.stdout)
    return parsed


def test_reference_and_python_cover_the_same_scenarios(vendor: dict[str, dict[str, object]]):
    assert list(vendor) == list(SCENARIOS)


@pytest.mark.parametrize("name", [n for n in SCENARIOS if n not in GAPS])
def test_option_matches_the_pinned_vendor(vendor: dict[str, dict[str, object]], name: str):
    assert canonical(observe(SCENARIOS[name])) == canonical(vendor[name])


@pytest.mark.parametrize("name", list(GAPS))
def test_open_gap_differs_from_the_vendor_as_recorded(
    vendor: dict[str, dict[str, object]], name: str
):
    upstream, python = GAPS[name]
    assert canonical(vendor[name]) == canonical({"result": upstream, "calls": []})
    assert canonical(observe(SCENARIOS[name])) == canonical({"result": python, "calls": []})


def test_a_present_value_is_returned_without_a_copy_where_upstream_returns_self():
    """Option.ts:645 orElse and :681 orElseSome return `self`; zipRight returns `that`."""
    present = Some(0)
    assert option.or_else(present, lambda: Some(1)) is present
    assert option.or_else_some(present, lambda: 1) is present
    assert option.zip_right(Some(1), present) is present


def test_get_or_throw_with_raises_the_returned_exception_object():
    err = KeyError("missing")
    with pytest.raises(KeyError) as raised:
        option.get_or_throw_with(None, lambda: err)
    assert raised.value is err


def describe(cached: Option[int]) -> str:
    return option.match(cached, on_none=lambda: "absent", on_some=lambda n: f"cached {n}")


def test_cache_get_option_composes_with_match():
    """Cache.get_option yields Option[A]; option.match eliminates it without a None check."""

    @gen
    def program():
        cache = yield from Cache[str, int].make(lookup=lambda key: succeed(len(key)), capacity=4)
        before = yield from cache.get_option("abc")
        yield from cache.get("abc")
        after = yield from cache.get_option("abc")
        return describe(before), describe(after)

    assert asyncio.run(run(program())) == ("absent", "cached 3")


def test_option_functions_infer_their_result_types():
    """Positive inference; the full set lives in typetests/option.py."""
    present: Option[int] = Some(1)
    assert_type(option.map(present, str), Option[str])
    assert_type(option.get_or_else(present, lambda: "x"), int | str)


def test_filter_returns_a_fresh_wrapper():
    original = Some([1, 2])
    filtered = option.filter(original, lambda _: True)
    assert filtered == original
    assert filtered is not original
    assert filtered is not None and filtered.value is original.value


# == P02 S2a: Python-only adaptations ==========================================================


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, asyncio.CancelledError])
def test_lift_throwable_lets_a_base_exception_propagate(error: type[BaseException]):
    """Upstream catches every throw; peffect absorbs only Exception, so cancellation and
    shutdown are never turned into an absent value."""

    def raises() -> int:
        raise error

    with pytest.raises(error):
        option.lift_throwable(raises)()


def test_reduce_compact_closes_the_iterator_before_a_base_exception_propagates():
    calls: list[str] = []
    g = tracked(calls, [ONE, TWO])

    def interrupt(_: int, __: int) -> int:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        option.reduce_compact(g, 0, interrupt)
    assert calls == ["pull:0", "finally"]
    assert after(g) == "done"


def test_a_base_exception_from_close_is_not_dropped_after_a_body_error():
    """After a body error only an Exception from close is dropped (JS keeps the body's throw);
    a BaseException from close still propagates, chained to the body's error."""

    class InterruptOnClose(Manual[Option[int]]):
        def close(self) -> None:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt) as raised:
        option.reduce_compact(InterruptOnClose([], [ONE]), 0, boom)
    assert str(raised.value.__context__) == "boom"


def test_product_many_and_product_pair_as_tuples():
    assert option.product_many(ONE, [TWO]) == Some((1, 2))
    assert option.product(ONE, TWO) == Some((1, 2))
    assert option.all((ONE, TWO)) == Some([1, 2])


# == P02 S2d: Result-dependent channels ========================================================


def test_or_else_result_reverses_the_channels_in_its_type():
    """A present self is the Failure channel (A), the fallback the Success channel (B)."""
    present: Option[int] = Some(1)
    reversed_ = option.or_else_result(present, lambda: Some("x"))
    assert_type(reversed_, Option[Result[str, int]])
    assert reversed_ == Some(result.fail(1))
    assert option.or_else_result(None, lambda: Some("x")) == Some(result.succeed("x"))


def test_partition_map_slots_are_passes_then_fails():
    def classify(n: int) -> Result[str, int]:
        return result.succeed(str(n)) if n > 0 else result.fail(n)

    passes, fails = option.partition_map(Some(2), classify)
    assert_type(passes, Option[str])
    assert_type(fails, Option[int])
    assert (passes, fails) == (Some("2"), None)
    assert option.partition_map(Some(-1), classify) == (None, Some(-1))
