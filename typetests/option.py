"""Positive Option contracts (PARITY_PLAN P02 S1, S2a, S2d), checked by pyright in strict mode."""

from collections.abc import Callable
from typing import Never, TypeIs, assert_type

from peffect import option, result
from peffect.option import Option, Some
from peffect.result import Result


def maybe_int() -> Option[int]:
    return Some(1)


def maybe_str() -> Option[str]:
    return None


def anything() -> object:
    return 1


def wide() -> Option[int | bool]:
    return Some(True)


def int_or_bool() -> int | bool:
    return 1


def nested() -> Option[Option[Option[int]]]:
    return Some(Some(None))


def never() -> Option[Never]:
    return None


def is_bool(x: int | bool) -> TypeIs[bool]:
    return isinstance(x, bool)


o = maybe_int()

# Constructors: some keeps the payload type, including None; none is the absent value.
assert_type(option.some(1), Some[int])
assert_type(option.some(None), Some[None])
assert_type(option.none(), None)
assert_type(option.from_nullish_or(option.get_or_else(maybe_int(), lambda: None)), Option[int])

# Guards narrow both branches.
if option.is_some(o):
    assert_type(o, Some[int])
    assert_type(o.value, int)
else:
    assert_type(o, None)
if option.is_none(o):
    assert_type(o, None)
else:
    assert_type(o, Some[int])

unknown = anything()
if option.is_option(unknown):
    assert_type(unknown, Option[object])

# Eliminators: each branch contributes its own type; nothing widens to a common base.
assert_type(option.match(o, on_none=lambda: "none", on_some=lambda n: n * 2), str | int)
assert_type(option.get_or_else(o, lambda: "fallback"), int | str)
assert_type(option.get_or_throw(o), int)
assert_type(option.get_or_throw_with(o, lambda: KeyError("k")), int)
assert_type(option.to_array(o), list[int])
assert_type(option.contains(o, 1), bool)
assert_type(option.exists(o, lambda n: n > 0), bool)

# Transformations keep independent unions apart.
assert_type(option.map(o, str), Option[str])
assert_type(option.flat_map(o, lambda n: maybe_str()), Option[str])
assert_type(option.or_else(o, maybe_str), Option[int | str])
assert_type(option.or_else_some(o, lambda: "x"), Option[int | str])
assert_type(option.zip_right(o, maybe_str()), Option[str])
assert_type(option.zip_left(o, maybe_str()), Option[int])
assert_type(option.zip_with(o, maybe_str(), lambda n, s: (n, s)), Option[tuple[int, str]])

# Refinements narrow the payload; plain predicates keep it.
assert_type(option.filter(wide(), is_bool), Option[bool])
assert_type(option.filter(wide(), lambda x: x == 1), Option[int | bool])
assert_type(option.lift_predicate(int_or_bool(), is_bool), Option[bool])
assert_type(option.lift_predicate(int_or_bool(), lambda x: x == 1), Option[int | bool])

# Nesting the static type names stays distinct, and flatten removes one layer.
assert_type(option.flatten(nested()), Option[Option[int]])
assert_type(option.flatten(option.flatten(nested())), Option[int])

# An Option of Never is only ever absent.
assert_type(option.map(never(), lambda _: 1), Option[int])
assert_type(option.to_array(never()), list[Never])

# == S2a iteration ==
assert_type(option.from_iterable([1, 2]), Option[int])
assert_type(option.first_some_of([maybe_int(), maybe_int()]), Option[int])
assert_type(option.product_many(o, [maybe_int()]), Option[tuple[int, *tuple[int, ...]]])
assert_type(option.all([maybe_int(), maybe_int()]), Option[list[int]])
assert_type(option.all({"a": maybe_int()}), Option[dict[str, int]])
assert_type(option.all([maybe_int(), maybe_str()]), Option[list[int | str]])
assert_type(option.reduce_compact([maybe_int()], "", lambda acc, n: acc + str(n)), str)

# == S2a pairing and sequencing: separate unions stay apart ==
assert_type(option.product(o, maybe_str()), Option[tuple[int, str]])
assert_type(option.tap(o, lambda n: maybe_str()), Option[int])
assert_type(option.as_(o, "x"), Option[str])
assert_type(option.as_void(o), Option[None])
assert_type(option.void_, Option[None])
assert_type(option.and_then(o, lambda n: maybe_str()), Option[str])
assert_type(option.and_then(o, lambda n: str(n)), Option[str])
assert_type(option.and_then(o, maybe_str()), Option[str])
assert_type(option.and_then(o, "x"), Option[str])


def parse(s: str) -> Option[int]:
    return Some(len(s))


def half(n: int) -> Option[float]:
    return Some(n / 2)


def add(a: int, b: str) -> str:
    return b * a


assert_type(option.compose_k(parse, half), Callable[[str], Option[float]])
assert_type(option.lift2(add), Callable[[Option[int], Option[str]], Option[str]])
assert_type(option.lift2(add)(o, maybe_str()), Option[str])

# == S2a lifting ==


def lookup(key: str, default: int) -> int | None:
    return None


assert_type(option.lift_nullish_or(lookup)("k", 1), Option[int])
assert_type(option.lift_throwable(int)("1"), Option[int])
assert_type(option.flat_map_nullish_or(o, lambda n: lookup("k", n)), Option[int])
assert_type(option.contains_with(lambda a, b: a == b)(o, 1), bool)


def as_bool(x: int | bool) -> Option[bool]:
    return Some(x) if isinstance(x, bool) else None


bool_guard = option.to_refinement(as_bool)
value = int_or_bool()
if bool_guard(value):
    assert_type(value, int | bool)

# == S2d Result-dependent ==


def outcome() -> Result[int, str]:
    return result.succeed(1)


def classify(n: int) -> Result[str, bool]:
    return result.succeed(str(n))


assert_type(option.get_success(outcome()), Option[int])
assert_type(option.get_failure(outcome()), Option[str])
# orElseResult reverses the channels: self's A is the failure, the fallback's B the success.
assert_type(option.or_else_result(o, maybe_str), Option[Result[str, int]])
assert_type(option.partition_map(o, classify), tuple[Option[str], Option[bool]])
assert_type(option.filter_map(o, classify), Option[str])
