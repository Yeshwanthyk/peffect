"""Positive Result contracts (PARITY_PLAN P02 R1), checked by pyright in strict mode."""

from typing import Never, assert_type

from peffect import option, result
from peffect.option import Option, Some
from peffect.result import Failure, Result, Success


def outcome() -> Result[int, str]:
    return result.succeed(1)


def maybe_int() -> Option[int]:
    return Some(1)


def anything() -> object:
    return 1


# == constructors carry Never on the unused channel, as upstream's Result<A> / Result<never, E> ==
assert_type(result.succeed(1), Result[int, Never])
assert_type(result.fail("e"), Result[Never, str])
assert_type(result.succeed(None), Result[None, Never])
assert_type(result.from_option(maybe_int(), lambda: "missing"), Result[int, str])

# == guards narrow exactly the two wrapper cases, both ways ==
r = outcome()
if result.is_success(r):
    assert_type(r, Success[int])
    assert_type(r.success, int)
else:
    assert_type(r, Failure[str])
    assert_type(r.failure, str)
if result.is_failure(r):
    assert_type(r, Failure[str])
else:
    assert_type(r, Success[int])

x = anything()
if result.is_result(x):
    assert_type(x, Success[object] | Failure[object])
else:
    assert_type(x, object)

# == getters ==
assert_type(result.get_success(outcome()), Option[int])
assert_type(result.get_failure(outcome()), Option[str])
assert_type(option.get_success(outcome()), Option[int])
assert_type(option.get_failure(outcome()), Option[str])


# == covariance: a Result of narrower payloads is a Result of wider ones ==
def widen(value: Result[bool, str]) -> Result[int, object]:
    return value


def widen_success(value: Success[bool]) -> Success[int]:
    return value


def widen_failure(value: Failure[bool]) -> Failure[object]:
    return value


# == match ==
match outcome():
    case Success(n):
        assert_type(n, int)
    case Failure(e):
        assert_type(e, str)
