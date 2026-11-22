"""Type-preserving call forms and the boundary between markers and native guards."""

from typing import Never, assert_type

from peffect import Cause, Context, Exit, cause, exit
from peffect.cause import Fail, Reason
from peffect.exit import Failure, Success


def count_reasons(value: Cause[str]) -> int:
    return len(value.reasons)


def double(value: int) -> int:
    return value * 2


def length(value: str) -> int:
    return len(value)


def check_cause(left: Cause[int], right: Cause[str], other: Cause[bytes]) -> None:
    apply_combine = cause.combine(right)
    assert_type(apply_combine(left), Cause[int | str])
    assert_type(apply_combine(other), Cause[bytes | str])
    assert_type(cause.combine(left, right), Cause[int | str])
    apply_annotations = cause.annotate(Context.empty())
    assert_type(apply_annotations(right), Cause[str])
    assert_type(apply_annotations(left), Cause[int])
    assert_type(cause.annotate(left, Context.empty()), Cause[int])
    assert_type(cause.map(length)(right), Cause[int])
    assert_type(cause.map(right, length), Cause[int])
    assert_type(cause.annotations(right), Context[Never])
    assert_type(cause.reason_annotations(Fail("reason")), Context[Never])
    assert_type(Fail("reason").annotate(Context.empty()), Fail[str])


def check_exit(first: Exit[int, str], second: Exit[int, bytes], third: Exit[bytes, str]) -> None:
    apply_map = exit.map(double)
    assert_type(apply_map(first), Exit[int, str])
    assert_type(apply_map(second), Exit[int, bytes])
    assert_type(exit.map(first, double), Exit[int, str])
    apply_map_error = exit.map_error(length)
    assert_type(apply_map_error(first), Exit[int, int])
    assert_type(apply_map_error(third), Exit[bytes, int])
    assert_type(exit.map_error(first, length), Exit[int, int])
    assert_type(exit.map_both(on_success=str, on_failure=length)(first), Exit[str, int])
    assert_type(exit.map_both(first, on_success=str, on_failure=length), Exit[str, int])
    assert_type(exit.match(on_success=str, on_failure=count_reasons)(first), str | int)
    assert_type(exit.match(first, on_success=str, on_failure=count_reasons), str | int)
    if exit.is_success(first):
        assert_type(first, Success[int])
    else:
        assert_type(first, Failure[str])


def check_reason(value: object) -> None:
    if cause.has_reason_brand(value):
        assert_type(value, object)
    if cause.is_reason(value):
        assert_type(value, Reason[object])
        if cause.is_fail_reason(value):
            assert_type(value, Fail[object])
