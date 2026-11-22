"""Positive type contracts for the synchronous Cause and Exit APIs."""

from typing import Never, assert_type

from peffect import Cause, Die, Effect, Exit, Fail, Failure, Interrupt, Success
from peffect import exit as exit_value
from peffect.cause import Reason, is_cause, is_die_reason, is_fail_reason, is_interrupt_reason
from peffect.option import Option
from peffect.result import Result


def get_outcome() -> Exit[int, str]:
    return exit_value.succeed(3)


def get_cause() -> Cause[str]:
    return Cause.fail("bad")


def get_reason() -> Reason[str]:
    return Fail("bad")


def anything() -> object:
    return object()


def render(value: int) -> str:
    return str(value)


def cause_size(value: Cause[str]) -> int:
    return len(value.reasons)


assert_type(Cause.die({"detail": 1}), Cause[Never])
assert_type(exit_value.die({"detail": 1}), Failure[Never])
assert_type(exit_value.succeed(1), Success[int])
assert_type(exit_value.fail("bad"), Failure[str])
assert_type(exit_value.fail_cause(get_cause()), Failure[str])
assert_type(exit_value.interrupt(), Failure[Never])

cause = get_cause()
assert_type(cause.map(len), Cause[int])
assert_type(cause.find_fail(), Result[Fail[str], Cause[Never]])
assert_type(cause.find_error(), Result[str, Cause[Never]])
assert_type(cause.find_error_option(), Option[str])
assert_type(cause.find_die(), Result[Die, Cause[str]])
assert_type(cause.find_defect(), Result[object, Cause[str]])
assert_type(cause.find_interrupt(), Result[Interrupt, Cause[str]])
assert_type(cause.filter_interruptors(), Result[set[int], Cause[str]])
assert_type(cause.interruptors(), frozenset[int])

reason = get_reason()
if is_fail_reason(reason):
    assert_type(reason.error, str)
elif is_die_reason(reason):
    assert_type(reason.defect, object)
elif is_interrupt_reason(reason):
    assert_type(reason.by, int | None)

unknown = anything()
if is_cause(unknown):
    assert_type(unknown, Cause[object])

outcome = get_outcome()
if exit_value.is_success(outcome):
    assert_type(outcome, Success[int])
    assert_type(outcome.value, int)
else:
    assert_type(outcome, Failure[str])
    assert_type(outcome.cause, Cause[str])

outcome = get_outcome()
if exit_value.is_failure(outcome):
    assert_type(outcome.cause, Cause[str])
else:
    assert_type(outcome.value, int)

unknown = anything()
if exit_value.is_exit(unknown):
    assert_type(unknown, Exit[object, object])

assert_type(exit_value.filter_success(outcome), Result[Success[int], Failure[str]])
assert_type(exit_value.filter_value(outcome), Result[int, Failure[str]])
assert_type(exit_value.filter_failure(outcome), Result[Failure[str], Success[int]])
assert_type(exit_value.filter_cause(outcome), Result[Cause[str], Success[int]])
assert_type(exit_value.find_error(outcome), Result[str, Exit[int, str]])
assert_type(exit_value.find_defect(outcome), Result[object, Exit[int, str]])
assert_type(exit_value.get_cause(outcome), Option[Cause[str]])
assert_type(exit_value.get_success(outcome), Option[int])
assert_type(exit_value.find_error_option(outcome), Option[str])

assert_type(exit_value.map(outcome, render), Exit[str, str])
assert_type(exit_value.map(exit_value.succeed(1), render), Exit[str, Never])
assert_type(exit_value.map_error(outcome, len), Exit[int, int])
assert_type(exit_value.map_error(exit_value.fail("bad"), len), Exit[Never, int])
assert_type(exit_value.map_both(outcome, on_failure=len, on_success=render), Exit[str, int])
assert_type(exit_value.match(outcome, on_failure=cause_size, on_success=render), int | str)
assert_type(exit_value.as_void(outcome), Exit[None, str])
assert_type(exit_value.as_void_all([outcome]), Exit[None, str])
assert_type(exit_value.succeed(1).map(render), Effect[str, Never, Never])
