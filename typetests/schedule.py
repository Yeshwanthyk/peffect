"""Positive schedule contracts checked by tests/test_types.py and project pyright."""

from typing import Never, assert_type

from peffect import Effect, Tag, fail, succeed
from peffect.cause import Done
from peffect.duration import Duration
from peffect.option import Option
from peffect.retry import repeat, repeat_or_else, retry, retry_or_else
from peffect.schedule import (
    Metadata,
    Schedule,
    exponential,
    forever,
    from_step,
    passthrough,
    recurs,
    spaced,
    up_to,
    while_,
)


class Transient(Exception): ...


class Fatal(Exception): ...


class Limit(Tag[int], key="typetests/schedule/Limit"): ...


def fetch() -> Effect[str, Transient | Fatal, Never]:
    return fail(Transient())


def tick() -> Effect[int, Never, Never]:
    return succeed(1)


def is_transient(error: Transient | Fatal) -> bool:
    return isinstance(error, Transient)


def limited(meta: Metadata[int, object]) -> Effect[bool, Fatal, Limit]:
    return succeed(meta.attempt < 3)


def only_done(_now: float, _input: object) -> Effect[tuple[int, Duration], Done[int], Never]:
    return fail(Done(1))


# constructors: a pure schedule adds nothing to E or R
assert_type(recurs(3), Schedule[int, object])
assert_type(spaced("1 second"), Schedule[int, object])
assert_type(exponential(100), Schedule[Duration, object])
assert_type(up_to(exponential(100), times=3), Schedule[Duration, object])
assert_type(passthrough(recurs(3)), Schedule[object, object])
assert_type(from_step(succeed(only_done)), Schedule[int, object])
# an effectful predicate widens E and R; a plain one keeps them
assert_type(while_(forever, limited), Schedule[int, object, Fatal, Limit])
assert_type(while_(forever, lambda m: m.attempt < 3), Schedule[int, object])

# retry keeps A and E, and adds the schedule's and predicates' E and R
assert_type(retry(fetch()), Effect[str, Transient | Fatal, Never])
assert_type(
    retry(fetch(), up_to(exponential("100 millis"), times=3)), Effect[str, Transient | Fatal, Never]
)
assert_type(
    retry(fetch(), up_to(exponential("100 millis"), times=3), while_=is_transient),
    Effect[str, Transient | Fatal, Never],
)
assert_type(retry(fetch(), while_(forever, limited)), Effect[str, Transient | Fatal, Limit])
assert_type(retry(fetch(), times=3), Effect[str, Transient | Fatal, Never])
assert_type(
    retry_or_else(fetch(), recurs(2), lambda _e, _n: succeed("cached")), Effect[str, Never, Never]
)

# repeat: a bare schedule returns its output; options return the effect's last value
assert_type(repeat(tick(), recurs(3)), Effect[int, Never, Never])
assert_type(repeat(tick(), exponential(10)), Effect[Duration, Never, Never])
assert_type(repeat(tick(), times=3), Effect[int, Never, Never])
assert_type(repeat(tick(), spaced(5), until=lambda n: n > 2), Effect[int, Never, Never])
assert_type(repeat(tick(), while_(forever, limited)), Effect[int, Fatal, Limit])


def fallback(_error: Never, _meta: Option[Metadata[int, int]]) -> Effect[int, Never, Never]:
    return succeed(0)


assert_type(repeat_or_else(tick(), recurs(2), fallback), Effect[int, Never, Never])
