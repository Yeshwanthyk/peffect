"""Independent channels must widen precisely; metadata remains covariant."""

from collections.abc import Callable
from typing import assert_type

from peffect import Effect, Tag, fail, succeed
from peffect.cause import Done
from peffect.duration import Duration
from peffect.option import Option
from peffect.retry import repeat_or_else, retry_or_else
from peffect.schedule import InputMetadata, Metadata, Schedule, from_step, while_


class E1(Exception): ...


class E2(Exception): ...


class E3(Exception): ...


class R1(Tag[int], key="probe/r1"): ...


class R2(Tag[int], key="probe/r2"): ...


class R3(Tag[int], key="probe/r3"): ...


def step(now: float, value: str) -> Effect[tuple[int, Duration], E2 | Done[int], R2]:
    return fail(E2())


def allocation() -> Effect[
    Callable[[float, str], Effect[tuple[int, Duration], E2 | Done[int], R2]], E1, R1
]:
    return succeed(step)


assert_type(from_step(allocation()), Schedule[int, str, E1 | E2, R1 | R2])


def policy() -> Schedule[int, str, E1, R1]:
    raise NotImplementedError


def predicate(meta: Metadata[int, str]) -> Effect[bool, E2, R2]:
    return fail(E2())


assert_type(while_(policy(), predicate), Schedule[int, str, E1 | E2, R1 | R2])


def source() -> Effect[str, E1, R1]:
    return fail(E1())


def retry_policy() -> Schedule[int, E1, E2, R2]:
    raise NotImplementedError


def fallback(error: E1, out: int) -> Effect[int, E3, R3]:
    return fail(E3())


assert_type(
    retry_or_else(source(), retry_policy(), fallback), Effect[str | int, E2 | E3, R1 | R2 | R3]
)


def repeat_policy() -> Schedule[int, str, E2, R2]:
    raise NotImplementedError


def repeat_fallback(error: E1 | E2, meta: Option[Metadata[int, str]]) -> Effect[int, E3, R3]:
    return fail(E3())


assert_type(
    repeat_or_else(source(), repeat_policy(), repeat_fallback), Effect[int, E3, R1 | R2 | R3]
)


def covariance(m: Metadata[int, str], i: InputMetadata[str]) -> None:
    wide: Metadata[object, object] = m
    wide_i: InputMetadata[object] = i
    assert_type(wide, Metadata[int, str])
    assert_type(wide_i, InputMetadata[str])
