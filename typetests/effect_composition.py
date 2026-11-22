"""Filtered recovery keeps source E and accumulates each selected arm's channels."""

from typing import Never, TypeGuard, assert_type

from peffect import Effect, Tag, catch_tag, die, fail, succeed
from peffect.cause import Done
from peffect.core import CatchTagCase


class A0: ...


class A1: ...


class A2: ...


class A3: ...


class NotFound: ...


class Busy: ...


class PermissionDenied: ...


class E1: ...


class E2: ...


class E3: ...


class R0(Tag[int], key="typetests/effect_composition/r0"): ...


class R1(Tag[int], key="typetests/effect_composition/r1"): ...


class R2(Tag[int], key="typetests/effect_composition/r2"): ...


class R3(Tag[int], key="typetests/effect_composition/r3"): ...


type SourceError = NotFound | Busy | PermissionDenied | Done[int]


def source() -> Effect[A0, SourceError, R0]:
    raise NotImplementedError


def on_not_found(_: NotFound) -> Effect[A1, E1, R1]:
    raise NotImplementedError


def on_busy(_: Busy) -> Effect[A2, E2, R2]:
    raise NotImplementedError


def on_either(_: NotFound | Busy) -> Effect[A1, E1, R1]:
    raise NotImplementedError


def fallback(_: SourceError) -> Effect[A3, E3, R3]:
    raise NotImplementedError


def is_not_found(error: SourceError) -> TypeGuard[NotFound]:
    return isinstance(error, NotFound)


def bool_predicate(error: SourceError) -> bool:
    return isinstance(error, NotFound)


assert_type(
    source().catch_if(is_not_found, on_not_found),
    Effect[A0 | A1, SourceError | E1, R0 | R1],
)
assert_type(
    source().catch_if(is_not_found, on_not_found, or_else=fallback),
    Effect[A0 | A1 | A3, SourceError | E1 | E3, R0 | R1 | R3],
)
assert_type(
    source().catch_if(bool_predicate, fallback),
    Effect[A0 | A3, SourceError | E3, R0 | R3],
)

assert_type(
    source().catch_tag((NotFound, Busy), on_either, or_else=fallback),
    Effect[A0 | A1 | A3, SourceError | E1 | E3, R0 | R1 | R3],
)
assert_type(source().catch_tag(NotFound, on_not_found), Effect[A0 | A1, SourceError | E1, R0 | R1])

not_found = CatchTagCase(NotFound, on_not_found)
busy = CatchTagCase(Busy, on_busy)
assert_type(not_found, CatchTagCase[A1, E1, R1])
assert_type(busy, CatchTagCase[A2, E2, R2])
assert_type(
    source().catch_tags(not_found, busy),
    Effect[A0 | A1 | A2, SourceError | E1 | E2, R0 | R1 | R2],
)
assert_type(
    source().catch_tags(not_found, busy, or_else=fallback),
    Effect[A0 | A1 | A2 | A3, SourceError | E1 | E2 | E3, R0 | R1 | R2 | R3],
)
assert_type(source().catch_tags(), Effect[A0, SourceError, R0])
assert_type(source().catch_tags(or_else=fallback), Effect[A0 | A3, SourceError | E3, R0 | R3])
assert_type(
    fail(NotFound()).catch_tags(CatchTagCase(NotFound, lambda _: succeed(A1()))),
    Effect[A1, NotFound, Never],
)
assert_type(die({"defect": 7}), Effect[Never, Never, Never])


# Pipeable recovery retains the source union: a later matching Fail can survive a miss.
def legacy_source() -> Effect[A0, NotFound | Busy, R0]:
    raise NotImplementedError


assert_type(
    legacy_source().pipe(catch_tag(NotFound, on_not_found)),
    Effect[A0 | A1, NotFound | Busy | E1, R0 | R1],
)
