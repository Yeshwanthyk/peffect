"""P03 S1 transforms and matching: each channel of each arm widens independently and precisely.

Every source, arm and handler uses its own success, error and service type, so a union that
dropped or swapped a member would fail assert_type. Never cases pin that a total arm adds
nothing. No casts and no widened R.
"""

from typing import Never, assert_type

from peffect import Effect, Tag, fail, succeed
from peffect.cause import Cause


class A0: ...


class A1: ...


class A2: ...


class E0(Exception): ...


class E1(Exception): ...


class E2(Exception): ...


class R0(Tag[int], key="typetests/transforms/r0"): ...


class R1(Tag[int], key="typetests/transforms/r1"): ...


class R2(Tag[int], key="typetests/transforms/r2"): ...


def source() -> Effect[A0, E0, R0]:
    raise NotImplementedError


def total() -> Effect[A0, Never, Never]:
    return succeed(A0())


def on_fail_effect(e: E0) -> Effect[A1, E1, R1]:
    raise NotImplementedError


def on_cause_effect(c: Cause[E0]) -> Effect[A1, E1, R1]:
    raise NotImplementedError


def on_success_effect(a: A0) -> Effect[A2, E2, R2]:
    raise NotImplementedError


def to_e1(e: E0) -> E1:
    return E1()


def to_a1(e: E0) -> A1:
    return A1()


def to_a2(a: A0) -> A2:
    return A2()


def cause_to_a1(c: Cause[E0]) -> A1:
    return A1()


def tap_fail(e: E0) -> Effect[int, E1, R1]:
    raise NotImplementedError


def tap_cause_fail(c: Cause[E0]) -> Effect[int, E1, R1]:
    raise NotImplementedError


def tap_total(e: E0) -> Effect[None, Never, Never]:
    return succeed(None)


# Value/error transforms keep R; error-removing ones produce Never.
assert_type(source().as_void(), Effect[None, E0, R0])
assert_type(source().map_error(to_e1), Effect[A0, E1, R0])
assert_type(source().map_both(on_failure=to_e1, on_success=to_a2), Effect[A2, E1, R0])
assert_type(source().flip(), Effect[E0, A0, R0])
assert_type(source().or_die(), Effect[A0, Never, R0])
assert_type(source().or_else_succeed(to_a1), Effect[A0 | A1, Never, R0])
assert_type(source().ignore(), Effect[None, Never, R0])

# Taps add the tap's error and services; the success value is the source's.
assert_type(source().tap_error(tap_fail), Effect[A0, E0 | E1, R0 | R1])
assert_type(source().tap_cause(tap_cause_fail), Effect[A0, E0 | E1, R0 | R1])
assert_type(source().tap_error(tap_total), Effect[A0, E0, R0])

# Pure matches: the error channel is Never, the value is both arms' union.
assert_type(source().match(on_failure=to_a1, on_success=to_a2), Effect[A1 | A2, Never, R0])
assert_type(
    source().match_cause(on_failure=cause_to_a1, on_success=to_a2), Effect[A1 | A2, Never, R0]
)

# Effectful matches: each channel unions both arms independently, plus the source's R.
assert_type(
    source().match_effect(on_failure=on_fail_effect, on_success=on_success_effect),
    Effect[A1 | A2, E1 | E2, R0 | R1 | R2],
)
assert_type(
    source().match_cause_effect(on_failure=on_cause_effect, on_success=on_success_effect),
    Effect[A1 | A2, E1 | E2, R0 | R1 | R2],
)


# Never cases: total arms add no error or service; a Never source error still types each arm.
def never_fails(e: E0) -> Effect[A1, Never, Never]:
    return succeed(A1())


def never_fails_success(a: A0) -> Effect[A2, Never, Never]:
    return succeed(A2())


assert_type(
    source().match_effect(on_failure=never_fails, on_success=never_fails_success),
    Effect[A1 | A2, Never, R0],
)
assert_type(
    source().match_effect(on_failure=on_fail_effect, on_success=never_fails_success),
    Effect[A1 | A2, E1, R0 | R1],
)
assert_type(total().or_die(), Effect[A0, Never, Never])
assert_type(total().flip(), Effect[Never, A0, Never])


def on_cause_never(c: Cause[Never]) -> Effect[A1, Never, Never]:
    return succeed(A1())


def fail_e2(a: A0) -> Effect[Never, E2, Never]:
    return fail(E2())


assert_type(
    total().match_cause_effect(on_failure=on_cause_never, on_success=fail_e2),
    Effect[A1, E2, Never],
)


def boom_e(e: E0) -> Never:
    raise E1


def boom_a(a: A0) -> Never:
    raise E1


# Two Never arms stay Never (not Unknown); one Never arm adds nothing.
assert_type(source().match(on_failure=boom_e, on_success=boom_a), Effect[Never, Never, R0])
assert_type(source().match(on_failure=to_a1, on_success=boom_a), Effect[A1, Never, R0])

# Inline lambdas: each arm's channels still join independently.
assert_type(
    source().match_effect(on_failure=lambda e: succeed(A1()), on_success=lambda a: fail(E2())),
    Effect[A1, E2, R0],
)
assert_type(
    source().match_cause_effect(
        on_failure=lambda c: fail(E1()), on_success=lambda a: on_success_effect(a)
    ),
    Effect[A2, E1 | E2, R0 | R2],
)
assert_type(
    source().match(on_failure=lambda e: 1, on_success=lambda a: "s"), Effect[int | str, Never, R0]
)
