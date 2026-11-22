"""Channel inference for the data-first and data-last core APIs."""

from collections.abc import Callable
from typing import Never, TypeGuard, assert_type

from peffect import Cause, Context, Effect, Scope, Success, Tag, TagBinding, fail, succeed
from peffect.context import get_option, get_or_else, get_unsafe, merge
from peffect.core import (
    CatchTagCase,
    catch_all,
    catch_if,
    catch_tag,
    catch_tags,
    ignore,
    map_both,
    map_error,
    match,
    match_cause,
    match_cause_effect,
    match_effect,
    or_else_succeed,
    tap_cause,
    tap_error,
)
from peffect.option import Option
from peffect.scope import use_scope


class A: ...


class B: ...


class HandlerError: ...


class Users(Tag[int], key="typing/call-forms/Users"): ...


class UsersBinding(TagBinding[int, Users]): ...


class Log(Tag[str], key="typing/call-forms/Log"): ...


class LogBinding(TagBinding[str, Log]): ...


def source() -> Effect[int, A | B, Users]:
    raise NotImplementedError


def recovery(error: A | B) -> Effect[str, HandlerError, Log]:
    raise NotImplementedError


def narrow(error: A) -> Effect[str, HandlerError, Log]:
    raise NotImplementedError


def is_a(error: A | B) -> TypeGuard[A]:
    return isinstance(error, A)


def dismiss(error: A | B) -> Effect[str, Never, Never]:
    return succeed(str(error))


def map_failure(error: A | B) -> str:
    return str(error)


def map_success(value: int) -> float:
    return float(value)


def cause_to_value(cause: Cause[A | B]) -> str:
    return str(cause)


def cause_to_effect(cause: Cause[A | B]) -> Effect[str, HandlerError, Log]:
    raise NotImplementedError


def success_to_effect(value: int) -> Effect[str, HandlerError, Log]:
    raise NotImplementedError


def scoped_source() -> Effect[int, A, Scope | Log]:
    raise NotImplementedError


def scope_only() -> Effect[int, A, Scope]:
    raise NotImplementedError


assert_type(catch_all(source(), recovery), Effect[int | str, HandlerError, Users | Log])
assert_type(source().pipe(catch_all(recovery)), Effect[int | str, HandlerError, Users | Log])
assert_type(catch_all(fail(A()), dismiss), Effect[str, Never, Never])
assert_type(fail(A()).pipe(catch_all(handler=dismiss)), Effect[str, Never, Never])

assert_type(catch_tag(source(), A, narrow), Effect[int | str, A | B | HandlerError, Users | Log])
assert_type(
    source().pipe(catch_tag(cls=A, handler=narrow)),
    Effect[int | str, A | B | HandlerError, Users | Log],
)
assert_type(
    source().pipe(catch_tag((A,), narrow, or_else=recovery)),
    Effect[int | str, A | B | HandlerError, Users | Log],
)
assert_type(catch_if(source(), is_a, narrow), Effect[int | str, A | B | HandlerError, Users | Log])
assert_type(
    source().pipe(catch_if(is_a, narrow)), Effect[int | str, A | B | HandlerError, Users | Log]
)
case = CatchTagCase(A, narrow)
assert_type(catch_tags(source(), case), Effect[int | str, A | B | HandlerError, Users | Log])
assert_type(source().pipe(catch_tags(case)), Effect[int | str, A | B | HandlerError, Users | Log])
assert_type(source().pipe(catch_tags()), Effect[int, A | B, Users])

assert_type(map_error(source(), map_failure), Effect[int, str, Users])
assert_type(source().pipe(map_error(map_failure)), Effect[int, str, Users])
assert_type(
    map_both(source(), on_failure=map_failure, on_success=map_success), Effect[float, str, Users]
)
assert_type(
    source().pipe(map_both(on_failure=map_failure, on_success=map_success)),
    Effect[float, str, Users],
)
assert_type(or_else_succeed(source(), map_failure), Effect[int | str, Never, Users])
assert_type(source().pipe(or_else_succeed(map_failure)), Effect[int | str, Never, Users])
assert_type(ignore(source()), Effect[None, Never, Users])
assert_type(source().pipe(ignore()), Effect[None, Never, Users])
assert_type(source().pipe(ignore), Effect[None, Never, Users])

assert_type(tap_error(source(), recovery), Effect[int, A | B | HandlerError, Users | Log])
assert_type(source().pipe(tap_error(recovery)), Effect[int, A | B | HandlerError, Users | Log])
assert_type(tap_error(fail(A()), dismiss), Effect[Never, A, Never])
assert_type(tap_cause(source(), cause_to_effect), Effect[int, A | B | HandlerError, Users | Log])
assert_type(
    source().pipe(tap_cause(cause_to_effect)), Effect[int, A | B | HandlerError, Users | Log]
)
assert_type(match(source(), on_failure=map_failure, on_success=str), Effect[str, Never, Users])
assert_type(source().pipe(match(on_failure=map_failure, on_success=str)), Effect[str, Never, Users])
assert_type(
    match_cause(source(), on_failure=cause_to_value, on_success=str), Effect[str, Never, Users]
)
assert_type(
    source().pipe(match_cause(on_failure=cause_to_value, on_success=str)), Effect[str, Never, Users]
)
assert_type(
    match_effect(source(), on_failure=recovery, on_success=success_to_effect),
    Effect[str, HandlerError, Users | Log],
)
assert_type(
    source().pipe(match_effect(on_failure=recovery, on_success=success_to_effect)),
    Effect[str, HandlerError, Users | Log],
)
assert_type(
    match_cause_effect(source(), on_failure=cause_to_effect, on_success=success_to_effect),
    Effect[str, HandlerError, Users | Log],
)
assert_type(
    source().pipe(match_cause_effect(on_failure=cause_to_effect, on_success=success_to_effect)),
    Effect[str, HandlerError, Users | Log],
)

users, log = UsersBinding.context(1), LogBinding.context("log")
assert_type(users.copy(), Context[Users])
assert_type(users.copy(copy_services=True), Context[Users])
assert_type(Context.empty().copy(copy_services=True), Context[Never])
assert_type(merge(users, log), Context[Users | Log])
assert_type(merge(log)(users), Context[Users | Log])
assert_type(Log.add_to(users, "log"), Context[Users])
assert_type(Log.add_to("log")(users), Context[Users])
assert_type(Users.get(users), int)
assert_type(Users.get()(users), int)
assert_type(get_option(users, Users), Option[int])
assert_type(get_option(Users)(users), Option[int])
assert_type(get_unsafe(users, Users), int)
assert_type(get_unsafe(Users)(users), int)
assert_type(get_or_else(users, Users, lambda: "absent"), int | str)
assert_type(get_or_else(Users, lambda: "absent")(users), int | str)
scope = Scope.make_unsafe()
assert_type(use_scope(scoped_source(), scope), Effect[int, A, Log])
assert_type(use_scope(scope, scoped_source()), Effect[int, A, Log])
assert_type(scoped_source().pipe(use_scope(scope)), Effect[int, A, Log])
assert_type(scope_only().pipe(use_scope(scope)), Effect[int, A, Never])


def optional_fallback(fallback: Callable[[A | B], Effect[str, HandlerError, Log]] | None):
    assert_type(
        source().pipe(catch_tag(A, narrow, or_else=fallback)),
        Effect[int | str, A | B | HandlerError, Users | Log],
    )
    assert_type(
        source().pipe(catch_tags(case, or_else=fallback)),
        Effect[int | str, A | B | HandlerError, Users | Log],
    )


def broad_error(error: object) -> Effect[str, Never, Never]:
    return succeed(str(error))


def broad_predicate(error: object) -> bool:
    return isinstance(error, A)


def broad_cause(cause: Cause[object]) -> Effect[str, Never, Never]:
    return succeed(str(cause))


def single_error_source() -> Effect[int, A, Users]:
    raise NotImplementedError


broad_tag = catch_tag(A, broad_error, or_else=broad_error)
broad_if = catch_if(broad_predicate, broad_error)
broad_tags = catch_tags(CatchTagCase(A, broad_error), or_else=broad_error)
broad_tap_error = tap_error(broad_error)
broad_tap_cause = tap_cause(broad_cause)

# OPEN precision gap: a prebound callback fixes the accepted E before seeing the Effect.
assert_type(single_error_source().pipe(broad_tag), Effect[int | str, object, Users])
assert_type(single_error_source().pipe(broad_if), Effect[int | str, object, Users])
assert_type(single_error_source().pipe(broad_tags), Effect[int | str, object, Users])
assert_type(single_error_source().pipe(broad_tap_error), Effect[int, object, Users])
assert_type(single_error_source().pipe(broad_tap_cause), Effect[int, object, Users])
assert_type(broad_tap_error(single_error_source()), Effect[int, object, Users])
assert_type(broad_tap_error(Success(1)), Effect[int, object, Never])
assert_type(Success(1).pipe(broad_tag), Effect[int | str, object, Never])

assert_type(
    catch_tag(single_error_source(), A, broad_error, or_else=broad_error),
    Effect[int | str, A, Users],
)
assert_type(
    catch_if(single_error_source(), broad_predicate, broad_error), Effect[int | str, A, Users]
)
assert_type(
    catch_tags(single_error_source(), CatchTagCase(A, broad_error), or_else=broad_error),
    Effect[int | str, A, Users],
)
assert_type(tap_error(single_error_source(), broad_error), Effect[int, A, Users])
assert_type(tap_cause(single_error_source(), broad_cause), Effect[int, A, Users])
assert_type(single_error_source().tap_error(broad_error), Effect[int, A, Users])
assert_type(Success(1).tap_error(broad_error), Effect[int, Never, Never])
