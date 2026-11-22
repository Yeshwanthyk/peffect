"""Positive type contracts for Context capture and Scope.use's peffect adaptation."""

from typing import Never, assert_type

from peffect import Context, Effect, Reference, Scope, Tag, TagBinding, provide
from peffect.context import context, context_with
from peffect.scope import Closeable, ScopeService, use_scope


class Users(Tag[int], key="typetests/context-scope/Users"): ...


class UsersBinding(TagBinding[int, Users]): ...


class Log(Tag[str], key="typetests/context-scope/Log"): ...


class LogBinding(TagBinding[str, Log]): ...


class Level(Reference[int], key="typetests/context-scope/Level"):
    @classmethod
    def default(cls) -> int:
        return 0


class AppError(Exception): ...


def callback(ctx: Context[Never]) -> Effect[int | str, AppError | ValueError, Users | Log]:
    raise NotImplementedError


def needs_log(ctx: Context[Never]) -> Effect[str, AppError, Log]:
    raise NotImplementedError


def scoped_only() -> Effect[int, AppError, Scope]:
    raise NotImplementedError


def scoped_and_log() -> Effect[int, AppError, Scope | Log]:
    raise NotImplementedError


def choose(tag: type[Users] | type[Log]) -> None:
    assert_type(
        tag.capture_context(),
        Effect[Context[Never], Never, Users] | Effect[Context[Never], Never, Log],
    )


assert_type(context(), Effect[Context[Never], Never, Never])
assert_type(context_with(callback), Effect[int | str, AppError | ValueError, Users | Log])
assert_type(Users.capture_context(), Effect[Context[Never], Never, Users])
assert_type(Level.capture_context(), Effect[Context[Never], Never, Level])
assert_type(Users.capture_context().flat_map(needs_log), Effect[str, AppError, Users | Log])
assert_type(
    provide(UsersBinding.context(1))(Users.capture_context()),
    Effect[Context[Never], Never, Never],
)
assert_type(Log.add_to(UsersBinding.context(1), "log"), Context[Users])
assert_type(UsersBinding.context(1).merge(LogBinding.context("log")), Context[Users | Log])
assert_type(Scope().use(), Effect[ScopeService, Never, Scope])
assert_type(Scope.make_unsafe(), Closeable)
assert_type(use_scope(Scope.make_unsafe(), scoped_only()), Effect[int, AppError, Never])
assert_type(use_scope(Scope.make_unsafe(), scoped_and_log()), Effect[int, AppError, Log])
assert_type(Scope.provide(Scope.make_unsafe())(scoped_and_log()), Effect[int, AppError, Log])
