"""Positive Context getter contracts (PARITY_PLAN P02 C1), checked by pyright in strict mode."""

from typing import Any, assert_type

from peffect import Context, Reference, Tag, TagBinding
from peffect.context import get_option, get_or_else, get_unsafe
from peffect.option import Option


class Repo: ...


class Users(Tag[Repo], key="typetests/context/Users"): ...


class UsersBinding(TagBinding[Repo, Users]): ...


class Log(Tag[str], key="typetests/context/Log"): ...


class LogBinding(TagBinding[str, Log]): ...


class Level(Reference[int], key="typetests/context/Level"):
    @classmethod
    def default(cls) -> int:
        return 0


def union() -> Context[Users | Log]:
    return UsersBinding.context(Repo()) | LogBinding.context("x")


def unknown() -> Context[Any]:
    return Context.empty()


# Tag.get needs a context whose R names the tag; a union holding it qualifies.
assert_type(Users.get(UsersBinding.context(Repo())), Repo)
assert_type(Users.get(union()), Repo)
assert_type(Log.get(union()), str)

# A Reference is never missing, so any context will do, the empty one included.
assert_type(Level.get(Context.empty()), int)
assert_type(Level.get(UsersBinding.context(Repo())), int)

# The module getters accept any context and keep the tag's service type.
assert_type(get_option(unknown(), Users), Option[Repo])
assert_type(get_unsafe(unknown(), Users), Repo)
assert_type(get_or_else(unknown(), Users, lambda: None), Repo | None)
assert_type(get_or_else(unknown(), Log, lambda: 1), str | int)
assert_type(get_option(Context.empty(), Level), Option[int])
