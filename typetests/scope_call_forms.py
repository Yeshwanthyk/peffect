"""The data-last callable is generic at application, with exact fiber and Effect channels."""

from typing import Never, assert_type

from peffect import Effect, Fiber, Scope, Tag
from peffect.scope import ScopeService, fork_in, fork_scoped, run_in


class Service(Tag[int], key="parity/scope-forms/service"): ...


def forms(
    owner: ScopeService,
    effect: Effect[int, ValueError, Service],
    other: Effect[str, OSError, Never],
    fiber: Fiber[int, ValueError],
    other_fiber: Fiber[str, OSError],
) -> None:
    in_owner = fork_in(owner, start_immediately=True, uninterruptible="inherit")
    scoped = fork_scoped(start_immediately=True, uninterruptible=True)
    owned = run_in(owner)

    assert_type(fork_in(eff=effect, scope=owner), Effect[Fiber[int, ValueError], Never, Service])
    assert_type(effect.pipe(in_owner), Effect[Fiber[int, ValueError], Never, Service])
    assert_type(in_owner(other), Effect[Fiber[str, OSError], Never, Never])

    assert_type(fork_scoped(eff=effect), Effect[Fiber[int, ValueError], Never, Scope | Service])
    assert_type(effect.pipe(scoped), Effect[Fiber[int, ValueError], Never, Scope | Service])
    assert_type(scoped(other), Effect[Fiber[str, OSError], Never, Scope])
    assert_type(fork_scoped()(other), Effect[Fiber[str, OSError], Never, Scope])

    assert_type(run_in(fiber=fiber, scope=owner), Fiber[int, ValueError])
    assert_type(owned(fiber), Fiber[int, ValueError])
    assert_type(owned(other_fiber), Fiber[str, OSError])
