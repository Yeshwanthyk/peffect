"""Each block is a mistake pyright must reject. Checked by tests/test_types.py."""

from typing import Any, Never

import peffect
from examples.parity import python_app as parity
from examples.parity import python_composed as composed
from peffect import (
    Context,
    Deferred,
    Effect,
    Exit,
    Fiber,
    Layer,
    ManagedRuntime,
    MemoMap,
    Reference,
    Scope,
    ScopeService,
    Success,
    Tag,
    TagBinding,
    acquire_release,
    acquire_use_release,
    add_finalizer,
    await_all,
    catch_tag,
    fail,
    for_each,
    fork,
    fork_daemon,
    fork_scoped,
    gen,
    provide,
    provide_layer,
    race,
    race_all,
    race_all_first,
    race_first,
    scoped,
    succeed,
    sync,
    timeout,
    timeout_option,
    timeout_or_else,
)
from peffect.cause import Done
from peffect.clock import current_time_millis
from peffect.logger import log_with_level
from peffect.option import Option, Some
from peffect.queue import Dequeue, Enqueue, Queue
from peffect.scheduler import MaxOpsBeforeYield, MixedScheduler, SchedulerService, with_dispatcher
from peffect.testing import TestClock, TestClockService


class NotFound(Exception): ...


class Other(Exception): ...


def find(uid: int) -> Effect[str, NotFound, Never]:
    return fail(NotFound())


async def main() -> None:
    # 1. UNHANDLED_ERROR: run needs E = Never
    await peffect.run(find(1))


# 2. WRONG_TAG_LEFT: catching Other leaves NotFound in E
_still: Effect[str, Never, Never] = find(1).pipe(catch_tag(Other, lambda _: succeed("")))


@gen
def prog():
    name = yield from find(1)
    return name


# 3. GEN_ERROR_LOST: @gen kept NotFound in E
_lost: Effect[str, Never, Never] = prog()

# 4. WRONG_VALUE_TYPE: A is str
_n: Effect[int, NotFound, Never] = find(1)


class Repo: ...


class Users(Tag[Repo], key="typetests/Users"): ...


class UsersBinding(TagBinding[Repo, Users]): ...


class Log(Tag[str], key="typetests/Log"): ...


class LogBinding(TagBinding[str, Log]): ...


class Level(Reference[str], key="typetests/Level"):
    @classmethod
    def default(cls) -> str:
        return "info"


@gen
def needs_two():
    repo = yield from Users()
    log = yield from Log()
    return repo, log


async def missing() -> None:
    # 5. MISSING_AT_RUN: run needs R = Never
    await peffect.run(needs_two())


async def missing_exit() -> None:
    # 6. MISSING_AT_RUN_EXIT: run_exit needs R = Never too
    await peffect.run_exit(needs_two())


async def partial() -> None:
    # 7. PARTIAL_STILL_MISSING: Log was not provided
    await peffect.run(provide(UsersBinding.context(Repo()))(needs_two()))


# 8. WRONG_IMPL: Users holds a Repo
UsersBinding.context(42)

# 9. WRONG_REFERENCE_OVERRIDE: Level holds a str
Level.context(3)

# 10. CONTEXT_CLAIMS_MORE: a Context[Users] does not hold Log
_claims: Context[Users | Log] = UsersBinding.context(Repo())

# 11. FORGED_CONTEXT: no public constructor
_forged: Context[Users] = Context({}, None)


def assign(fiber: Fiber[Any, Any]) -> None:
    # 12. CONTEXT_ASSIGNED: Fiber.context is read-only
    fiber.context = {}


def delete(fiber: Fiber[Any, Any]) -> None:
    # 13. CONTEXT_DELETED: Fiber.context is read-only
    del fiber.context


def write_item(fiber: Fiber[Any, Any]) -> None:
    # 14. CONTEXT_ITEM_WRITTEN: the mapping is read-only
    fiber.context[Users.key] = Repo()


def replace_services(ctx: Context[Users]) -> None:
    # 15. SERVICES_REPLACED: cannot invalidate the promised dependency
    ctx.services = {}


def delete_services(ctx: Context[Users]) -> None:
    # 16. SERVICES_DELETED: cannot remove the promised dependency
    del ctx.services


def overwrite_provider(alias: provide[Never]) -> None:
    # 17. PROVIDER_ALIAS_REPLACED: widened aliases cannot change provision
    alias.ctx = LogBinding.context("wrong tag")


def delete_provider(alias: provide[Users]) -> None:
    # 18. PROVIDER_DELETED: provision is immutable
    del alias.ctx


async def unscoped() -> None:
    # 19. SCOPE_UNPROVIDED: `scope` requires Scope; run needs R = Never
    await peffect.run(peffect.scope)


def close_service(service: ScopeService) -> None:
    # 20. SERVICE_CLOSED: only the Closeable's maker can close it
    Scope.close(service, Success(None))


def finalizer_requires(service: ScopeService) -> None:
    # 21. FINALIZER_REQUIRES: a finalizer's R is Never
    Scope.add_finalizer(service, Users().use())


def strategy_replaced(service: ScopeService) -> None:
    # 22. STRATEGY_REPLACED: strategy is read-only
    service.strategy = "parallel"


async def resource_without_scope() -> None:
    # 23. RESOURCE_SCOPE_MISSING: only Scope remains after supplying the release dependency
    await peffect.run(
        provide(LogBinding.context("log"))(acquire_release(succeed(1), lambda _a, _ex: Log().use()))
    )


async def resource_without_release_dependency() -> None:
    # 24. RESOURCE_RELEASE_DEPENDENCY_MISSING: scoped removes Scope, not the release's Log
    await peffect.run(scoped(acquire_release(succeed(1), lambda _a, _ex: Log().use())))


async def finalizer_without_scope() -> None:
    # 25. FINALIZER_SCOPE_MISSING: supplying Log leaves Scope outstanding
    await peffect.run(
        provide(LogBinding.context("log"))(add_finalizer(lambda _ex: Log().use().as_(None)))
    )


async def finalizer_without_dependency() -> None:
    # 26. FINALIZER_DEPENDENCY_MISSING: registration requires its finalizer's services
    await peffect.run(scoped(add_finalizer(lambda _ex: Log().use().as_(None))))


# 27. RELEASE_ERROR_LOST: acquire_use_release includes the release's error channel
_release_lost: Effect[int, Never, Never] = acquire_use_release(
    succeed(1), lambda a: succeed(a), lambda _a, _ex: fail(Other())
)


async def use_release_without_dependency() -> None:
    # 28. USE_RELEASE_DEPENDENCY_MISSING: release services are required without a Scope
    await peffect.run(
        acquire_use_release(succeed(1), lambda a: succeed(a), lambda _a, _ex: Log().use().as_(None))
    )


# 29. RESOURCE_VALUE_LOST: acquire_release keeps the acquired value type
_wrong_resource: Effect[str, Never, Scope] = acquire_release(
    succeed(1), lambda _a, _ex: succeed(None)
)


_deferred = Deferred[int, NotFound].make_unsafe()

# 30. DEFERRED_WRONG_VALUE: completion cannot change the cell's A
_deferred.succeed("wrong")

# 31. DEFERRED_WRONG_ERROR: completion cannot change the cell's E
_deferred.fail(Other())

# 32. DEFERRED_VALUE_INVARIANT: widening A would permit writing the wrong value
_wide_value: Deferred[object, NotFound] = _deferred

# 33. DEFERRED_ERROR_INVARIANT: widening E would permit writing the wrong error
_wide_error: Deferred[int, Exception] = _deferred

# 34. DEFERRED_COMPLETION_REQUIRES_SERVICE: awaiters need no environment
_deferred.done_unsafe(Users().use().as_(1))

# 35. DEFERRED_STORED_EFFECT_REQUIRES_SERVICE: direct storage cannot bypass that promise
_deferred.effect = Users().use().as_(1)

# 36. DEFERRED_COMPLETION_WRONG_ERROR: direct completion retains the declared E
_deferred.done_unsafe(fail(Other()))

# 37. DEFERRED_COMPLETION_WRONG_VALUE: direct completion retains the declared A
_deferred.done_unsafe(succeed("wrong"))

# 38. DEFERRED_DONE_REQUIRES_EXIT: lazy Effects use done_unsafe, not the Exit-only wrapper
_deferred.done(sync(lambda: 1))

# 39. DEFERRED_AWAIT_ERROR_LOST: await preserves the cell's declared E
_deferred_error_lost: Effect[int, Never, Never] = _deferred.await_()


def deferred_value_cannot_narrow(cell: Deferred[object, NotFound]) -> None:
    # 40. DEFERRED_VALUE_NOT_CONTRAVARIANT: a broader cell cannot promise narrower reads
    _narrow: Deferred[int, NotFound] = cell


def deferred_error_cannot_narrow(cell: Deferred[int, Exception]) -> None:
    # 41. DEFERRED_ERROR_NOT_CONTRAVARIANT: broader failures cannot become NotFound-only
    _narrow: Deferred[int, NotFound] = cell


def bulk_channels_cannot_disappear(target: Fiber[int, NotFound]) -> None:
    # 42. BULK_EXIT_ERROR_LOST: target errors remain in each Exit
    _lost: Effect[list[Exit[int, Never]], Never, Never] = await_all([target])
    # 43. BULK_EXIT_VALUE_LOST: ordered results preserve their value channel
    _wrong: Effect[list[Exit[str, NotFound]], Never, Never] = await_all([target])


async def inherited_fork_still_needs_its_environment() -> None:
    # 44. INHERITED_FORK_DEPENDENCY_MISSING: inheriting a mask does not erase R
    await peffect.run(fork(Users().use(), uninterruptible="inherit"))
    # 45. INHERITED_DAEMON_DEPENDENCY_MISSING: detach also preserves R
    await peffect.run(fork_daemon(Users().use(), uninterruptible="inherit"))


# 46. FORK_UNSUPPORTED_BOOLEAN: boolean modes are not yet supported
fork(succeed(1), uninterruptible=True)
# 47. DAEMON_UNSUPPORTED_BOOLEAN: False is not an alias for the supported default None
fork_daemon(succeed(1), uninterruptible=False)
# 48. FORK_UNSUPPORTED_MODE: accept only the tested upstream inherit option
fork(succeed(1), uninterruptible="masked")
# 49. INHERITED_FORK_ERROR_LOST: a fork retains the worker's E
_wrong_worker: Effect[Fiber[str, Never], Never, Never] = fork(find(1), uninterruptible="inherit")


async def traversal_still_needs_its_environment() -> None:
    # 50. TRAVERSAL_DEPENDENCY_MISSING: concurrent traversal keeps each mapper's R
    await peffect.run(for_each([1, 2], lambda _uid, _i: Users().use(), concurrency=2))


# 51. TRAVERSAL_ERROR_LOST: the mapper's E stays in the traversal's error channel
_traversal_error_lost: Effect[list[str], Never, Never] = for_each([1], lambda uid, _i: find(uid))
# 52. TRAVERSAL_VALUE_LOST: results are a list of the mapper's B, not of the items
_traversal_value_lost: Effect[list[int], NotFound, Never] = for_each([1], lambda u, _i: find(u))
# 53. TRAVERSAL_UNSUPPORTED_CONCURRENCY: only an int or "unbounded"
for_each([1], lambda u, _i: find(u), concurrency="inherit")


class Db(Tag[int], key="typetests/Db"): ...


class DbBinding(TagBinding[int, Db]): ...


class Timeout(Exception): ...


def slow() -> Effect[int, Timeout, Never]:
    return succeed(1)


async def layer_dependencies(
    users_from_db: Layer[Users, NotFound, Db], db: Layer[Db, Timeout]
) -> None:
    # 54. LAYER_DEPENDENCY_MISSING: the layer's own RIn stays in the provided effect
    await peffect.run(provide_layer(users_from_db)(Users().use()).catch_all(lambda _: succeed(1)))
    # 55. LAYER_EFFECT_MISSING_ITS_LAYER: providing Db does not satisfy Users
    await peffect.run(provide_layer(db)(Users().use()).catch_all(lambda _: succeed(1)))


def layer_provide_keeps_channels(
    users_from_db: Layer[Users, NotFound, Db],
    needs_db_log: Layer[Users, NotFound, Db | Log],
    db: Layer[Db, Timeout],
) -> None:
    # 56. LAYER_PROVIDE_DROPS_UNRELATED: provide removes Db only; Log stays
    _kept: Layer[Users, NotFound | Timeout, Never] = needs_db_log.pipe(Layer.provide(db))
    # 57. LAYER_ERROR_LOST: the provider's Timeout joins E
    _lost: Layer[Users, NotFound, Never] = users_from_db.pipe(Layer.provide(db))
    # 58. LAYER_PROVIDED_EFFECT_ERROR_LOST: provide_layer adds the layer's E
    _effect_lost: Effect[int, Never, Never] = provide_layer(db)(Db().use())


def layer_services(repo: Repo, users: Layer[Users]) -> None:
    # 59. LAYER_WRONG_SERVICE: Users holds a Repo
    Layer.succeed(UsersBinding, 1)
    # 60. LAYER_WRONG_EFFECT_SERVICE: the effect must produce the tag's service
    Layer.effect(UsersBinding, succeed(1))
    # 61. LAYER_WRONG_OUTPUT: users provides Users, not Log
    _log: Layer[Log] = users
    # 62. LAYER_SCOPE_REMOVES_ONLY_SCOPE: the effect's other R survives Scope's removal
    _db: Layer[Db, Timeout, Never] = Layer.effect(
        DbBinding,
        acquire_release(slow(), lambda _n, _ex: succeed(None)).flat_map(
            lambda n: Users().use().as_(n)
        ),
    )
    # 63. LAYER_BUILD_NEEDS_SCOPE: build ties the layer's resources to the caller's Scope
    _built: Effect[Context[Users], Never, Never] = Layer.build(users)


def layer_aliases(
    users: Layer[Users], failing: Layer[Users, NotFound], needy: Layer[Users, Never, Db]
) -> None:
    # 64. LAYER_OUTPUT_WIDENED_BY_ALIAS: a Users layer cannot stand for one that also provides Db
    _more: Layer[Users | Db] = users
    # 65. LAYER_ERROR_NARROWED_BY_ALIAS: E is not erased by assignment
    _safe: Layer[Users] = failing
    # 66. LAYER_DEPENDENCY_NARROWED_BY_ALIAS: RIn is not erased by assignment
    _free: Layer[Users] = needy


def layer_construction(repo: Repo, users: Layer[Users], mm: MemoMap, scope: ScopeService) -> None:
    # 67. LAYER_CONSTRUCTOR_FORGED: only Layer's own constructors can make one
    Layer(lambda _m, _s: succeed(UsersBinding.context(repo)), object())
    # 68. LAYER_BUILDER_REPLACED: a built layer's builder is fixed
    users._builder = lambda _m, _s: succeed(UsersBinding.context(repo))
    # 69. MERGE_ALL_EMPTY: upstream mergeAll takes at least one layer
    Layer.merge_all()
    # 70. MEMO_GET_WRONG_OUTPUT: get keeps the layer's ROut
    _got: Effect[Context[Log], Never, Never] | None = mm.get(users, scope)


class NoDispatcher:
    execution_mode = "async"

    def should_yield(self, fiber: Fiber[Any, Any]) -> bool:
        return False


def scheduler_mistakes() -> None:
    # 71. SCHEDULER_WITHOUT_DISPATCHER: a scheduler must make the dispatcher a fiber queues on
    _s: SchedulerService = NoDispatcher()
    # 72. SCHEDULER_MODE_UNKNOWN: execution_mode is "sync" or "async"
    MixedScheduler("eager")
    # 73. MAX_OPS_NOT_INT: the op budget is an int
    MaxOpsBeforeYield.context("16")
    # 74. WITH_DISPATCHER_NOT_EFFECT: f returns the effect to run
    with_dispatcher(lambda d: d.flush())


async def parity_application_mistakes(
    partial: Layer[parity.Users, Never, parity.Repo],
) -> None:
    req = parity.UserRequest(user_id=1)
    # 75. PARITY_MISSING_DEPENDENCY: Greeter must be provided before running
    await peffect.run_exit(parity.greet_user(req))
    # 76. PARITY_LAYER_MISSING_DEPENDENCY: this Users layer still needs Repo
    parity.make_app(partial, parity.NotifierLive)
    # 77. PARITY_WRONG_IMPLEMENTATION: get returns User, not str
    Layer.succeed(parity.UsersBinding, parity.UsersService(lambda _: succeed("ann")))
    # 78. PARITY_UNDECLARED_ERROR: get can fail only with UserNotFound
    Layer.succeed(parity.UsersBinding, parity.UsersService(lambda _: fail(ValueError("db down"))))
    # 79. PARITY_WRONG_CATCH_LEAVES_ERROR: a nonmatching catch cannot erase UserNotFound
    _safe: Effect[str, Never, parity.Greeter] = parity.greet_user(req).pipe(
        catch_tag(ValueError, lambda _: succeed("guest"))
    )
    # 80. PARITY_FORGED_SERVICE: RepoService cannot stand in for UsersService
    parity.Users.context(parity.RepoService(lambda _: None))
    # 81. COMPOSED_REMAINING_ERRORS: recovering payment failure keeps user and stock failures
    _no_errors: Effect[composed.Receipt, Never, composed.Checkout] = composed.place_or_pending(
        composed.Order(1)
    )
    # 82. COMPOSED_MISSING_SERVICE: Checkout must still be provided
    await peffect.run_exit(composed.place_or_pending(composed.Order(1)))
    # 83. COMPOSED_WRONG_PAYMENT_ERROR: stock errors do not belong to Payments
    Layer.succeed(
        composed.PaymentsBinding,
        composed.PaymentsService(lambda _: fail(composed.OutOfStock("book"))),
    )


def lifecycle_mistakes() -> None:
    owner = Scope.make_unsafe()
    # 84. ROOT_MISSING_SERVICE: roots must have every requirement supplied
    peffect.run_fork(Users().use())
    # 85. ROOT_CONTEXT_MISSING_SERVICE: supplied Users cannot satisfy Log
    peffect.run_fork_with(UsersBinding.context(Repo()))(Log().use())
    # 86. FORK_SCOPE_MASK: only bool or inherit is supported
    peffect.fork_in(succeed(1), owner, uninterruptible="masked")
    # 87. FORK_SCOPE_RETAINS_R: attaching a scope does not provide services
    _lost: Effect[Fiber[Repo, Never], Never, Never] = peffect.fork_in(Users().use(), owner)
    # 88. ROOT_HOOK_SIGNATURE: the hook receives the started fiber
    peffect.run_fork(succeed(1), on_fiber_start=lambda: None)


def managed_runtime_mistakes(
    users_rt: ManagedRuntime[Users, Never], wide: ManagedRuntime[Users, LookupError]
) -> None:
    # 89. MANAGED_RUNTIME_MISSING_SERVICE: the runtime provides Users, not Log
    users_rt.run_fork(Log().use())
    # 90. MANAGED_RUNTIME_R_NOT_COVARIANT: a runtime without Log cannot stand in for one with it
    _more: ManagedRuntime[Users | Log, Never] = users_rt
    # 91. MANAGED_RUNTIME_ER_NOT_CONTRAVARIANT: a build error cannot narrow
    _narrow: ManagedRuntime[Users, KeyError] = wide
    # 92. MANAGED_RUNTIME_LAYER_INPUT: the layer's own requirements must already be provided
    ManagedRuntime.make(Layer.effect(UsersBinding, Log().use().as_(Repo())))
    # 93. MANAGED_RUNTIME_READ_ONLY_CACHE: only the runtime writes its cached context
    users_rt.cached_context = None


class ComposeBoom(Exception): ...


class ComposeOther(Exception): ...


class ComposeA(Tag[str], key="snip/A"): ...


class ComposeB(Tag[int], key="snip/B"): ...


def composition_mistakes(p: Effect[int, ComposeBoom, ComposeA]) -> None:
    # 94. TAP_NOT_AN_EFFECT: tap's function must return an Effect
    p.tap(lambda a: a + 1)
    # 95. TAP_WRONG_VALUE: tap's function receives the success value, here an int
    p.tap(lambda a: a.upper())
    # 96. TAP_NOT_CALLABLE_OR_EFFECT: a plain value is neither form of tap
    p.tap(1)
    # 97. TAP_ERROR_LOST: a failing tap widens E
    _e: Effect[int, ComposeBoom, ComposeA] = p.tap(lambda _: fail(ComposeOther()))
    # 98. TAP_REQUIREMENT_LOST: a tapped effect's services widen R
    _r: Effect[int, ComposeBoom, ComposeA] = p.tap(lambda _: ComposeB().use())
    # 99. PIPE_STEP_MISMATCH: each step receives the previous step's output (str, not int)
    p.pipe(lambda e: e.map(str), lambda e: e.map(lambda s: s + 1))
    # 100. PIPE_TOO_LONG: 21 steps exceed the 20 overloads (upstream's cap); nest a second pipe
    p.pipe(
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
        lambda e: e,
    )


def option_mistakes(s: Some[object], o: Option[object], i: Some[int]) -> None:
    # 101. SOME_UNSAFE_NARROWING
    _s: Some[int] = s
    # 102. OPTION_UNSAFE_NARROWING
    _o: Option[int] = o
    # 103. SOME_IMMUTABLE
    i.value = 2


class PipeLayerA(Tag[str], key="snip/PipeLayerA"): ...


class PipeLayerC(Tag[float], key="snip/PipeLayerC"): ...


type PipeLayerType = Layer[PipeLayerA, Never, Never]


def layer_identity(layer: PipeLayerType) -> PipeLayerType:
    return layer


def layer_pipe_mistakes(base: PipeLayerType) -> None:
    # 104. LAYER_PIPE_STEP_MISMATCH: each step receives the previous step's output
    base.pipe(lambda layer: len(str(layer)), lambda n: n.upper())
    # 105. LAYER_PIPE_TOO_LONG: 21 steps exceed the 20 overloads, as for Effect.pipe
    base.pipe(
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
        layer_identity,
    )


class RaceA(Tag[str], key="snip/RaceA"): ...


class RaceB(Tag[int], key="snip/RaceB"): ...


class RaceErrA(Exception): ...


class RaceErrB(Exception): ...


def race_left() -> Effect[int, RaceErrA, RaceA]:
    return fail(RaceErrA())


def race_right() -> Effect[str, RaceErrB, RaceB]:
    return fail(RaceErrB())


async def race_and_timeout_mistakes() -> None:
    # 106. RACE_VALUE_LOST: the joined value keeps the right side's str
    _value: Effect[int, RaceErrA | RaceErrB, RaceA | RaceB] = race(race_left(), race_right())
    # 107. RACE_ERROR_LOST: the joined error keeps the right side's RaceErrB
    _error: Effect[int | str, RaceErrA, RaceA | RaceB] = race_first(race_left(), race_right())
    # 108. RACE_REQUIREMENT_LOST: the joined requirements keep RaceB
    _needs: Effect[int | str, RaceErrA | RaceErrB, RaceA] = race_all([race_left(), race_right()])
    # 109. RACE_ALL_FIRST_UNHANDLED: run needs every racer's error handled and service provided
    await peffect.run(race_all_first([race_left(), race_right()]))
    # 110. TIMEOUT_ERROR_LOST: timeout adds TimeoutError to the error channel
    _timed: Effect[int, RaceErrA, RaceA] = timeout(race_left(), 10)
    # 111. TIMEOUT_OPTION_UNWRAPPED: timeout_option yields an Option, not the bare value
    _bare: Effect[int, RaceErrA, RaceA] = timeout_option(race_left(), 10)
    # 112. TIMEOUT_OR_ELSE_FALLBACK_LOST: the fallback's value, error and service join the result
    _fallback: Effect[int, RaceErrA, RaceA] = timeout_or_else(
        race_left(), duration=10, or_else=race_right
    )
    # 113. TIMEOUT_OR_ELSE_EAGER: or_else is a thunk, not an effect
    timeout_or_else(race_left(), duration=10, or_else=race_right())


def scoped_fork_and_test_clock_mistakes() -> None:
    # 114. FORK_SCOPED_SCOPE_DROPPED: fork_scoped needs the Scope that will interrupt the fiber
    _unscoped: Effect[Fiber[int, RaceErrA], Never, RaceA] = fork_scoped(race_left())
    # 115. TEST_CLOCK_MAKE_SCOPE_DROPPED: make registers a finalizer, so it needs a Scope
    _clock: Effect[TestClockService, Never, Never] = TestClock.make()
    # 116. LOG_LEVEL_UNKNOWN: levels are the upstream names, "Warn" not "Warning"
    log_with_level("Warning")
    # 117. TEST_CLOCK_WITH_LIVE_ERROR_LOST: with_live keeps the wrapped effect's error
    _live: Effect[int, Never, RaceA] = TestClock.with_live(race_left())
    # 118. CLOCK_MILLIS_NOT_INT: current_time_millis is a float; a TestClock stands between millis
    _millis: Effect[int, Never, Never] = current_time_millis


def emission_rejects_filter_sentinels() -> None:
    # 119. LOG_ALL_NOT_SEVERITY: All is a minimum filter, not an emitted severity
    log_with_level("All")
    # 120. LOG_NONE_NOT_SEVERITY: None is a minimum filter, not an emitted severity
    log_with_level("None")


def ref_type_mistakes() -> None:
    from peffect import Ref, SynchronizedRef

    # 121. REF_INVARIANCE
    _ref_widened: Ref[object] = Ref[int].make_unsafe(1)
    # 122. SYNC_REF_INVARIANCE
    _sync_widened: SynchronizedRef[object] = SynchronizedRef[int].make_unsafe(1)
    # 123. REF_BARE_UNSAFE
    _bare_ref = Ref.make_unsafe(1)
    # 124. REF_BARE_MAKE
    _bare_ref_effect = Ref.make(1)
    # 125. SYNC_REF_BARE_UNSAFE
    _bare_sync = SynchronizedRef.make_unsafe(1)
    # 126. SYNC_REF_BARE_MAKE
    _bare_sync_effect = SynchronizedRef.make(1)


def queue_prerequisite_type_mistakes() -> None:
    from peffect import Done, done, suspend_exit
    from peffect.pull import catch_done

    def handle(leftover: str) -> Effect[int, RaceErrB, RaceB]:
        return fail(RaceErrB(leftover))

    def mixed() -> Effect[str, RaceErrA | Done[str], RaceA]:
        return fail(RaceErrA())

    # 127. DONE_PAYLOAD_LOST
    _wrong_payload: Done[int] = Done("leftover")
    # 128. DONE_EFFECT_ERROR_LOST
    _no_done: Effect[Never, Never, Never] = done("leftover")
    # 129. PULL_ORDINARY_ERROR_LOST
    _no_ordinary: Effect[str | int, RaceErrB, RaceA | RaceB] = catch_done(mixed(), handle)
    # 130. PULL_HANDLER_ERROR_LOST
    _no_handler_error: Effect[str | int, RaceErrA, RaceA | RaceB] = catch_done(mixed(), handle)
    # 131. PULL_REQUIREMENT_LOST
    _no_handler_requirement: Effect[str | int, RaceErrA | RaceErrB, RaceA] = catch_done(
        mixed(), handle
    )
    # 132. SUSPEND_EXIT_ERROR_LOST
    _no_error: Effect[int, Never, RaceA] = suspend_exit(race_left)
    # 133. SUSPEND_EXIT_REQUIREMENT_LOST
    _no_requirement: Effect[int, RaceErrA, Never] = suspend_exit(race_left)


def queue_operational_type_mistakes(
    q: "Queue[int, str]",
    completed: "Queue[int, Done]",
    write: "Enqueue[int, str]",
    read: "Dequeue[int, str]",
    narrow_write: "Enqueue[int, str]",
    wide_read: "Dequeue[object, object]",
    producer: Effect[object, str, Never],
) -> None:
    # 134. QUEUE_MESSAGE_AND_ERROR_INVARIANCE
    _wide_queue: Queue[object, object] = q
    # 135. ENQUEUE_CONTRAVARIANCE_DIRECTION
    _wide_writer: Enqueue[object, object] = narrow_write
    # 136. DEQUEUE_COVARIANCE_DIRECTION
    _narrow_reader: Dequeue[int, str] = wide_read
    # 137. QUEUE_END_REQUIRES_DONE
    q.end()
    # 138. QUEUE_END_UNSAFE_REQUIRES_DONE
    q.end_unsafe()
    # 139. QUEUE_INTO_REQUIRES_DONE
    q.into(succeed(None))
    # 140. QUEUE_INTO_ERROR_SUBSET
    completed.into(producer)
    # 141. QUEUE_FAIL_ERROR_TYPE
    completed.fail("wrong")
    # 142. QUEUE_OFFER_MESSAGE_TYPE
    q.offer("wrong")
    # 143. ENQUEUE_HAS_NO_TAKE
    write.take()
    # 144. DEQUEUE_HAS_NO_OFFER
    read.offer(1)
    # 145. QUEUE_TAKE_RETAINS_DONE
    _bad_take: Effect[int, Never, Never] = completed.take()
    # 146. QUEUE_CLEAR_RETAINS_ORDINARY_ERROR
    _bad_clear: Effect[list[int], Never, Never] = q.clear()
    # 147. QUEUE_AWAIT_RETAINS_ORDINARY_ERROR
    _bad_await: Effect[None, Never, Never] = q.await_()


def queue_each_variance_mistake(
    q: Queue[int, str],
    ea: Enqueue[int, str],
    ee: Enqueue[int, str],
    da: Dequeue[object, str],
    de: Dequeue[int, object],
    required: Effect[object, str, RaceA],
    target: Queue[int, str | Done],
):
    # 148. QUEUE_MESSAGE_INVARIANCE_ALONE
    _qa: Queue[object, str] = q
    # 149. QUEUE_ERROR_INVARIANCE_ALONE
    _qe: Queue[int, object] = q
    # 150. ENQUEUE_MESSAGE_CONTRAVARIANCE_ALONE
    _ea: Enqueue[object, str] = ea
    # 151. ENQUEUE_ERROR_CONTRAVARIANCE_ALONE
    _ee: Enqueue[int, object] = ee
    # 152. DEQUEUE_MESSAGE_COVARIANCE_ALONE
    _da: Dequeue[int, str] = da
    # 153. DEQUEUE_ERROR_COVARIANCE_ALONE
    _de: Dequeue[int, str] = de
    # 154. QUEUE_INTO_REQUIREMENT_RETAINED
    _no_requirement: Effect[bool, Never, Never] = target.into(required)


def schedule_mistakes():
    from schedule import Fatal, Limit, Transient, fetch

    from peffect.retry import repeat, retry
    from peffect.schedule import Schedule, recurs

    def only_transient() -> Schedule[int, Transient]:
        return recurs(1)

    def ints() -> Schedule[int, int]:
        return recurs(1)

    def needs_limit() -> Schedule[int, object, Never, Limit]:
        return recurs(1)

    # 155. RETRY_SCHEDULE_INPUT_TOO_NARROW
    retry(fetch(), only_transient())
    # 156. REPEAT_SCHEDULE_INPUT_MISMATCH
    repeat(succeed("s"), ints())
    # 157. RETRY_SCHEDULE_REQUIREMENT_DROPPED
    _lost_r: Effect[str, Transient | Fatal, Never] = retry(fetch(), needs_limit())
    # 158. RETRY_ERROR_DROPPED
    _lost_e: Effect[str, Never, Never] = retry(fetch(), recurs(3))
    # 159. REPEAT_OUTPUT_IS_NOT_THE_VALUE
    _value: Effect[str, Never, Never] = repeat(succeed("s"), recurs(3))
    # 160. RETRY_PREDICATE_INPUT_MISMATCH
    retry(fetch(), while_=lambda e: e.missing)


def cache_mistakes():
    from cache import NotFound, fetch, from_db

    from peffect import run
    from peffect.cache import Cache

    cache = Cache[str, int, NotFound].make(lookup=fetch, capacity=16)
    # 161. CACHE_LOOKUP_R_UNPROVIDED
    run(Cache[str, int].make(lookup=from_db, capacity=16))
    # 162. CACHE_ERROR_DROPPED
    _lost: Effect[int, Never, Never] = cache.flat_map(lambda c: c.get("a"))
    # 163. CACHE_WRONG_KEY
    cache.flat_map(lambda c: c.get(1))
    # 164. CACHE_WRONG_VALUE
    cache.flat_map(lambda c: c.set("a", "one"))
    # 165. CACHE_LOOKUP_MISMATCH
    Cache[str, int].make(lookup=lambda key: succeed(key), capacity=16)
    # 166. CACHE_SUCCESS_NOT_OPTIONAL
    _bare: Effect[int, Never, Never] = cache.flat_map(lambda c: c.get_success("a"))
    # 167. CACHE_BARE_MAKE
    Cache.make(lookup=fetch, capacity=16)


def option_operation_mistakes():
    from peffect import option
    from peffect.option import Option

    # 168. OPTION_PAYLOAD_MISMATCH
    _wrong_payload: Option[int] = option.map(option.some(1), str)
    # 169. OPTION_FALLBACK_UNION_DROPPED
    _wrong_fallback: int = option.get_or_else(option.some("text"), lambda: 1)
    # 170. OPTION_REQUIRES_WRAPPER
    option.map(1, lambda value: value)


def transform_mistakes():
    from transforms import (
        A0,
        E0,
        E1,
        R0,
        on_fail_effect,
        on_success_effect,
        source,
        tap_total,
        to_a1,
        to_a2,
        to_e1,
    )

    # 171. MAP_ERROR_ERROR_NOT_REMOVED
    _map: Effect[A0, Never, R0] = source().map_error(to_e1)
    # 172. TAP_ERROR_KEEPS_ERROR
    _tap: Effect[A0, Never, R0] = source().tap_error(tap_total)
    # 173. TAP_ERROR_HANDLER_TYPE
    source().tap_error(lambda e: succeed(e.missing))
    # 174. TAP_CAUSE_HANDLER_TYPE
    source().tap_cause(tap_total)
    # 175. FLIP_CHANNELS_SWAPPED
    _flip: Effect[A0, E0, R0] = source().flip()
    # 176. MATCH_EFFECT_ARM_ERROR_KEPT
    _match: Effect[object, E1, object] = source().match_effect(
        on_failure=on_fail_effect, on_success=on_success_effect
    )
    # 177. MATCH_KEYWORD_ONLY
    source().match(to_a1, to_a2)
    # 178. MATCH_SUCCESS_ARM_TYPE
    source().match(on_failure=to_a1, on_success=to_a1)
    # 179. MATCH_CAUSE_EFFECT_GETS_CAUSE
    source().match_cause_effect(on_failure=on_fail_effect, on_success=on_success_effect)
    # 180. OR_ELSE_SUCCEED_UNION
    _fallback: Effect[A0, Never, R0] = source().or_else_succeed(to_a1)


def option_iteration_mistakes():
    from peffect import option
    from peffect.option import Option

    def parse(text: str) -> Option[int]:
        return option.some(len(text))

    def half(value: int) -> Option[float]:
        return option.some(value / 2)

    def combine(value: int, text: str) -> str:
        return text * value

    def lookup(key: str, default: int) -> int | None:
        return default if key else None

    def equal(left: int, right: int) -> bool:
        return left == right

    # 181. OPTION_TAP_REQUIRES_OPTION
    option.tap(option.some(1), lambda n: n + 1)
    # 182. OPTION_AS_VOID_PAYLOAD
    _void: Option[int] = option.as_void(option.some(1))
    # 183. OPTION_COMPOSE_INPUT
    option.compose_k(parse, half)(1)
    # 184. OPTION_LIFT_TWO_ARGUMENT_ORDER
    option.lift2(combine)(option.some("x"), option.some(1))
    # 185. OPTION_LIFT_PRESERVES_PARAMETERS
    option.lift_nullish_or(lookup)(1, 1)
    # 186. OPTION_FOLD_ARGUMENT_TYPES
    option.reduce_compact([option.some(1)], "", lambda acc, value: acc + value)
    # 187. OPTION_RECORD_RESULT_SHAPE
    _record: Option[list[int]] = option.all({"a": option.some(1)})
    # 188. OPTION_CONTAINS_COMPARATOR_TYPES
    option.contains_with(equal)(option.some(1), "x")
    # 189. OPTION_ITERABLE_REQUIRED
    option.from_iterable(1)
    # 190. OPTION_AND_THEN_RESULT
    _sequence: Option[int] = option.and_then(option.some(1), "x")
    # 191. OPTION_FIRST_SOME_WRAPPERS
    option.first_some_of([1, 2])
    # 192. OPTION_PRODUCT_PAYLOAD_TYPES
    _pair: Option[tuple[int, int]] = option.product(option.some(1), option.some("x"))


def option_refinement_mistakes():
    from peffect import option
    from peffect.option import Option

    def convert(text: str) -> Option[int]:
        return option.some(len(text))

    value = "abc"
    if option.to_refinement(convert)(value):
        # 193. OPTION_REFINEMENT_DOES_NOT_CHANGE_INPUT_TYPE
        _integer: int = value


def result_mistakes():
    from peffect import option, result
    from peffect.option import Option, Some
    from peffect.result import Failure, Result, Success

    def outcome() -> Result[int, str]:
        return result.succeed(1)

    def maybe_text() -> Option[str]:
        return Some("x")

    def wrong(n: int) -> Option[str]:
        return Some(str(n))

    def classify(n: int) -> Result[str, bool]:
        return result.succeed(str(n))

    def unknown_input() -> object:
        return Some(1)

    r = outcome()
    # 194. RESULT_FIELD_NEEDS_NARROWING
    _success = r.success
    if result.is_success(r):
        # 195. RESULT_SUCCESS_HAS_NO_FAILURE
        _failure = r.failure
    else:
        # 196. RESULT_FAILURE_CASE_IS_NOT_SUCCESS
        _ok: Success[int] = r
    # 197. RESULT_GUARD_NEEDS_A_RESULT
    result.is_success(Some(1))
    look_alike = unknown_input()
    if result.is_result(look_alike):
        # 198. RESULT_IS_RESULT_DOES_NOT_INVENT_PAYLOAD
        _n: Result[int, str] = look_alike
    # 199. RESULT_CHANNELS_ARE_NOT_INTERCHANGEABLE
    _swapped: Result[str, int] = outcome()
    # 200. RESULT_COVARIANCE_IS_ONE_WAY
    _narrow: Success[bool] = Success(1)
    # 201. RESULT_FROM_OPTION_ON_NONE_TYPE
    _from: Result[int, int] = result.from_option(Some(1), lambda: "missing")
    # 202. OPTION_OR_ELSE_RESULT_CHANNELS_REVERSED
    _unreversed: Option[Result[int, str]] = option.or_else_result(Some(1), maybe_text)
    # 203. OPTION_PARTITION_SLOT_ORDER
    _slots: tuple[Option[bool], Option[str]] = option.partition_map(Some(1), classify)
    # 204. OPTION_FILTER_MAP_NEEDS_A_RESULT
    option.filter_map(Some(1), wrong)
    # 205. OPTION_GET_SUCCESS_NEEDS_A_RESULT
    option.get_success(Some(1))
    # 206. RESULT_IS_NOT_EXIT
    import peffect

    _exit: peffect.Exit[int, str] = outcome()
    # 207. RESULT_FAILURE_PAYLOAD_TYPE
    _f: Failure[int] = Failure("e")


def duration_mistakes():
    from peffect import duration as D
    from peffect.option import Option

    def opaque() -> object:
        return "1 second"

    # 208. DURATION_NANOS_PAYLOAD_IS_INTEGER
    _text: Option[str] = D.to_nanos("1 second")
    # 209. DURATION_MICROS_REQUIRES_INTEGER
    D.micros(1.5)
    # 210. DURATION_HR_TIME_USES_FLOATS
    _pair: tuple[int, int] = D.to_hr_time("1 second")
    value = opaque()
    if D.is_duration(value):
        # 211. DURATION_GUARD_DOES_NOT_WRAP_OPTION
        _wrapped: Option[D.Duration] = value
    # 212. DURATION_SAFE_PARSE_CAN_BE_ABSENT
    _required: D.Duration = D.from_input("invalid")


def duration_arithmetic_mistakes():
    from peffect import duration as D
    from peffect.option import Option

    # 213. DURATION_DIVIDE_CAN_BE_ABSENT
    _required: D.Duration = D.divide(D.seconds(1), 0)
    # 214. DURATION_UNSAFE_DIVIDE_IS_NOT_OPTION
    _wrapped: Option[D.Duration] = D.divide_unsafe(D.seconds(1), 2)
    # 215. DURATION_TIMES_REQUIRES_NUMBER
    D.times(D.seconds(1), "2")
    # 216. DURATION_DIVISOR_IS_NOT_DURATION
    D.divide(D.seconds(1), D.seconds(2))


def duration_input_mistakes():
    from peffect import duration as D

    # 217. DURATION_PAIR_HAS_TWO_COMPONENTS
    D.from_input((1, 2, 3))
    # 218. DURATION_PAIR_NEEDS_NANOS
    D.from_input((1,))
    # 219. DURATION_OBJECT_COMPONENT_IS_NUMERIC
    D.from_input({"seconds": "1"})
    # 220. DURATION_OBJECT_USES_DECLARED_UNITS
    D.from_input({"secs": 1})
    # 221. DURATION_MILLIS_CASE_IS_NOT_INPUT
    D.from_input(D.Millis(1.0))
    # 222. DURATION_NANOS_CARRIER_IS_INTEGRAL
    D.Nanos(1.5)


def duration_ordering_mistakes():
    from peffect import duration as D

    # 223. DURATION_MATCH_PAIR_CALLBACKS_ARE_KEYWORD_ONLY
    D.match_pair(D.zero, D.zero, lambda s, t: 0, lambda s, t: 0, lambda s, t: 0)
    # 224. DURATION_MATCH_PAIR_NANOS_ARE_INTEGERS
    D.match_pair(
        D.zero,
        D.zero,
        on_millis=lambda s, t: 0,
        on_nanos=lambda s, t: s.hex(),
        on_infinity=lambda s, t: 0,
    )
    # 225. DURATION_MATCH_PAIR_INFINITY_GETS_DURATIONS
    D.match_pair(
        D.zero,
        D.zero,
        on_millis=lambda s, t: 0,
        on_nanos=lambda s, t: 0,
        on_infinity=lambda s, t: s + t,
    )
    # 226. DURATION_MATCH_PAIR_RESULT_KEEPS_EVERY_CHANNEL
    _only_bool: bool = D.match_pair(
        D.zero,
        D.zero,
        on_millis=lambda s, t: True,
        on_nanos=lambda s, t: "x",
        on_infinity=lambda s, t: True,
    )
    # 227. DURATION_ORDERING_TAKES_DURATIONS_NOT_INPUT
    D.is_less_than(D.zero, "1 second")
    # 228. DURATION_MIN_TAKES_DURATIONS_NOT_INPUT
    D.min(100, D.zero)
    # 229. DURATION_CLAMP_BOUNDS_ARE_KEYWORD_ONLY
    D.clamp(D.zero, D.zero, D.infinity)
    # 230. DURATION_BETWEEN_NEEDS_BOTH_BOUNDS
    D.between(D.zero, minimum=D.zero)


def duration_iso_mistakes():
    import peffect.duration as D
    from peffect.duration import Duration
    from peffect.option import Option

    ms = D.millis(1)
    # 231. PARTS_FIELD_IS_NOT_INT
    _days: int = D.parts(ms)["days"]
    # 232. PARTS_HAS_NO_EXTRA_FIELD
    _weeks = D.parts(ms)["weeks"]
    # 233. FORMAT_ISO_IS_AN_OPTION_NOT_STR
    _text: str = D.format_iso(ms)
    # 234. FROM_ISO_TAKES_STR_ONLY
    D.from_iso(123)
    # 235. FROM_ISO_IS_AN_OPTION_NOT_DURATION
    _d: Duration = D.from_iso("PT1S")
    _ok: Option[Duration] = D.from_iso("PT1S")


def duration_json_mistakes():
    from peffect import duration as D

    # 236. DURATION_TO_JSON_MILLIS_NEEDS_NARROWING
    j = D.to_json(D.millis(1))
    print(j["millis"])

    # 237. DURATION_TO_JSON_NANOS_IS_TEXT
    n = D.to_json(D.nanos(1))
    if n["_tag"] == "Nanos":
        _count: int = n["nanos"]

    # 238. DURATION_TO_JSON_TAKES_A_DURATION
    D.to_json(1000)


def duration_unit_mistakes():
    from peffect import duration as D

    # 239. DURATION_UNIT_REJECTS_OTHER_WORDS
    _bad_unit: D.Unit = "fortnight"

    def one_arg(x: int) -> int:
        return x

    # 240. DURATION_MATCH_INFINITY_TAKES_NO_ARGUMENT
    D.match(D.millis(1), on_millis=lambda m: m, on_nanos=lambda n: n, on_infinity=one_arg)


def context_getter_mistakes():
    from peffect import Context, Tag
    from peffect.context import get_option, get_or_else

    class Repo: ...

    class Users(Tag[Repo], key="probe/Users"): ...

    class UsersBinding(TagBinding[Repo, Users]): ...

    class Log(Tag[str], key="probe/Log"): ...

    class LogBinding(TagBinding[str, Log]): ...

    # 241. TAG_GET_EMPTY_CONTEXT
    Users.get(Context.empty())

    # 242. TAG_GET_WRONG_CONTEXT
    Users.get(LogBinding.context("x"))

    # 243. GET_OR_ELSE_CALLBACK_TAKES_NO_ARGUMENT
    def needs_arg(x: int) -> int:
        return x

    get_or_else(Context.empty(), Users, needs_arg)

    # 244. GET_OPTION_RESULT_IS_NOT_THE_SERVICE
    def wants_repo(r: Repo) -> None: ...

    wants_repo(get_option(UsersBinding.context(Repo()), Users))


def cause_exit_mistakes():
    from peffect import Cause, Exit, exit
    from peffect.result import is_success

    def render_int(value: int) -> str:
        return str(value)

    def get_cause() -> Cause[str]:
        return Cause.fail("bad")

    def get_outcome() -> Exit[int, str]:
        return exit.succeed(1)

    cause = get_cause()
    outcome = get_outcome()
    # 245. CAUSE_MAP_REQUIRES_ERROR_INPUT
    cause.map(render_int)
    # 246. EXIT_MAP_ERROR_REQUIRES_ERROR_INPUT
    exit.map_error(outcome, render_int)
    # 247. EXIT_MATCH_FAILURE_RECEIVES_CAUSE
    exit.match(outcome, on_success=render_int, on_failure=render_int)
    found = cause.find_defect()
    if is_success(found):
        # 248. DEFECT_IS_NOT_NECESSARILY_EXCEPTION
        _exception: BaseException = found.success
    if exit.is_success(outcome):
        # 249. EXIT_SUCCESS_HAS_NO_CAUSE
        _cause = outcome.cause
    else:
        # 250. EXIT_FAILURE_HAS_NO_VALUE
        _value = outcome.value


def context_scope_core_mistakes():
    from peffect import Context, Effect, Scope, Tag, run, succeed
    from peffect.context import context_with
    from peffect.scope import ScopeService, use_scope

    class Users(Tag[int], key="negative/capture/Users"): ...

    class Log(Tag[str], key="negative/capture/Log"): ...

    def invent(ctx: Context[Users]) -> Effect[int, Never, Never]:
        return succeed(Users.get(ctx))

    # 251. CONTEXT_CAPTURE_UNION_DOES_NOT_PROVE_BOTH
    def both(tag: type[Users] | type[Log]) -> Effect[Context[Users | Log], Never, Users | Log]:
        return tag.capture_context()

    # 252. USE_SCOPE_REQUIRES_CLOSEABLE
    def read_unowned(scope: ScopeService) -> None:
        use_scope(scope, Scope().use())

    # 253. CONTEXT_CAPTURE_REQUIRES_SERVICE
    async def missing_witness() -> None:
        await run(Users.capture_context())

    # 254. CONTEXT_WITH_DOES_NOT_INVENT_MEMBERSHIP
    context_with(invent)
    # 255. TAG_ADD_TO_REQUIRES_SERVICE_TYPE
    Users.add_to(Context.empty(), "wrong")


def exit_payload_mistakes():
    from peffect import exit

    # 256. EXIT_SUCCESS_VALUE_IS_READ_ONLY
    exit.void.value = None


def generic_context_membership_mistakes():
    from peffect import Context, Effect, Tag

    # 257. GENERIC_CAPTURE_DOES_NOT_PROVE_UNION_MEMBERSHIP
    def capture[T: Tag[int]](tag: type[T]) -> Effect[Context[T], Never, T]:
        return tag.capture_context()

    # 258. GENERIC_ADD_DOES_NOT_PROVE_UNION_MEMBERSHIP
    def add[T: Tag[int]](tag: type[T]) -> Context[T]:
        return tag.add_to(Context.empty(), 1)


def filtered_recovery_mistakes():
    from typetests.effect_composition import (
        Busy,
        CatchTagCase,
        NotFound,
        bool_predicate,
        busy,
        is_not_found,
        not_found,
        on_busy,
        on_not_found,
        source,
    )

    # 259. CATCH_CASE_REQUIRES_MATCHING_HANDLER
    CatchTagCase(NotFound, on_busy)
    # 260. CATCH_IF_GUARD_REQUIRES_MATCHING_HANDLER
    source().catch_if(is_not_found, on_busy)
    # 261. CATCH_IF_BOOL_DOES_NOT_NARROW
    source().catch_if(bool_predicate, on_not_found)
    # 262. CATCH_TAG_TUPLE_HANDLER_COVERS_ALL_CASES
    source().catch_tag((NotFound, Busy), on_not_found)
    # 263. CATCH_TAGS_FALLBACK_COVERS_SOURCE_ERROR
    source().catch_tags(not_found, busy, or_else=on_busy)


def fiber_core_mistakes():
    from peffect import Effect, Tag, run_exit, succeed
    from peffect.fiber import all as all_effects
    from peffect.fiber import for_each, run_callback

    class Users(Tag[int], key="negative/fiber/Users"): ...

    # 264. COLLECTION_RETAINS_SERVICE_REQUIREMENTS
    async def missing_service() -> None:
        await run_exit(all_effects([Users().use()]))

    # 265. COLLECTION_MODE_MUST_BE_SUPPORTED
    all_effects([succeed(1)], mode="validate")
    # 266. DISCARD_DOES_NOT_RETURN_VALUES
    _values: Effect[list[int], Never, Never] = for_each(
        [1],
        lambda value, _: succeed(value),
        discard=True,
    )
    # 267. CALLBACK_RUNNER_REQUIRES_PROVIDED_SERVICES
    run_callback(Users().use(), on_exit=lambda _: None)


def sync_runner_mistakes():
    from peffect import Tag, run_sync, run_sync_exit

    class Users(Tag[int], key="negative/sync/Users"): ...

    # 268. SYNC_RUNNER_REQUIRES_PROVIDED_SERVICES
    run_sync(Users().use())
    # 269. SYNC_EXIT_REQUIRES_PROVIDED_SERVICES
    run_sync_exit(Users().use())


def runtime_annotation_mistakes():
    from peffect import Exit, fn, fork_daemon, interrupt_as, run_callback_with, run_sync_exit_with

    class RuntimeCount(Tag[int], key="negative/RuntimeCount"): ...

    class RuntimeCountBinding(TagBinding[int, RuntimeCount]): ...

    class RuntimeLabel(Tag[str], key="negative/RuntimeLabel"): ...

    def observe_wrong(_: Exit[str, KeyError]) -> None:
        pass

    context = RuntimeCountBinding.context(4)
    effect = RuntimeCount().use()
    other = RuntimeLabel().use()
    # 270. CONTEXT_SYNC_RUNNER_NEEDS_ALL_SERVICES
    run_sync_exit_with(context)(other)
    # 271. CONTEXT_CALLBACK_RUNNER_PRESERVES_EXIT_TYPE
    run_callback_with(context)(effect, on_exit=observe_wrong)
    # 272. CURRIED_FORK_CALLBACK_PRESERVES_EXIT_TYPE
    fork_daemon(on_exit=observe_wrong)(effect)
    # 273. INTERRUPT_ANNOTATIONS_REQUIRE_CONTEXT
    interrupt_as(7, annotations={"not": "context"})

    @fn("traced")
    def traced(value: int):
        return effect.map(lambda count: value + count)

    # 274. TRACED_FUNCTION_PRESERVES_PARAMETERS
    traced("wrong")


class LeftIntTag(Tag[int], key="negative/binding-left"): ...


class RightIntTag(Tag[int], key="negative/binding-right"): ...


class LeftIntBinding(TagBinding[int, LeftIntTag]): ...


class RightIntBinding(TagBinding[int, RightIntTag]): ...


def forge_from_generic_tag[T: Tag[int]](tag: type[T]) -> Context[T]:
    # 275. GENERIC_TAG_CONTEXT_CLAIMS_MEMBERSHIP
    return tag.context(1)


def forge_from_union_tag(
    tag: type[LeftIntTag] | type[RightIntTag],
) -> Context[LeftIntTag | RightIntTag]:
    # 276. UNION_TAG_CONTEXT_CLAIMS_BOTH
    return tag.context(1)


def forge_from_widened_tag(tag: type[Tag[int]]) -> Context[LeftIntTag]:
    # 277. WIDENED_TAG_CONTEXT_CLAIMS_MEMBERSHIP
    return tag.context(1)


def generic_layer_requires_binding[T: Tag[int]](tag: type[T]) -> Layer[T]:
    # 278. GENERIC_RAW_TAG_CANNOT_BUILD_TYPED_LAYER
    return Layer.succeed(tag, 1)


def binding_does_not_widen(
    binding: type[LeftIntBinding] | type[RightIntBinding],
) -> Context[LeftIntTag | RightIntTag]:
    # 279. UNION_BINDINGS_CANNOT_CLAIM_BOTH
    return binding.context(1)


def cannot_instantiate_layer_from_union(
    binding: type[LeftIntBinding] | type[RightIntBinding],
) -> Layer[LeftIntTag | RightIntTag]:
    # 280. UNION_BINDINGS_CANNOT_BUILD_BOTH
    return Layer.effect(binding, succeed(1))


# 281. BINDING_IDENTITY_IS_INVARIANT
_both_binding: type[TagBinding[int, LeftIntTag | RightIntTag]] = LeftIntBinding
# 282. BINDING_SERVICE_IS_INVARIANT
_object_binding: type[TagBinding[object, LeftIntTag]] = LeftIntBinding
# 283. RAW_CONTEXT_CANNOT_DISCHARGE_ITS_TAG
peffect.run_sync(provide(LeftIntTag.context(1))(LeftIntTag().use()))
