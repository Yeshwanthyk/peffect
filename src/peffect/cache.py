"""Cache: a bounded, keyed memo of lookup Exits with same-key in-flight sharing.

    cache = yield from Cache[str, Metadata, NotFound].make(
        lookup=fetch_metadata, capacity=256, time_to_live="5 minutes"
    )
    metadata = yield from cache.get(document_id)   # one lookup per key, shared by all callers
    yield from cache.invalidate(document_id)

Pinned Effect v4 Cache.ts:198-231 (makeWith), :297-318 (make), :430-473 (get), :475-507
(EntryImpl.await), :509-533 (removeEntry, hasExpired, checkCapacity), :637-700 (getOption,
getSuccess), :811-835 (set), :932-1003 (has, invalidate), :1284-1385 (invalidateAll, size, keys).

Ported: make with a constant time_to_live (default infinite; zero keeps nothing), get, get_option,
get_success, has, set, invalidate, invalidate_all, size, keys. Successes and failures are cached
alike; interrupted lookups are not. Not ported: make_with (Exit/key-dependent TTL), refresh,
invalidate_when, values, entries, requireServicesAt "lookup", the Entry type and `map` field.

How one lookup generation is owned (upstream: Cache.ts:430-507, forkUnsafe + addObserver):

1. ``get`` builds ``lookup(key)`` first, so a raising lookup is a defect and caches nothing.
2. In one synchronous step, under a mask, it publishes a pending ``_Entry`` and counts the
   caller as its first waiter. Concurrent callers of the key now join that entry.
3. It forks the lookup as a daemon with ``fork_daemon(..., on_exit=commit)``. The observer is
   registered before the child starts, so it runs exactly once, when the child publishes:
   after the child's own supervised children end, even if the child ends synchronously or is
   interrupted before a queued start. ``commit`` stores the Exit, starts the TTL from the
   creator's Clock at that instant (or removes the entry: interrupted, zero TTL), drops every
   reference to the fiber, then wakes the waiters. Capacity is enforced after the fork
   returns, so a synchronous result that is not kept never evicts an older key.
4. Each waiter waits, interruptibly, for that commit.
5. A waiter that leaves (any exit) uncounts itself. The last one to leave an uncommitted entry
   detaches it from the map, then interrupts the lookup and waits for its finalizers, so a new
   caller starts a fresh generation instead of joining an abandoned one.

Removal always checks entry identity, so a stale generation can't delete or overwrite a newer one.

Limits, beyond the unported API:
- TTL is read from the Clock the creating ``get`` saw; upstream reads the creating fiber's Clock
  when the lookup exits. They differ only if that fiber changes its Clock in between.
- The pending entry is in the map while a synchronous lookup runs, so a same-key ``get`` from
  another fiber woken by that lookup joins it; upstream inserts after the fork and would look
  up again.
- ``get`` of a key from inside that key's own lookup (or a fiber it supervises) dies with
  RuntimeError instead of waiting on itself. A cycle through daemon fibers is not detected.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Never, final

from .clock import Clock, ClockService
from .core import (
    Effect,
    Exit,
    Failure,
    Success,
    WithFiber,
    die,
    exit_,
    on_exit,
    succeed,
    suspend,
    sync,
    uninterruptible_mask,
    update_context,
)
from .deferred import Deferred
from .duration import Duration, Input, from_input_unsafe, infinity, is_finite, is_zero, to_millis
from .fiber import Fiber, fork_daemon
from .option import Option, Some

type _AnyFiber = Fiber[Any, Any]
type _Restore = Callable[[Effect[Any, Any, Any]], Effect[Any, Any, Any]]


@final
class _Entry[A, E]:
    """One lookup generation. Pending while ``exit`` is None; then only exit/expires_at remain.

    ``done`` wakes the waiters at commit; ``fiber`` and ``clock`` are dropped then."""

    __slots__ = ("awaiters", "clock", "done", "exit", "expires_at", "fiber")

    def __init__(self, clock: ClockService | None, exit_: Exit[A, E] | None = None) -> None:
        self.awaiters = 0
        self.clock = clock
        self.exit = exit_
        self.expires_at: float | None = None
        self.fiber: Fiber[A, E] | None = None
        self.done = Deferred[A, E].make_unsafe()

    def attach(self, fiber: Fiber[A, E]) -> None:
        """Record the lookup fiber unless its Exit is already committed (no re-retention)."""
        if self.exit is None and self.fiber is None:
            self.fiber = fiber


def _is_interrupted(exit_: Exit[Any, Any]) -> bool:
    return isinstance(exit_, Failure) and exit_.cause.is_interrupted


def _supervised_by(fiber: _AnyFiber | None, ancestor: _AnyFiber) -> bool:
    while fiber is not None:
        if fiber is ancestor:
            return True
        fiber = fiber.parent
    return False


@final
class Cache[K, A, E = Never]:
    """Keys are compared by ``==``/``hash``, as dict keys. K, A and E are invariant: the cache
    both stores and returns them. Build one with ``Cache.make``."""

    __slots__ = ("_lookup", "_map", "_ttl", "capacity")

    def __init__(
        self,
        lookup: Callable[[K], Effect[A, E, Any]],
        capacity: float,
        ttl: Duration,
        token: object,
    ) -> None:
        if token is not _TOKEN:
            raise TypeError("build a Cache with Cache.make")
        self._lookup = lookup  # R is provided from the construction context (make)
        self._map: dict[K, _Entry[A, E]] = {}
        self._ttl = ttl
        self.capacity = capacity

    @classmethod
    def make[R](
        cls,
        *,
        lookup: Callable[[K], Effect[A, E, R]],
        capacity: float,
        time_to_live: Input | None = None,
    ) -> Effect[Cache[K, A, E], Never, R]:
        """A cache whose lookups see the services present here, under the calling fiber's own
        (the caller's win), so R is required now, not at ``get`` (Cache.ts:198-231).
        Parametrize for lambdas: ``Cache[str, int].make(lookup=lambda key: ...)``.
        ``capacity`` may be ``math.inf``. ``time_to_live`` is decoded now; an invalid one raises
        ValueError. A zero TTL keeps nothing; the default keeps entries until evicted."""
        ttl = infinity if time_to_live is None else from_input_unsafe(time_to_live)

        def build(fiber: _AnyFiber) -> Effect[Cache[K, A, E], Never, R]:
            captured = fiber.context

            def run_lookup(key: K) -> Effect[A, E, R]:
                return update_context(lookup(key), lambda current: {**captured, **current})

            return succeed(Cache[K, A, E](run_lookup, capacity, ttl, _TOKEN))

        return WithFiber(build)

    # -- reading -------------------------------------------------------------------------------

    def _live(self, key: K, clock: ClockService, touch: bool) -> _Entry[A, E] | None:
        """The entry for key, dropping it if expired, and moving it to the LRU end on a read."""
        entry = self._map.get(key)
        if entry is None:
            return None
        if entry.expires_at is not None and clock.current_time_millis_unsafe() >= entry.expires_at:
            del self._map[key]
            return None
        if touch:
            del self._map[key]  # reinsert under the caller's key object, so an equal old key
            self._map[key] = entry  # is not retained (Cache.test.ts:8)
        return entry

    def get(self, key: K) -> Effect[A, E, Never]:
        """The cached Exit for key, joining a lookup in flight, or else a new lookup. Concurrent
        gets of one key run one lookup; interrupting all of them interrupts it (Cache.ts:430)."""

        def go(clock: ClockService, fiber: _AnyFiber, restore: _Restore) -> Effect[A, E, Never]:
            entry = self._live(key, clock, touch=True)
            if entry is not None:
                if entry.exit is not None:
                    return entry.exit
                return self._join(key, entry, fiber, restore)
            lookup = self._lookup(key)  # build first: a raise here is a defect, nothing published
            return self._start(key, lookup, clock, restore)

        return _owning(go)

    def get_option(self, key: K) -> Effect[Option[A], E, Never]:
        """``Some(value)`` if key is cached or in flight (waiting for it), None if absent or
        expired; never starts a lookup. A cached failure fails (Cache.ts:637-660)."""

        def go(
            clock: ClockService, fiber: _AnyFiber, restore: _Restore
        ) -> Effect[Option[A], E, Never]:
            entry = self._live(key, clock, touch=True)
            if entry is None:
                return succeed(None)
            if entry.exit is not None:
                return entry.exit.map(Some)
            return self._join(key, entry, fiber, restore).map(Some)

        return _owning(go)

    def get_success(self, key: K) -> Effect[Option[A], Never, Never]:
        """``Some(value)`` only for a stored success; never waits (Cache.ts:685-700)."""

        def go(clock: ClockService) -> Option[A]:
            entry = self._live(key, clock, touch=True)
            if entry is not None and isinstance(entry.exit, Success):
                return Some(entry.exit.value)
            return None

        return Clock().use().map(go)

    def has(self, key: K) -> Effect[bool, Never, Never]:
        """Whether key has a live entry, pending or stored. Does not touch LRU order."""
        return Clock().use().map(lambda clock: self._live(key, clock, touch=False) is not None)

    def size(self) -> Effect[int, Never, Never]:
        """Entries in the map, including expired ones not yet pruned (Cache.ts:1331)."""
        return sync(lambda: len(self._map))

    def keys(self) -> Effect[list[K], Never, Never]:
        """Keys of unexpired entries in LRU order, pruning expired ones (Cache.ts:1367-1385)."""

        def go(clock: ClockService) -> list[K]:
            now = clock.current_time_millis_unsafe()
            live: list[K] = []
            for key, entry in list(self._map.items()):
                if entry.expires_at is None or entry.expires_at > now:
                    live.append(key)
                else:
                    del self._map[key]
            return live

        return Clock().use().map(go)

    # -- writing -------------------------------------------------------------------------------

    def set(self, key: K, value: A) -> Effect[None, Never, Never]:
        """Store a success for key, replacing any entry (an in-flight lookup keeps running for its
        waiters but can no longer replace this one). Keeps key's LRU position (Cache.ts:811-835)."""

        def go(clock: ClockService) -> None:
            entry: _Entry[A, E] = _Entry(None, Success(value))
            if is_zero(self._ttl):
                self._map.pop(key, None)
                return
            entry.expires_at = self._expiry(clock)
            self._map[key] = entry
            self._evict()

        return Clock().use().map(go)

    def invalidate(self, key: K) -> Effect[None, Never, Never]:
        """Forget key. A lookup in flight keeps running for its waiters, uncached."""
        return sync(lambda: self._detach_key(key))

    def invalidate_all(self) -> Effect[None, Never, Never]:
        return sync(self._map.clear)

    # -- one generation ------------------------------------------------------------------------

    def _start(
        self, key: K, lookup: Effect[A, E, Any], clock: ClockService, restore: _Restore
    ) -> Effect[A, E, Never]:
        """Publish a pending entry with the caller as its first waiter, and return the guarded
        fork-and-wait. Runs inside `_owning`'s callback: nothing between the miss and the
        publish, and nothing after it raises before `depart` is installed (the fork is built in
        `suspend`, so a raising fork is a Failure that `started` handles)."""
        entry: _Entry[A, E] = _Entry(clock)
        self._map[key] = entry
        entry.awaiters = 1

        def commit(lookup_exit: Exit[A, E]) -> None:
            self._commit(key, entry, lookup_exit, keep=True)

        def child(fiber: Fiber[A, E]) -> Effect[A, E, Any]:
            entry.attach(fiber)
            return lookup

        def fork_lookup() -> Effect[Fiber[A, E], Never, Never]:
            return fork_daemon(WithFiber(child), start_immediately=True, on_exit=commit)

        def started(forked: Exit[Fiber[A, E], Never]) -> Effect[A, E, Never]:
            if isinstance(forked, Failure):  # no child exists: fail every waiter, cache nothing
                self._commit(key, entry, forked, keep=False)
                return forked
            entry.attach(forked.value)
            self._evict()
            return self._wait(entry, restore)

        forking = exit_(suspend(fork_lookup)).flat_map(started)
        return forking.pipe(on_exit(lambda _: self._depart(key, entry)))

    def _join(
        self, key: K, entry: _Entry[A, E], fiber: _AnyFiber, restore: _Restore
    ) -> Effect[A, E, Never]:
        """Count the caller as a waiter of a pending entry, in the same callback that found it."""
        lookup = entry.fiber
        if lookup is not None and _supervised_by(fiber, lookup):
            return die(RuntimeError(f"Cache lookup for {key!r} waits on itself"))
        entry.awaiters += 1
        return self._wait(entry, restore).pipe(on_exit(lambda _: self._depart(key, entry)))

    def _wait(self, entry: _Entry[A, E], restore: _Restore) -> Effect[A, E, Never]:
        """Interruptibly wait for the commit."""
        if entry.exit is not None:  # committed while this waiter was being set up
            return entry.exit
        waiting: Effect[A, E, Never] = restore(entry.done.await_())
        return waiting

    def _commit(self, key: K, entry: _Entry[A, E], lookup_exit: Exit[A, E], keep: bool) -> None:
        """Store the Exit once, at the lookup fiber's publication, then wake the waiters.

        If reading the expiry raises (a custom Clock), the entry is detached uncached and the
        waiters still get `lookup_exit`; the raise then reaches the fiber observer's handler."""
        if entry.exit is not None:
            return
        clock, done = entry.clock, entry.done
        assert clock is not None, "a pending entry has the creator's Clock"
        entry.exit = lookup_exit
        entry.fiber = entry.clock = None
        cacheable = keep and not _is_interrupted(lookup_exit) and not is_zero(self._ttl)
        keep = False  # until the expiry is stamped: a raising Clock leaves the entry uncached
        try:
            if cacheable:
                entry.expires_at = self._expiry(clock)
            keep = cacheable
        finally:
            if not keep:
                self._remove(key, entry)
            done.done_unsafe(lookup_exit)

    def _depart(self, key: K, entry: _Entry[A, E]) -> Effect[None, Never, Never]:
        """Uncount a waiter. The last one out of an unfinished lookup detaches, then interrupts."""
        entry.awaiters -= 1
        lookup = entry.fiber
        if entry.awaiters > 0 or entry.exit is not None or lookup is None:
            return succeed(None)
        self._remove(key, entry)
        return lookup.interrupt()

    # -- map bookkeeping -----------------------------------------------------------------------

    def _expiry(self, clock: ClockService) -> float | None:
        if not is_finite(self._ttl):
            return None
        return clock.current_time_millis_unsafe() + to_millis(self._ttl)

    def _remove(self, key: K, entry: _Entry[A, E]) -> None:
        if self._map.get(key) is entry:
            del self._map[key]

    def _detach_key(self, key: K) -> None:
        self._map.pop(key, None)

    def _evict(self) -> None:
        """Drop least recently used entries beyond capacity; pending ones keep their waiters."""
        excess = len(self._map) - self.capacity
        if excess <= 0:
            return
        stale = list(self._map)[: int(excess)]
        for key in stale:
            del self._map[key]


def _owning[X, E](
    go: Callable[[ClockService, _AnyFiber, _Restore], Effect[X, E, Never]],
) -> Effect[X, E, Never]:
    """Run ``go`` masked, with the caller's Clock and fiber. Its synchronous callback decides
    hit, join or publish and counts the waiter; masking makes that count and its cleanup one
    ownership step (Cache.ts:477-497 does it with onExitUnsafe in the same evaluation)."""
    return uninterruptible_mask(
        lambda restore: (
            Clock().use().flat_map(lambda clock: WithFiber(lambda fiber: go(clock, fiber, restore)))
        )
    )


_TOKEN = object()

__all__ = ["Cache"]
