"""Fiber: one running effect. Owns the stack, the interrupt state, and the children it forked.

The run loop is `evaluate`: evaluate a node, get the next node, repeat. It stops when a node
returns None, which means one of three things: the fiber parked on an Async, it queued its next
step on its dispatcher (YieldNow or the op budget), or it finished. Resuming a park, interrupting a
fiber that is not running, and starting a root all call `evaluate` at once, inside the caller.
Effect v4: internal/effect.ts:567-803 (FiberImpl), Scheduler.ts (MixedScheduler).
"""

from __future__ import annotations

import asyncio
import contextvars
import itertools
import logging
import math
import sys
from builtins import all as _all
from collections.abc import Callable, Iterable, Iterator, Mapping
from operator import itemgetter
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    Generic,
    Literal,
    Never,
    Protocol,
    TypeVar,
    cast,
    final,
    overload,
)
from weakref import WeakKeyDictionary, WeakSet

import peffect.result as _result
from peffect.cause import Cause, Interrupt
from peffect.core import (
    ANY,
    EMPTY_CONTEXT,
    ERR,
    OK,
    STACK_FRAME_KEY,
    UNIT,
    AnyEffect,
    Async,
    ContextMap,
    Effect,
    Exit,
    Failure,
    Frame,
    OnExit,
    Park,
    Resume,
    Success,
    Suspend,
    Sync,
    Then,
    WithFiber,
    append_interrupts,
)

if TYPE_CHECKING:
    from peffect.context import Context

A_co = TypeVar("A_co", covariant=True)
E_co = TypeVar("E_co", covariant=True)

_ids = itertools.count(1)
_wake_depth: WeakKeyDictionary[asyncio.AbstractEventLoop, int] = WeakKeyDictionary()
_MAX_WAKE_DEPTH = 24

type Observer = Callable[[Exit[Any, Any]], None]
type Task = Callable[[], None]

# The References live in scheduler.py; the kernel reads their keys (Scheduler.ts:82, :294, :321).
_SCHEDULER_KEY = "effect/Scheduler"
_MAX_OPS_KEY = "effect/Scheduler/MaxOpsBeforeYield"
_PREVENT_YIELD_KEY = "effect/Scheduler/PreventSchedulerYield"
_MAX_OPS_DEFAULT = 2048
_MAX_INLINE_STEPS: Final = 32  # maxInlineSteps, internal/effect.ts:841


# ================================================================================================
# Scheduler (Effect v4 Scheduler.ts)
# ================================================================================================


class SchedulerDispatcher(Protocol):
    """Runs queued tasks later, lowest priority first, FIFO within one (Scheduler.ts:60-63)."""

    def schedule_task(self, task: Task, priority: int) -> None: ...
    def flush(self) -> None: ...


class SchedulerService(Protocol):
    """What the Scheduler Reference provides (Scheduler.ts:33-48). ``should_yield`` is asked
    once per op unless PreventSchedulerYield is set; each fiber makes one dispatcher, lazily."""

    @property
    def execution_mode(self) -> Literal["sync", "async"]: ...
    def should_yield(self, fiber: Fiber[Any, Any]) -> bool: ...
    def make_dispatcher(self) -> SchedulerDispatcher: ...


def _call_soon(task: Task) -> Task:
    return asyncio.get_running_loop().call_soon(task).cancel


type _Buckets = list[tuple[int, list[Task]]]


def _queue_task(buckets: _Buckets, task: Task, priority: int) -> None:
    index = next((i for i, (p, _) in enumerate(buckets) if p > priority), len(buckets))
    if index and buckets[index - 1][0] == priority:
        buckets[index - 1][1].append(task)
    else:
        buckets.insert(index, (priority, [task]))


def _run_tasks(buckets: _Buckets) -> None:
    fatal: BaseException | None = None
    for _, tasks in buckets:
        for task in tasks:
            try:
                task()
            except BaseException as error:
                reported = _report_task_error(error)
                if fatal is None:
                    fatal = reported
    if fatal is not None:
        raise fatal


class _OwnedStart:
    """A start belongs to the new fiber even while queued on its spawner's dispatcher."""

    __slots__ = ("owner", "task")

    def __init__(self, owner: int, task: Task) -> None:
        self.owner = owner
        self.task: Task | None = task

    def __call__(self) -> None:
        task = self.task
        if task is not None:
            task()


_sync_batch_order = itertools.count()


class _SyncBatch:
    """Work queued outside asyncio by one built-in sync-runner dispatcher."""

    __slots__ = ("buckets", "order")

    def __init__(self) -> None:
        self.order = next(_sync_batch_order)
        self.buckets: _Buckets = []

    def take(self, owners: set[int], dispatcher_owner: int | None) -> _Buckets:
        taken: _Buckets = []
        kept: _Buckets = []
        for priority, tasks in self.buckets:
            selected: list[Task] = []
            remaining: list[Task] = []
            for task in tasks:
                if isinstance(task, _OwnedStart) and task.task is None:
                    continue
                owner = task.owner if isinstance(task, _OwnedStart) else dispatcher_owner
                (selected if owner in owners else remaining).append(task)
            if selected:
                taken.append((priority, selected))
            if remaining:
                kept.append((priority, remaining))
        self.buckets = kept
        return taken


@final
class MixedScheduler:
    """The default scheduler: yield after MaxOpsBeforeYield ops, run each dispatcher's queue as
    one batch on the next loop turn (Scheduler.ts:176-215). ``set_immediate(f)`` arms a batch and
    returns its canceller. Platform adaptation: asyncio has no microtask queue, so "sync" mode
    also arms with ``loop.call_soon``; the mode is only reported."""

    __slots__ = ("_hold_outside_loop", "execution_mode", "set_immediate")

    def __init__(
        self,
        execution_mode: Literal["sync", "async"] = "async",
        set_immediate: Callable[[Task], Task] | None = None,
        *,
        _hold_outside_loop: bool = False,
    ) -> None:
        self.execution_mode: Literal["sync", "async"] = execution_mode
        self.set_immediate = set_immediate or _call_soon
        self._hold_outside_loop = _hold_outside_loop

    def should_yield(self, fiber: Fiber[Any, Any]) -> bool:
        return fiber.current_op_count >= fiber.context.get(_MAX_OPS_KEY, _MAX_OPS_DEFAULT)

    def make_dispatcher(self) -> SchedulerDispatcher:
        return _MixedDispatcher(self.set_immediate, self._hold_outside_loop)


@final
class _MixedDispatcher:
    """MixedSchedulerDispatcher (Scheduler.ts:119-145, :217-271): priority buckets, one armed
    batch at a time. A task scheduled while a batch runs waits for the next batch."""

    __slots__ = ("_buckets", "_ready", "_running", "_set_immediate", "held", "owner")

    def __init__(self, set_immediate: Callable[[Task], Task], hold_outside_loop: bool) -> None:
        self._buckets: _Buckets = []
        self._running: Task | None = None
        self._set_immediate = set_immediate
        self.held: _SyncBatch | None = None
        self.owner: int | None = None
        self._ready: WeakKeyDictionary[asyncio.AbstractEventLoop, _MixedDispatcher] | None = (
            WeakKeyDictionary() if hold_outside_loop else None
        )

    @property
    def hold_outside_loop(self) -> bool:
        return self._ready is not None

    def schedule_task(self, task: Task, priority: int) -> None:
        if self._ready is None:
            _queue_task(self._buckets, task, priority)
            self._arm()
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            if self.held is None:
                self.held = _SyncBatch()
            _queue_task(self.held.buckets, task, priority)
            return
        self._ready_on(loop).schedule_task(task, priority)

    def _ready_on(self, loop: asyncio.AbstractEventLoop) -> _MixedDispatcher:
        # Each loop shares one flushable queue for adopted and newly scheduled work.
        ready = self._ready
        assert ready is not None
        queue = ready.get(loop)
        if queue is None:
            queue = ready[loop] = _MixedDispatcher(self._set_immediate, False)
        return queue

    def adopt_sync_tasks(self, loop: asyncio.AbstractEventLoop, owners: set[int]) -> None:
        held = self.held
        if held is None:
            return
        taken = held.take(owners, self.owner)
        if not held.buckets:
            self.held = None
        if taken:
            queue = self._ready_on(loop)
            queue._buckets = sorted(queue._buckets + taken, key=itemgetter(0))
            queue._arm()

    def _arm(self) -> None:
        if self._running is None:
            self._running = self._set_immediate(self._after_scheduled)

    def _after_scheduled(self) -> None:
        self._running = None
        self._drain()

    def _drain(self) -> None:
        buckets, self._buckets = self._buckets, []
        _run_tasks(buckets)

    def flush(self) -> None:
        ready = self._ready
        if ready is None:
            self._flush_ready()
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # The initial synchronous runner can drive work before any loop adopts it.
            while self.held is not None:
                held, self.held = self.held, None
                _run_tasks(held.buckets)
            return
        queue = ready.get(loop)
        if queue is not None:
            queue._flush_ready()

    def _flush_ready(self) -> None:
        while self._buckets:
            if self._running is not None:
                self._running()
                self._running = None
            self._drain()


def _report_task_error(error: BaseException) -> BaseException | None:
    if not isinstance(error, Exception):
        return error
    try:
        asyncio.get_running_loop().call_exception_handler(
            {"message": "peffect dispatcher task failed", "exception": error}
        )
    except BaseException as reporting_error:
        return reporting_error
    return None


DEFAULT_SCHEDULER: Final[SchedulerService] = MixedScheduler()
"""The Scheduler Reference's default (scheduler.py returns this one), shared by every fiber
that has none provided, as upstream caches one default per Reference (Context.ts:1091-1096)."""


def with_dispatcher[A, E, R](
    f: Callable[[SchedulerDispatcher], Effect[A, E, R]],
) -> Effect[A, E, R]:
    """Run ``f`` with the executing fiber's dispatcher: the one its yields and scheduled forks
    use (internal/effect.ts:567-570), so work queued on it is ordered with theirs."""
    return WithFiber(lambda fiber: f(fiber.current_dispatcher))


@final
class Fiber(Generic[A_co, E_co]):
    __slots__ = (
        "__weakref__",  # runtimes track fibers in WeakSets (ManagedRuntime.ts:338-339)
        "_ask_scheduler",
        "_auto_yielded",
        "_context",
        "_deferred",
        "_dispatcher",
        "_ending",
        "_exit",
        "_fatal",
        "_loop",
        "_loop_dependents",
        "_observers",
        "_parent",
        "_parked",
        "_python_context",
        "_scheduler",
        "_startup",
        "_yield_at",
        "children",
        "current_op_count",
        "id",
        "interrupted",
        "interruptible",
        "running",
        "stack",
    )

    def __init__(self, context: ContextMap, parent: Fiber[Any, Any] | None = None) -> None:
        self.id = next(_ids)
        self.stack: list[Frame] = []
        self.interruptible = True
        self.interrupted: Cause[Never] | None = None
        self.running = False
        self.children: set[Fiber[Any, Any]] = set()
        self.current_op_count = 0  # ops in this slice, read by should_yield (Fiber.ts:77)
        self._parent = parent
        self._ending: Exit[Any, Any] | None = None  # body exit, kept while children finish
        self._deferred = False  # an interrupt arrived while running; deliver at the next step
        self._parked: Park | None = None  # the Async or queued step a wake must claim first
        self._exit: Exit[Any, Any] | None = None
        self._python_context = contextvars.copy_context()
        try:
            self._loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None
        self._loop_dependents: WeakSet[Fiber[Any, Any]] | None = None
        self._fatal: BaseException | None = None
        self._observers: list[Observer] = []
        self._auto_yielded = False  # this slice resumes a budget yield: run one op unchecked
        self._dispatcher: SchedulerDispatcher | None = None
        self._startup: tuple[_MixedDispatcher, _OwnedStart] | None = None
        self._scheduler: SchedulerService | None = None
        self._context = context
        self._read_scheduler()

    def __repr__(self) -> str:
        return f"Fiber#{self.id}"

    @property
    def context(self) -> ContextMap:
        """The services this fiber sees. Read-only: change it with update_context.

        A completed peffect handle retains its context. Effect v4 clears it on publication.
        """
        return self._context

    def swap_context(self, context: ContextMap) -> ContextMap:
        """Kernel only (update_context, RestoreContext): install ``context``, return the old one."""
        old, self._context = self._context, context
        self._read_scheduler()
        return old

    def _read_scheduler(self) -> None:
        """setContext's cache (internal/effect.ts:794-828): a new scheduler drops the dispatcher,
        so the next dispatch makes one from it."""
        ctx = self._context
        scheduler: SchedulerService = ctx.get(_SCHEDULER_KEY, DEFAULT_SCHEDULER)
        if scheduler is not self._scheduler:
            self._dispatcher = None
            self._scheduler = scheduler
        # One compare per op: the loop asks only once current_op_count reaches _yield_at.
        # PreventSchedulerYield never asks; MixedScheduler's answer is that compare itself.
        self._ask_scheduler = False
        if ctx.get(_PREVENT_YIELD_KEY, False):
            self._yield_at = sys.maxsize
        elif type(scheduler) is MixedScheduler:
            self._yield_at: int = ctx.get(_MAX_OPS_KEY, _MAX_OPS_DEFAULT)
        else:
            self._yield_at, self._ask_scheduler = 0, True

    @property
    def current_dispatcher(self) -> SchedulerDispatcher:
        """Made on first use and kept until the scheduler changes (internal/effect.ts:567-570)."""
        if self._dispatcher is None:
            assert self._scheduler is not None
            dispatcher = self._scheduler.make_dispatcher()
            if isinstance(dispatcher, _MixedDispatcher):
                dispatcher.owner = self.id
            self._dispatcher = dispatcher
        return self._dispatcher

    # -- the run loop ------------------------------------------------------------------------------

    def evaluate(self, eff: AnyEffect) -> None:
        """Kernel only: run this fiber from ``eff`` until it parks, queues a step, or ends.
        Called by the starter, a resume, a queued step, or an interrupt; a no-op once exited.
        Effect v4: evaluate and runLoop, internal/effect.ts:615-728."""
        if self._exit is not None:
            return
        loop = self._loop
        if loop is None:
            try:
                loop = self._loop = asyncio.get_running_loop()
            except RuntimeError:
                pass
        depth = _wake_depth.get(loop, 0) if loop is not None else 0
        if loop is not None and depth >= _MAX_WAKE_DEPTH:
            park = Park()
            self._parked = park

            def step() -> None:
                if park.done:
                    return
                park.done = True
                self.evaluate(eff)

            loop.call_soon(step)
            return
        if loop is not None:
            _wake_depth[loop] = depth + 1
        try:
            self._python_context.run(self._drive, eff)
        finally:
            if loop is not None:
                _wake_depth[loop] = depth
        # The previous drive's Context must be exited before a tail interrupt enters it.
        if self._deferred and self.interruptible and self._parked is not None:
            self._interrupt_now()
        if self._exit is not None and self._fatal is not None:
            fatal, self._fatal = self._fatal, None
            raise fatal

    def _drive(self, eff: AnyEffect) -> None:
        self._parked = None
        was_running, self.running = self.running, True
        resuming, self._auto_yielded = self._auto_yielded, False
        yielding = False  # a budget yield was tried this slice; don't retry if dispatch failed
        self.current_op_count = 1 if resuming else 0  # the resumption counts as the op it replaces
        cur: AnyEffect | None = eff
        try:
            while cur is not None:
                self._record_fatal(cur)
                if self._deferred and self.interruptible:
                    cur = Failure(self.take_interrupt())
                ops = self.current_op_count = self.current_op_count + 1
                try:
                    if self._must_yield(ops, resuming, yielding):
                        yielding = True
                        self.yield_now(cur, automatic=True)
                        break
                    resuming = False
                    cur = cur._eval(self)  # pyright: ignore[reportPrivateUsage]
                except BaseException as error:
                    cur = self._failure_for_exception(error)
        finally:
            self.running = was_running

    def _must_yield(self, ops: int, resuming: bool, yielding: bool) -> bool:
        return (
            ops >= self._yield_at
            and not resuming
            and not yielding
            and (not self._ask_scheduler or self._should_yield())
        )

    def _record_fatal(self, cur: AnyEffect) -> None:
        if isinstance(cur, Failure):
            for defect in cur.cause.defects:
                if isinstance(defect, (KeyboardInterrupt, SystemExit)):
                    self._fatal = defect

    def _failure_for_exception(self, error: BaseException) -> Failure[Any]:
        if isinstance(error, asyncio.CancelledError):
            return Failure(Cause.interrupt())
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            self._fatal = error
        return Failure(Cause.die(error))

    def _should_yield(self) -> bool:
        assert self._scheduler is not None
        return self._scheduler.should_yield(self)

    def succeed_with(self, value: Any) -> AnyEffect | None:
        """Kernel only: a continuation's value goes on to the next continuation without a loop
        top. Each hop counts as an operation, and every 32nd returns ``Success`` to the loop
        instead, which bounds the nesting (succeedWith, internal/effect.ts:762-768)."""
        ops = self.current_op_count = self.current_op_count + 1
        if ops % _MAX_INLINE_STEPS == 0:
            return Success(value)
        return self.continue_with(value)

    def continue_with(self, value: Any) -> AnyEffect | None:
        """Kernel only: pass a value produced in this operation to the next continuation, or
        deliver a deferred interrupt instead (getCont, internal/effect.ts:737-743). Not counted:
        Sync calls it directly, as upstream (:1033-1042)."""
        if self._deferred and self.interruptible:
            return Failure(self.take_interrupt())
        k = self._pop(ok=True)
        return k.on_ok(value, self) if k is not None else self._done(Success(value))

    def _pop(self, ok: bool) -> Frame | None:
        """Pop to the next frame that handles this outcome; on_any runs on every frame popped."""
        want = OK if ok else ERR
        stack = self.stack
        while stack:
            frame = stack.pop()
            if frame.kind & ANY and (eff := frame.on_any(self, ok)) is not None:
                return Then(eff)
            if frame.kind & want:
                return frame
        return None

    def yield_now(self, eff: AnyEffect, priority: int = 0, automatic: bool = False) -> None:
        """Kernel only: queue ``eff`` as this fiber's next step on its dispatcher, then park on
        the queued step. An interrupt that claims the park first runs at once and the step is
        dropped (internal/effect.ts:773-781). A raising dispatcher parks nothing."""
        park = Park()

        def step() -> None:
            if park.done:
                return
            park.done = True
            self._auto_yielded = automatic
            self.evaluate(eff)

        self.current_dispatcher.schedule_task(step, priority)
        self._parked = park

    def _park(self, park: Park) -> None:
        self._parked = park

    def loop_is_unbound(self) -> bool:
        return self._loop is None

    def bind_current_loop(self) -> None:
        """Bind the live work started by a sync invocation to its caller's loop."""
        loop = asyncio.get_running_loop()
        pending: list[Fiber[Any, Any]] = [self]
        live: set[Fiber[Any, Any]] = set()
        while pending:
            fiber = pending.pop()
            if fiber in live or fiber._exit is not None:
                continue
            if fiber._loop is not None and fiber._loop is not loop:
                raise RuntimeError("Fiber is owned by another asyncio loop")
            live.add(fiber)
            pending.extend(fiber.children)
            if fiber._loop_dependents is not None:
                pending.extend(fiber._loop_dependents)

        # Validate the whole graph before publishing any ownership or scheduling any work.
        for fiber in live:
            fiber._loop = loop
            fiber._loop_dependents = None
        owners = {fiber.id for fiber in live}
        held = {item for fiber in live for item in fiber._sync_dispatchers()}
        for _, dispatcher in sorted(held, key=lambda item: item[0]):
            dispatcher.adopt_sync_tasks(loop, owners)

    def _sync_dispatchers(self) -> Iterator[tuple[int, _MixedDispatcher]]:
        # A queued fork starts on the spawner's dispatcher, before its own exists.
        startup = self._startup[0] if self._startup is not None else None
        for dispatcher in (startup, self._dispatcher):
            if isinstance(dispatcher, _MixedDispatcher) and dispatcher.held is not None:
                yield dispatcher.held.order, dispatcher

    def schedule_start(self, dispatcher: SchedulerDispatcher, eff: AnyEffect) -> None:
        def start() -> None:
            self._startup = None
            self.evaluate(eff)

        if isinstance(dispatcher, _MixedDispatcher) and dispatcher.hold_outside_loop:
            queued = _OwnedStart(self.id, start)
            self._startup = dispatcher, queued
            dispatcher.schedule_task(queued, 0)
        else:
            dispatcher.schedule_task(start, 0)

    def flush_dispatcher(self) -> None:
        """Flush queued work without constructing a dispatcher for a parked fiber."""
        if self._dispatcher is not None:
            self._dispatcher.flush()

    def add_loop_dependent(self, fiber: Fiber[Any, Any]) -> None:
        """Track detached work for loop handoff without changing its lifetime owner."""
        if fiber.exit is None and (self._loop is None or fiber._loop is not self._loop):
            if self._loop_dependents is None:
                self._loop_dependents = WeakSet()
            self._loop_dependents.add(fiber)

    def resume_async(self, park: Park, eff: AnyEffect) -> None:
        """Marshal to the owning loop before claiming the registration's Park."""
        owner = self._loop
        if owner is not None:
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is not owner:
                owner.call_soon_threadsafe(self.resume_async, park, eff)
                return
        if park.done:
            return
        park.done = True
        if park.registering:
            park.sync = eff
        else:
            self.evaluate(eff)

    # -- interruption ------------------------------------------------------------------------------

    def interrupt_unsafe(
        self, by: int | None = None, annotations: Context[Never] | None = None
    ) -> None:
        """Ask the fiber to stop. If it is interruptible and not running (parked, queued, or not
        started yet), the interrupt runs now, before this returns (internal/effect.ts:590-611);
        use `interrupt()` to also wait for a running or masked fiber."""
        if self._exit is not None:
            return
        cause = self.annotate_failure(Cause.interrupt(by))
        if annotations is not None:
            cause = cause.annotate(annotations)
        self.interrupted = (
            cause if self.interrupted is None else append_interrupts(self.interrupted, cause)
        )
        if self.running or not self.interruptible:
            self._deferred = True  # picked up at the next step, or when the mask ends
        else:
            self._interrupt_now()

    def take_interrupt(self) -> Cause[Never]:
        """Deliver the pending interrupt: the one place `_deferred` is cleared, so an interrupt
        is delivered once however it is picked up (loop top, mask end, unwind, parked wake)."""
        self._deferred = False
        return self.interrupted or Cause.interrupt()

    def annotate_failure[E](self, cause: Cause[E]) -> Cause[E]:
        """Capture the active frame before an unwind restores the surrounding context."""
        frame = self.context.get(STACK_FRAME_KEY)
        if frame is None:
            return cause
        from .scheduler import StackTrace

        return cause.annotate(StackTrace.context(frame))

    def _interrupt_now(self) -> None:
        if self._parked is not None:
            self._parked.done = True  # a late resume, or the queued step, is now ignored
        self.evaluate(Failure(self.take_interrupt()))

    # -- finishing ---------------------------------------------------------------------------------

    def _done(self, exit_: Exit[Any, Any]) -> AnyEffect | None:
        """The stack is empty. Interrupt live children and wait for them, then publish once.

        Like v4 (internal/effect.ts:643-648), the wait runs inside the run loop as an Async, so an
        interrupt sent while waiting is still delivered (K7). v4 then drops the body's exit; here
        the interrupt is added to it instead, so a body's defects survive (K9).
        """
        if self._ending is not None:  # back from waiting: Success, or the interrupt that landed
            ending = self._ending
            if isinstance(exit_, Success):
                exit_ = ending
            elif isinstance(ending, Failure):
                cause = exit_.cause
                # Only a defect in the wait itself needs general Cause combination.
                combined = (
                    append_interrupts(ending.cause, cause)
                    if _all(isinstance(reason, Interrupt) for reason in cause.reasons)
                    else ending.cause + cause
                )
                exit_ = Failure(combined)
        live = [c for c in self.children if c._exit is None]
        if not live:
            self._publish(exit_)
            return None
        self._ending = exit_
        annotations = _interruptor_annotations(self)
        for c in live:
            c.interrupt_unsafe(self.id, annotations)
        return _await_all(live)

    def _publish(self, exit_: Exit[Any, Any]) -> None:
        if self._exit is not None:
            return
        self._exit = exit_
        startup, self._startup = self._startup, None
        if startup is not None:
            # An interrupt can publish before the held startup has been claimed.
            _, queued = startup
            queued.task = None
        if self._parent is not None:  # cleared before observers run (internal/effect.ts:652-655)
            self._parent.children.discard(self)
            self._parent = None
        observers, self._observers = self._observers, []
        for cb in observers:
            self._notify_observer(cb, exit_)

    def _notify_observer(self, cb: Observer, exit_: Exit[Any, Any]) -> None:
        try:
            cb(exit_)
        except (KeyboardInterrupt, SystemExit) as error:
            self._fatal = error
        except BaseException as error:
            if self._loop is None and not isinstance(error, Exception):
                raise
            message = "peffect fiber observer failed"
            try:
                if self._loop is None:
                    logging.getLogger("asyncio").error(message, exc_info=error)
                else:
                    self._loop.call_exception_handler(
                        {"message": message, "exception": error, "fiber": self}
                    )
            except Exception:
                # Reporting is best-effort; it must not poison reentrant observers.
                pass
            except BaseException as reporting_error:
                if self._fatal is None:
                    self._fatal = reporting_error

    @property
    def exit(self) -> Exit[A_co, E_co] | None:
        return self._exit

    @property
    def parent(self) -> Fiber[Any, Any] | None:
        """The supervising fiber while this one is live: None for a root or daemon, and once
        this fiber has exited (FiberImpl._parent, internal/effect.ts:5624-5627, :652-655)."""
        return self._parent

    def add_observer(self, cb: Observer) -> Callable[[], None]:
        """Call cb with the exit when the fiber is done (now, if it is). Returns remove()."""
        if self._exit is not None:
            self._notify_observer(cb, self._exit)
            if self._fatal is not None:
                fatal, self._fatal = self._fatal, None
                raise fatal
            return lambda: None
        self._observers.append(cb)
        return lambda: self._observers.remove(cb) if cb in self._observers else None

    # -- effects on this fiber ---------------------------------------------------------------------

    def await_(self) -> Effect[Exit[A_co, E_co], Never, Never]:
        """Wait for the fiber; succeed with its Exit (never fails)."""

        def register(resume: Resume[Exit[A_co, E_co], Never, Never]) -> AnyEffect:
            remove = self.add_observer(lambda ex: resume(Success(ex)))
            return Sync(remove)

        return Async(register)

    def join(self) -> Effect[A_co, E_co, Never]:
        """Wait for the fiber and continue as it ended: its value, or its failure."""

        def register(resume: Resume[A_co, E_co, Never]) -> AnyEffect:
            remove = self.add_observer(resume)  # an Exit is an effect: resume with it directly
            return Sync(remove)

        return Async(register)

    def interrupt(self) -> Effect[None, Never, Never]:
        """Interrupt and wait until it has finished (its finalizers have run)."""

        return WithFiber(lambda me: _interrupt_one(self, me.id, me))


def _interruptor_annotations(fiber: Fiber[object, object]) -> Context[Never] | None:
    frame = fiber.context.get(STACK_FRAME_KEY)
    if frame is None:
        return None
    from .scheduler import InterruptorStackTrace

    return InterruptorStackTrace.context(frame)


def await_all[A, E](fibers: Iterable[Fiber[A, E]]) -> Effect[list[Exit[A, E]], Never, Never]:
    """Wait in input order, returning target failures as Exits. Cancellation removes the
    current observer without interrupting targets (Effect v4 internal/effect.ts:876-908)."""

    def register(resume: Resume[list[Exit[A, E]], Never, Never]) -> AnyEffect:
        iterator = iter(fibers)
        exits: list[Exit[A, E]] = []
        cancel: Callable[[], None] | None = None

        def loop() -> None:
            nonlocal cancel
            while True:
                try:
                    fiber = next(iterator, None)
                except Exception as error:
                    resume(Failure(Cause.die(error)))
                    return
                if fiber is None:
                    resume(Success(exits))
                    return
                exit_ = fiber.exit
                if exit_ is not None:
                    exits.append(exit_)
                    continue
                cancel = fiber.add_observer(one_done)
                return

        def one_done(exit_: Exit[A, E]) -> None:
            exits.append(exit_)
            loop()

        def cleanup() -> None:
            if cancel is not None:
                cancel()

        loop()
        return Sync(cleanup)

    return Async(register)


def join_all[A = Never, E = Never](fibers: Iterable[Fiber[A, E]]) -> Effect[list[A], E, Never]:
    """Observe all targets at once. Return values in input order, or the first observed failure.

    Neither a failure nor cancellation interrupts the targets (internal/effect.ts:921-958).
    """

    def register(resume: Resume[list[A], E, Never]) -> AnyEffect | None:
        targets = list(fibers)
        if not targets:
            resume(Success([]))
            return None

        out = cast("list[A]", [None] * len(targets))
        removes: list[Callable[[], None]] = []
        remaining = len(targets)
        stopped = False

        def detach() -> None:
            nonlocal stopped
            stopped = True
            for remove in removes:
                remove()
            removes.clear()

        def observe(index: int) -> Callable[[Exit[A, E]], None]:
            def done(exit_: Exit[A, E]) -> None:
                nonlocal remaining
                if stopped:
                    return
                if isinstance(exit_, Failure):
                    detach()
                    resume(exit_)
                    return
                out[index] = exit_.value
                remaining -= 1
                if remaining == 0:
                    detach()
                    resume(Success(out))

            return done

        for index, target in enumerate(targets):
            done = observe(index)
            exit_ = target.exit
            if exit_ is None:
                removes.append(target.add_observer(done))
            else:
                done(exit_)
                if stopped:
                    break
        return None if stopped else Sync(detach)

    return Async(register)


@overload
def interrupt_as[A, E](
    fiber: Fiber[A, E], by: int | None, annotations: Context[Never] | None = None
) -> Effect[None, Never, Never]: ...
@overload
def interrupt_as(
    fiber: int | None, annotations: Context[Never] | None = None, /
) -> Callable[[Fiber[object, object]], Effect[None, Never, Never]]: ...
@overload
def interrupt_as(
    by: int | None, /, *, annotations: Context[Never] | None
) -> Callable[[Fiber[object, object]], Effect[None, Never, Never]]: ...
def interrupt_as(
    fiber: Fiber[object, object] | int | None,
    by: int | Context[Never] | None = None,
    annotations: Context[Never] | None = None,
) -> (
    Effect[None, Never, Never]
    | Callable[[Fiber[object, object]], Effect[None, Never, Never]]
):
    """Signal one target with an explicit interruptor and wait for its cleanup."""
    from .context import Context

    if isinstance(fiber, Fiber):
        if by is not None and not isinstance(by, int):
            raise TypeError("the interruptor must be an int or None")
        return WithFiber(lambda parent: _interrupt_one(fiber, by, parent, annotations))

    if isinstance(by, Context):
        annotations = by

    def apply(target: Fiber[object, object], /) -> Effect[None, Never, Never]:
        return WithFiber(lambda parent: _interrupt_one(target, fiber, parent, annotations))

    return apply


def _interrupt_one(
    target: Fiber[object, object], by: int | None, parent: Fiber[object, object],
    annotations: Context[Never] | None = None,
) -> Effect[None, Never, Never]:
    requester = _interruptor_annotations(parent)
    if requester is not None:
        annotations = requester if annotations is None else requester | annotations
    target.interrupt_unsafe(by, annotations)
    return target.await_().as_(None)


def interrupt_all[A, E](fibers: Iterable[Fiber[A, E]]) -> Effect[None, Never, Never]:
    """Signal every target with the executing caller's id before awaiting any cleanup.
    Consume the iterable once (Effect v4 internal/effect.ts:992-1003)."""

    return WithFiber(lambda parent: _interrupt_targets(fibers, parent.id, parent))


@overload
def interrupt_all_as[A, E](
    fibers: Iterable[Fiber[A, E]], by: int
) -> Effect[None, Never, Never]: ...
@overload
def interrupt_all_as(
    fibers: int, /
) -> Callable[[Iterable[Fiber[object, object]]], Effect[None, Never, Never]]: ...
def interrupt_all_as(
    fibers: Iterable[Fiber[object, object]] | int, by: int | None = None
) -> (
    Effect[None, Never, Never]
    | Callable[[Iterable[Fiber[object, object]]], Effect[None, Never, Never]]
):
    """Signal every target with the explicit id before awaiting any cleanup."""
    if isinstance(fibers, int):
        def apply(targets: Iterable[Fiber[object, object]], /) -> Effect[None, Never, Never]:
            return WithFiber(lambda parent: _interrupt_targets(targets, fibers, parent))

        return apply
    if by is None:
        raise TypeError("the interruptor is required")
    return WithFiber(lambda parent: _interrupt_targets(fibers, by, parent))


def _interrupt_targets[A, E](
    fibers: Iterable[Fiber[A, E]], by: int, parent: Fiber[object, object]
) -> Effect[None, Never, Never]:
    targets: list[Fiber[A, E]] = []
    annotations = _interruptor_annotations(parent)
    for fiber in fibers:
        fiber.interrupt_unsafe(by, annotations)
        targets.append(fiber)
    return await_all(targets).as_(None)


def _await_all(fibers: list[Fiber[Any, Any]]) -> AnyEffect:
    """Park until every fiber has published. Interruptible: cancelling removes the observers."""

    def register(resume: Resume[None, Never, Never]) -> AnyEffect:
        remaining = len(fibers)

        def one_done(_: Exit[Any, Any]) -> None:
            nonlocal remaining
            remaining -= 1
            if remaining == 0:
                resume(UNIT)

        removes = [f.add_observer(one_done) for f in fibers]

        def cancel() -> None:
            for r in removes:
                r()

        return Sync(cancel)

    return Async(register)


# ================================================================================================
# Forking and running
# ================================================================================================


def _start[A, E](
    parent: Fiber[Any, Any] | None,
    eff: Effect[A, E, Any],
    ctx: ContextMap,
    spawner: Fiber[Any, Any] | None = None,
    immediate: bool = True,
    interruptible: bool = True,
    on_exit: Callable[[Exit[A, E]], None] | None = None,
) -> Fiber[A, E]:
    """Effect v4: forkUnsafe, internal/effect.ts:5614-5637. ``immediate`` runs the child's first
    slice now, inside the caller's drive, until it parks or ends; otherwise its start is queued
    at priority 0 on the ``spawner``'s dispatcher (the forking fiber, parent or not).
    ``on_exit`` is registered as an observer before either startup path, so a child that ends
    synchronously, or is interrupted before its queued start runs, still reports its Exit."""
    child: Fiber[A, E] = Fiber(ctx, parent)
    child.interruptible = interruptible
    if parent is not None:
        parent.children.add(child)
    if on_exit is not None:
        child.add_observer(on_exit)
    if immediate or spawner is None:
        child.evaluate(eff)
    else:
        child.schedule_start(spawner.current_dispatcher, eff)
    return child


class _Fork(Protocol):
    def __call__[A, E, R](self, eff: Effect[A, E, R], /) -> Effect[Fiber[A, E], Never, R]: ...


class _ObservedFork[A, E](Protocol):
    def __call__[R](self, eff: Effect[A, E, R], /) -> Effect[Fiber[A, E], Never, R]: ...


@overload
def fork[A, E, R](
    eff: Effect[A, E, R],
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
) -> Effect[Fiber[A, E], Never, R]: ...
@overload
def fork(
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
) -> _Fork: ...
def fork[A, E, R](
    eff: Effect[A, E, R] | None = None,
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
) -> Effect[Fiber[A, E], Never, R] | _Fork:
    """Run eff concurrently. The child is supervised: when the parent ends, the child is
    interrupted and the parent waits for it. ``start_immediately`` runs the child until it first
    parks or ends before ``fork`` returns (Effect v4: forkChild's ``startImmediately``).
    Only ``uninterruptible="inherit"`` copies the caller's mask; the default is interruptible."""
    if uninterruptible is not None and uninterruptible != "inherit":
        raise ValueError('uninterruptible must be None or "inherit"')
    if eff is None:
        def apply[B, F, S](source: Effect[B, F, S], /) -> Effect[Fiber[B, F], Never, S]:
            return fork(
                source, start_immediately=start_immediately, uninterruptible=uninterruptible
            )

        return apply
    return WithFiber(
        lambda p: Success(
            _start(
                p,
                eff,
                p.context,
                p,
                start_immediately,
                p.interruptible if uninterruptible == "inherit" else True,
            )
        )
    )


@overload
def fork_daemon[A, E, R](
    eff: Effect[A, E, R],
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
    on_exit: Callable[[Exit[A, E]], None] | None = None,
) -> Effect[Fiber[A, E], Never, R]: ...
@overload
def fork_daemon(
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
    on_exit: Callable[[Exit[object, object]], None] | None = None,
) -> _Fork: ...
@overload
def fork_daemon[A, E](
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
    on_exit: Callable[[Exit[A, E]], None],
) -> _ObservedFork[A, E]: ...
def fork_daemon[A, E, R](
    eff: Effect[A, E, R] | None = None,
    *,
    start_immediately: bool = False,
    uninterruptible: Literal["inherit"] | None = None,
    on_exit: Callable[[Exit[A, E]], None] | None = None,
) -> Effect[Fiber[A, E], Never, R] | _ObservedFork[A, E]:
    """Run eff concurrently with no parent: it outlives the fiber that started it.
    ``start_immediately`` and ``uninterruptible="inherit"`` work as for ``fork``
    (Effect v4: forkDetach, internal/effect.ts:5728).

    ``on_exit`` is called once, synchronously, with the child's Exit when it publishes: after
    its own supervised children have ended, and even if it ends before ``fork_daemon`` returns
    or is interrupted before its queued start. It runs where the child publishes, as a fiber
    observer (Effect v4: fiber.addObserver). Ordinary observer errors are reported to the loop's
    exception handler, or to the asyncio logger when there is no loop.

    Typing gap: when ``on_exit`` is supplied first, its accepted types can widen the
    returned Fiber's success or error type. The service type still comes from the effect.
    Use ``fork_daemon(effect, on_exit=observer)`` to infer all three from the effect."""
    if uninterruptible is not None and uninterruptible != "inherit":
        raise ValueError('uninterruptible must be None or "inherit"')
    if eff is None:
        def apply[S](source: Effect[A, E, S], /) -> Effect[Fiber[A, E], Never, S]:
            return fork_daemon(
                source, start_immediately=start_immediately,
                uninterruptible=uninterruptible, on_exit=on_exit,
            )

        return apply
    return WithFiber(
        lambda p: Success(
            _start(
                None,
                eff,
                p.context,
                p,
                start_immediately,
                p.interruptible if uninterruptible == "inherit" else True,
                on_exit,
            )
        )
    )


class FiberOwner(Protocol):
    """What `run_in_owner` and `fork_in_owner` need from a Scope: whether it is closed, and
    adding or removing the fiber's own finalizer, keyed by the fiber (scope.py's adapter)."""

    def is_closed(self) -> bool: ...
    def attach(self, fiber: Fiber[Any, Any]) -> None: ...
    def detach(self, fiber: Fiber[Any, Any]) -> None: ...


def run_in_owner[A, E](fiber: Fiber[A, E], owner: FiberOwner) -> Fiber[A, E]:
    """fiberRunIn, internal/effect.ts:5801-5822: re-attach the fiber as the owner's newest
    finalizer and detach it when it exits. A closed owner interrupts it with its own id."""
    if fiber.exit is not None:
        return fiber
    if owner.is_closed():
        fiber.interrupt_unsafe(fiber.id)
        return fiber
    owner.detach(fiber)
    owner.attach(fiber)
    fiber.add_observer(lambda _: owner.detach(fiber))
    return fiber


def fork_in_owner[A, E, R](
    eff: Effect[A, E, R],
    owner: FiberOwner,
    *,
    start_immediately: bool = False,
    uninterruptible: bool | Literal["inherit"] = False,
) -> Effect[Fiber[A, E], Never, R]:
    """forkIn, internal/effect.ts:5717-5737: fork a daemon and attach it in one step. A closed
    owner gets an unstarted fiber; one that closed during an immediate start is re-checked.
    Either is interrupted with the forker's id."""

    def go(parent: Fiber[Any, Any]) -> Effect[Fiber[A, E], Never, R]:
        if owner.is_closed():
            fiber: Fiber[A, E] = Fiber(parent.context)
        else:
            mask = parent.interruptible if uninterruptible == "inherit" else not uninterruptible
            fiber = _start(None, eff, parent.context, parent, start_immediately, mask)
        if fiber.exit is None:
            if not owner.is_closed():
                owner.attach(fiber)
                fiber.add_observer(lambda _: owner.detach(fiber))
            else:
                fiber.interrupt_unsafe(parent.id, _interruptor_annotations(parent))
        return Success(fiber)

    return WithFiber(go)


# ================================================================================================
# Traversal
# ================================================================================================


@overload
def for_each[A, B, E, R](
    items: Callable[[A, int], Effect[B, E, R]],
    /,
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[False] = False,
) -> Callable[[Iterable[A]], Effect[list[B], E, R]]: ...


@overload
def for_each[A, E, R](
    items: Callable[[A, int], Effect[object, E, R]],
    /,
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[True],
) -> Callable[[Iterable[A]], Effect[None, E, R]]: ...


@overload
def for_each[A, B, E, R](
    items: Callable[[A, int], Effect[B, E, R]],
    /,
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: bool,
) -> Callable[[Iterable[A]], Effect[list[B] | None, E, R]]: ...


@overload
def for_each[A, B, E, R](
    items: Iterable[A],
    f: Callable[[A, int], Effect[B, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[False] = False,
) -> Effect[list[B], E, R]: ...


@overload
def for_each[A, E, R](
    items: Iterable[A],
    f: Callable[[A, int], Effect[object, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[True],
) -> Effect[None, E, R]: ...


@overload
def for_each[A, B, E, R](
    items: Iterable[A],
    f: Callable[[A, int], Effect[B, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: bool,
) -> Effect[list[B] | None, E, R]: ...


def for_each(
    items: Any,
    f: Any = None,
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: bool = False,
) -> Any:
    """Map each item and its index to an effect. Keep values in input order unless discarding.

    Concurrency 1 (the default; below 1 also means 1) runs one item at a time, reading the
    iterable lazily. Higher runs up to that many items at once as traversal-owned daemon workers
    that inherit the caller's mask. The first failure interrupts the rest; cleanup defects are kept.
    Each run starts afresh. Effect v4: forEach, internal/effect.ts:5030-5112."""
    if f is None:
        def apply(source: Iterable[Any]) -> AnyEffect:
            return _for_each(source, items, concurrency, discard)

        return apply
    return _for_each(items, f, concurrency, discard)


def _for_each[A, B, E, R](
    items: Iterable[A],
    f: Callable[[A, int], Effect[B, E, R]],
    concurrency: int | Literal["unbounded"],
    discard: bool,
) -> Effect[list[B] | None, E, R]:
    limit = math.inf if concurrency == "unbounded" else max(1, concurrency)

    def start() -> Effect[list[B] | None, E, R]:
        if limit == 1:
            return _for_each_sequential(iter(items), f, None if discard else [])
        array = list(items)
        out = None if discard else cast("list[B]", [None] * len(array))
        if not array:
            return Success(out)
        eff = _for_each_concurrent(array, f, out, limit)
        return Success(out) if eff is None else eff.as_(out)

    return Suspend(start)


def _for_each_sequential[A, B, E, R](
    iterator: Iterator[A], f: Callable[[A, int], Effect[B, E, R]], out: list[B] | None
) -> Effect[list[B] | None, E, R]:
    """forEachSequential, internal/effect.ts:5085-5108: the next item is read after a step."""

    def next_(index: int) -> Effect[list[B] | None, E, R]:
        for item in iterator:

            def keep(b: B) -> Effect[list[B] | None, E, R]:
                if out is not None:
                    out.append(b)
                return next_(index + 1)

            return f(item, index).flat_map(keep)
        return Success(out)

    return next_(0)


def _for_each_concurrent[A, B, E, R](
    items: list[A], f: Callable[[A, int], Effect[B, E, R]], out: list[B] | None, concurrency: float
) -> Effect[None, E, R] | None:
    """iterateConcurrentImpl with forEachConcurrent's step, internal/effect.ts:5160-5320.

    Ready Exits are stepped inline, with no fiber. The first effect that is not one moves the
    rest of the traversal onto the caller as an Async (`_run_window`). None means every item
    finished inline with no failure."""

    def on_caller(index: int, first: Effect[B, E, R]) -> Effect[None, E, R]:
        return WithFiber(
            lambda parent: Async(
                lambda resume: _run_window(items, f, out, concurrency, index, first, parent, resume)
            )
        )

    for index, item in enumerate(items):
        eff = f(item, index)
        if not isinstance(eff, (Success, Failure)):
            return on_caller(index, eff)
        if (failure := _step(out, index, eff)) is not None:
            return failure
    return None


def _step[B, E](out: list[B] | None, index: int, exit_: Exit[B, E]) -> Failure[E] | None:
    """forEachConcurrent's step: keep a value at its input index; a failure is the terminal."""
    if isinstance(exit_, Failure):
        return exit_
    if out is not None:
        out[index] = exit_.value
    return None


def _run_window[A, B, E, R](
    items: list[A],
    f: Callable[[A, int], Effect[B, E, R]],
    out: list[B] | None,
    concurrency: float,
    start: int,
    first: Effect[B, E, R],
    parent: Fiber[Any, Any],
    resume: Resume[None, E, R],
) -> Effect[None, E, R] | None:
    """The Async register of a concurrent traversal, on the caller `parent`, from item `start`
    whose effect `first` is already built. Returns the cancel effect, or None once resumed.

    Reserve an item before invoking its mapper. A mapper or worker can complete another
    worker inline. The active driver owns admission and publication until it returns;
    nested observers only record outcomes and release their slots.
    """
    index = start
    end = len(items)
    pending: Effect[B, E, R] | None = first
    live: dict[Fiber[Any, Any], None] = {}
    failure: Failure[E] | None = None
    cancelled = False
    driving = False

    def pump() -> None:
        nonlocal index, pending
        while not cancelled and failure is None and index < end and len(live) < concurrency:
            slot = index
            index += 1
            eff = pending if pending is not None else f(items[slot], slot)
            pending = None
            if isinstance(eff, (Success, Failure)):
                record(eff, slot)
            elif not cancelled and failure is None:
                # Make the worker visible before its first slice can reenter cancellation.
                fiber: Fiber[B, E] = Fiber(parent.context)
                fiber.interruptible = parent.interruptible
                live[fiber] = None
                parent.add_loop_dependent(fiber)
                fiber.add_observer(observe(fiber, slot))
                fiber.evaluate(eff)

    def finish() -> Exit[None, E] | None:
        if cancelled:
            return None  # on_cancel owns the wait and the resulting failure
        if failure is not None:
            annotations = _interruptor_annotations(parent)
            for fiber in list(live):
                fiber.interrupt_unsafe(parent.id, annotations)
        if live:
            return None
        return UNIT if failure is None else failure

    def go() -> Exit[None, E] | None:
        nonlocal driving
        driving = True
        try:
            try:
                pump()
            except Exception as error:
                record(Failure(Cause.die(error)), index)
            return finish()
        finally:
            driving = False

    def record(exit_: Exit[B, E], i: int) -> None:
        """After the first terminal, keep further non-interrupt reasons."""
        nonlocal failure
        if failure is None and not cancelled:
            failure = _step(out, i, exit_)
        elif isinstance(exit_, Failure):
            kept = tuple(r for r in exit_.cause.reasons if not isinstance(r, Interrupt))
            if kept:
                cause = Cause(kept)
                failure = Failure(
                    (failure.cause + cause).elect_defects() if failure is not None else cause
                )

    def observe(fiber: Fiber[B, E], i: int) -> Observer:
        def on_exit(exit_: Exit[B, E]) -> None:
            live.pop(fiber)
            record(exit_, i)
            if not driving and not cancelled and (result := go()) is not None:
                resume(result)

        return on_exit

    def on_cancel() -> Effect[None, E, R]:
        nonlocal cancelled
        cancelled = True
        return interrupt_all(list(live)).flat_map(
            lambda _: failure if failure is not None else UNIT
        )

    result = go()
    if result is not None:
        resume(result)
        return None
    return Suspend(on_cancel)


@overload
def all[K = str, A = Never, E = Never, R = Never](
    effects: Mapping[K, Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[False] = False,
    mode: Literal["default"] = "default",
) -> Effect[dict[K, A], E, R]: ...


@overload
def all[A = Never, E = Never, R = Never](
    effects: Iterable[Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[False] = False,
    mode: Literal["default"] = "default",
) -> Effect[list[A], E, R]: ...


@overload
def all[K = str, A = Never, E = Never, R = Never](
    effects: Mapping[K, Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[False] = False,
    mode: Literal["result"],
) -> Effect[dict[K, _result.Result[A, E]], Never, R]: ...


@overload
def all[A = Never, E = Never, R = Never](
    effects: Iterable[Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[False] = False,
    mode: Literal["result"],
) -> Effect[list[_result.Result[A, E]], Never, R]: ...


@overload
def all[K = str, A = Never, E = Never, R = Never](
    effects: Mapping[K, Effect[A, E, R]] | Iterable[Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[True],
    mode: Literal["default"] = "default",
) -> Effect[None, E, R]: ...


@overload
def all[K = str, A = Never, E = Never, R = Never](
    effects: Mapping[K, Effect[A, E, R]] | Iterable[Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: Literal[True],
    mode: Literal["result"],
) -> Effect[None, Never, R]: ...


def all[K = str, A = Never, E = Never, R = Never](
    effects: Mapping[K, Effect[A, E, R]] | Iterable[Effect[A, E, R]],
    *,
    concurrency: int | Literal["unbounded"] = 1,
    discard: bool = False,
    mode: Literal["default", "result"] = "default",
) -> Effect[object, E, R]:
    """Run a collection of effects. A mapping keeps its keys; an iterable returns a list.

    In result mode, each recoverable typed failure is a Result value. Defects and pure
    interruption still fail the traversal. Effect v4: internal/effect.ts:4770-4801."""
    if mode == "result":
        return _collect(effects, lambda eff, _: _as_result(eff), concurrency, discard)
    return _collect(effects, lambda eff, _: eff, concurrency, discard)


def _as_result[A, E, R](effect: Effect[A, E, R]) -> Effect[_result.Result[A, E], Never, R]:
    # Keep ready successes on the concurrent traversal's inline path.
    if isinstance(effect, Success):
        return Success(_result.succeed(effect.value))
    return effect.match(on_failure=_result.fail, on_success=_result.succeed)


def _collect[K, A, E, R, B, F](
    effects: Mapping[K, Effect[A, E, R]] | Iterable[Effect[A, E, R]],
    step: Callable[[Effect[A, E, R], int], Effect[B, F, R]],
    concurrency: int | Literal["unbounded"],
    discard: bool,
) -> Effect[object, F, R]:
    if not isinstance(effects, Mapping):
        return for_each(effects, step, concurrency=concurrency, discard=discard)
    record_effects = cast("Mapping[K, Effect[A, E, R]]", effects)
    if discard:
        # Object.values in the reference snapshots at construction for this branch.
        return for_each(list(record_effects.values()), step, concurrency=concurrency, discard=True)

    def record() -> Effect[dict[K, B], F, R]:
        entries = list(record_effects.items())
        values = [effect for _, effect in entries]
        return for_each(values, step, concurrency=concurrency).map(
            lambda ordered: {key: value for (key, _), value in zip(entries, ordered, strict=True)}
        )

    return Suspend(record)


# ================================================================================================
# Racing
# ================================================================================================


def race_all[A, E, R](effects: Iterable[Effect[A, E, R]]) -> Effect[A, E, R]:
    """Run every effect at once; continue with the first success. If all fail, fail with every
    reason in completion order, defects elected. The rest are interrupted as soon as one wins.
    Effect v4: raceAll, internal/effect.ts:1688-1740."""

    def start(parent: Fiber[Any, Any], live: _Racers[A, E], resume: Resume[A, E, R]) -> None:
        racers = list(effects)  # every effect is read before the first fork (Arr.fromIterable)
        failures: list[Cause[E]] = []
        exited = 0
        won = False

        def on_exit(exit_: Exit[A, E]) -> None:
            nonlocal exited, won
            exited += 1
            if isinstance(exit_, Failure):
                failures.append(exit_.cause)
                if exited >= len(racers):
                    reasons = tuple(r for c in failures for r in c.reasons)
                    resume(Failure(Cause(reasons).elect_defects()))
                return
            winner, won = not won, True
            resume(exit_)
            if winner:
                _interrupt_losers(live, parent)

        for eff in racers:
            _fork_racer(parent, live, eff, on_exit)
            if won:  # a racer won while the racers start: fork no more
                break

    return _racing(start)


def race_all_first[A, E, R](effects: Iterable[Effect[A, E, R]]) -> Effect[A, E, R]:
    """Run every effect at once; continue as the first one ends, success or failure.
    Effect v4: raceAllFirst, internal/effect.ts:1743-1774."""

    def start(parent: Fiber[Any, Any], live: _Racers[A, E], resume: Resume[A, E, R]) -> None:
        done = False

        def on_exit(exit_: Exit[A, E]) -> None:
            nonlocal done
            winner, done = not done, True
            resume(exit_)
            if winner:
                _interrupt_losers(live, parent)

        # Read lazily; one extra item may be read after settlement, but is not forked.
        iterator = iter(effects)
        for eff in iterator:
            if done:
                # JS for-of closes the iterator on break (IteratorClose).
                close = getattr(iterator, "close", None)
                if close is not None:
                    close()
                break
            _fork_racer(parent, live, eff, on_exit)

    return _racing(start)


class _Race[A2, E2, R2](Protocol):
    def __call__[A, E, R](
        self, effect: Effect[A, E, R], /
    ) -> Effect[A | A2, E | E2, R | R2]: ...


@overload
def race[A, E, R](self: Effect[A, E, R], that: Effect[A, E, R]) -> Effect[A, E, R]: ...
@overload
def race[A, E, R](self: Effect[A, E, R], /) -> _Race[A, E, R]: ...
def race(self: AnyEffect, that: AnyEffect | None = None) -> Any:
    """``race_all([self, that])``: the first success wins (internal/effect.ts:1794).

    One type variable per channel: pyright joins both sides' types into a union per channel."""
    if that is None:
        def apply(source: AnyEffect, /) -> AnyEffect:
            return race_all((source, self))

        return apply
    return race_all((self, that))


@overload
def race_first[A, E, R](self: Effect[A, E, R], that: Effect[A, E, R]) -> Effect[A, E, R]: ...
@overload
def race_first[A, E, R](self: Effect[A, E, R], /) -> _Race[A, E, R]: ...
def race_first(self: AnyEffect, that: AnyEffect | None = None) -> Any:
    """``race_all_first([self, that])``: the first exit wins (internal/effect.ts:1834)."""
    if that is None:
        def apply(source: AnyEffect, /) -> AnyEffect:
            return race_all_first((source, self))

        return apply
    return race_all_first((self, that))


type _Racers[A, E] = dict[Fiber[A, E], None]  # live racers in fork order


def _racing[A, E, R](
    start: Callable[[Fiber[Any, Any], _Racers[A, E], Resume[A, E, R]], None],
) -> Effect[A, E, R]:
    """The frame both races share: `start` forks the racers from an Async on the caller, and an
    OnExit frame under it interrupts and awaits whatever racers are still live when the race
    ends, masked, so the race returns only after its losers' cleanup (:1704). The frame reads
    `live` on exit, so it includes racers forked after the race settled."""

    def go(parent: Fiber[Any, Any]) -> Effect[A, E, R]:
        live: _Racers[A, E] = {}

        def cleanup(_exit: Exit[Any, Any], _fiber: Fiber[Any, Any]) -> AnyEffect | None:
            return interrupt_all(list(live)) if live else None

        return OnExit(Async(lambda resume: start(parent, live, resume)), cleanup)

    return WithFiber(go)


def _fork_racer[A, E, R](
    parent: Fiber[Any, Any],
    live: _Racers[A, E],
    eff: Effect[A, E, R],
    on_exit: Callable[[Exit[A, E]], None],
) -> None:
    """Start a racer: a daemon, interruptible whatever the caller's mask, in the caller's
    context (forkUnsafe(parent, eff, true, true, false), :5614). It leaves `live` before
    `on_exit` sees its Exit."""
    fiber = _start(None, eff, parent.context, parent, True, True)
    parent.add_loop_dependent(fiber)
    live[fiber] = None

    def observer(exit_: Exit[A, E]) -> None:
        live.pop(fiber, None)
        on_exit(exit_)

    fiber.add_observer(observer)


def _interrupt_losers(live: _Racers[Any, Any], parent: Fiber[Any, Any]) -> None:
    """Interrupt the losers as soon as the race settles. Callers resume the winner first, so a
    loser's interrupt can't settle the race (interruptRaceLosers, :1776-1786)."""
    annotations = _interruptor_annotations(parent)
    for loser in list(live):
        loser.interrupt_unsafe(parent.id, annotations)


type FiberStartHook = Callable[[Fiber[Any, Any]], object]


class CancelRun(Protocol):
    """The same-loop interrupter returned by a callback runner."""

    def __call__(self, by: int | None = None) -> None: ...


class AsyncFiberError(RuntimeError):
    """The sync runner reached an async boundary. The caller owns the live fiber.

    Use ``await_exit()`` to finish it, or ``interrupt()`` to request interruption and
    wait for cleanup. These methods also hand off any dispatcher work queued outside
    asyncio. Finish a fiber started inside a running loop on that same loop.
    """

    def __init__(self, fiber: Fiber[object, object]) -> None:
        super().__init__("A synchronous runner reached an asynchronous Effect")
        self.fiber = fiber

    async def await_exit(self) -> Exit[object, object]:
        """Run queued work on the current loop and await the original fiber's Exit."""
        self.fiber.bind_current_loop()
        return await await_exit(self.fiber)

    async def interrupt(self) -> None:
        """Interrupt the original fiber and wait for it to finish."""
        self.fiber.bind_current_loop()
        await run(self.fiber.interrupt())


@final
class RootRunner:
    """``run_fork_with(context)``: start roots over a raw context map. The map carries no
    requirement types; a typed ``Context[R]`` front belongs outside the kernel."""

    __slots__ = ("_context",)

    def __init__(self, context: ContextMap) -> None:
        self._context: Final = context

    def __call__[A, E](
        self,
        eff: Effect[A, E, Any],
        *,
        scheduler: SchedulerService | None = None,
        uninterruptible: bool = False,
        on_fiber_start: FiberStartHook | None = None,
    ) -> Fiber[A, E]:
        """runForkWith, internal/effect.ts:5773-5799: evaluate at once; only a fiber still live
        after that first slice reaches ``on_fiber_start``. ``scheduler`` replaces the context's."""
        ctx = self._context if scheduler is None else {**self._context, _SCHEDULER_KEY: scheduler}
        fiber: Fiber[A, E] = Fiber(ctx)
        fiber.interruptible = uninterruptible is not True
        fiber.evaluate(eff)
        if fiber.exit is None and on_fiber_start is not None:
            on_fiber_start(fiber)
        return fiber

    def callback[A, E](
        self,
        eff: Effect[A, E, Any],
        *,
        on_exit: Callable[[Exit[A, E]], None] | None = None,
        scheduler: SchedulerService | None = None,
        uninterruptible: bool = False,
        on_fiber_start: FiberStartHook | None = None,
    ) -> CancelRun:
        fiber = self(
            eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
        )
        if on_exit is not None:
            fiber.add_observer(on_exit)
        return fiber.interrupt_unsafe

    @staticmethod
    def await_loop_dependency[A, E](
        owner: Fiber[object, object], target: Fiber[A, E]
    ) -> Effect[Exit[A, E], Never, Never]:
        """Wait for detached invocation work without changing its lifetime owner."""
        owner.add_loop_dependent(target)
        return target.await_()

    def sync_exit[A, E](self, eff: Effect[A, E, Any]) -> Exit[A, E]:
        """Flush the root dispatcher. Work on another dispatcher may be asynchronous."""
        if isinstance(eff, (Success, Failure)):
            return eff
        fiber = self(eff, scheduler=MixedScheduler("sync", _hold_outside_loop=True))
        fiber.flush_dispatcher()
        if fiber.exit is None:
            return Failure(Cause.die(AsyncFiberError(fiber)))
        return fiber.exit

    def sync[A, E](self, eff: Effect[A, E, Any]) -> A:
        return _value_or_raise(self.sync_exit(eff))

    async def async_exit[A, E](
        self,
        eff: Effect[A, E, Any],
        *,
        scheduler: SchedulerService | None,
        uninterruptible: bool,
        on_fiber_start: FiberStartHook | None,
    ) -> Exit[A, E]:
        fiber = self(
            eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
        )
        return await await_exit(fiber)


class _ContextRunner[R]:
    __slots__ = ("_runner",)

    def __init__(self, context: Context[R]) -> None:
        self._runner = RootRunner(context.services)


@final
class run_callback_with[R](_ContextRunner[R]):
    """Start a root with this Context's services and optionally observe its Exit."""

    def __call__[A, E](
        self,
        eff: Effect[A, E, R],
        *,
        on_exit: Callable[[Exit[A, E]], None] | None = None,
        scheduler: SchedulerService | None = None,
        uninterruptible: bool = False,
        on_fiber_start: FiberStartHook | None = None,
    ) -> CancelRun:
        return self._runner.callback(
            eff, on_exit=on_exit, scheduler=scheduler, uninterruptible=uninterruptible,
            on_fiber_start=on_fiber_start,
        )


@final
class run_exit_with[R](_ContextRunner[R]):
    """Run with this Context's services and await the root's Exit."""

    async def __call__[A, E](
        self,
        eff: Effect[A, E, R],
        *,
        scheduler: SchedulerService | None = None,
        uninterruptible: bool = False,
        on_fiber_start: FiberStartHook | None = None,
    ) -> Exit[A, E]:
        return await self._runner.async_exit(
            eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
        )


@final
class run_with[R](_ContextRunner[R]):
    """Run with this Context's services, returning the value or raising the cause."""

    async def __call__[A, E](
        self,
        eff: Effect[A, E, R],
        *,
        scheduler: SchedulerService | None = None,
        uninterruptible: bool = False,
        on_fiber_start: FiberStartHook | None = None,
    ) -> A:
        exit_ = await self._runner.async_exit(
            eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
        )
        return _value_or_raise(exit_)


@final
class run_sync_exit_with[R](_ContextRunner[R]):
    """Run synchronously with this Context's services and return the Exit."""

    def __call__[A, E](self, eff: Effect[A, E, R]) -> Exit[A, E]:
        return self._runner.sync_exit(eff)


@final
class run_sync_with[R](_ContextRunner[R]):
    """Run synchronously with this Context's services and return the value."""

    def __call__[A, E](self, eff: Effect[A, E, R]) -> A:
        return self._runner.sync(eff)


_EMPTY_RUNNER = RootRunner(EMPTY_CONTEXT)


def run_fork_with(context: ContextMap) -> RootRunner:
    return RootRunner(context)


def run_fork[A, E](
    eff: Effect[A, E, Never],
    *,
    scheduler: SchedulerService | None = None,
    uninterruptible: bool = False,
    on_fiber_start: FiberStartHook | None = None,
) -> Fiber[A, E]:
    """runFork, internal/effect.ts:5824-5827: ``run_fork_with`` over the empty context. The
    fiber's synchronous prefix has run when this returns."""
    return _EMPTY_RUNNER(
        eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
    )


def run_callback[A, E](
    eff: Effect[A, E, Never],
    *,
    on_exit: Callable[[Exit[A, E]], None] | None = None,
    scheduler: SchedulerService | None = None,
    uninterruptible: bool = False,
    on_fiber_start: FiberStartHook | None = None,
) -> CancelRun:
    """Start a root, observe its Exit, and return a function that requests interruption.

    A finished root calls on_exit before this returns (internal/effect.ts:5830-5851).
    """
    return _EMPTY_RUNNER.callback(
        eff,
        on_exit=on_exit,
        scheduler=scheduler,
        uninterruptible=uninterruptible,
        on_fiber_start=on_fiber_start,
    )


def run_sync_exit[A, E](eff: Effect[A, E, Never]) -> Exit[A, E]:
    """Run the synchronous prefix and flush root yields, including outside asyncio.

    A live park becomes an AsyncFiberError defect with the original fiber. Asyncio
    operations that register loop resources need a running loop at registration.
    Start detached async work with a loop already running so it can keep making
    progress after this call.
    """
    return _EMPTY_RUNNER.sync_exit(eff)


def run_sync[A, E](eff: Effect[A, E, Never]) -> A:
    """Run synchronously and return the value or raise a squashed cause."""
    return _EMPTY_RUNNER.sync(eff)


async def await_exit[A, E](fiber: Fiber[A, E]) -> Exit[A, E]:
    """Wait on the current asyncio loop for ``fiber``'s Exit through an observer, with no second
    fiber (runPromiseExitWith, internal/effect.ts:5854-5866). Cancelling the awaiting task
    interrupts the fiber with no interruptor (signal abort, :5785-5793) and waits for its
    finalizers before re-raising CancelledError; a second cancel during that wait stops waiting
    and leaves the fiber to finish. Awaiting an unbound handle explicitly adopts its held work
    onto this loop. Loop adoption must be performed sequentially."""
    if fiber.loop_is_unbound():
        fiber.bind_current_loop()
    fut: asyncio.Future[Exit[A, E]] = asyncio.get_running_loop().create_future()
    remove = fiber.add_observer(lambda ex: None if fut.done() else fut.set_result(ex))
    try:
        return await asyncio.shield(fut)
    except asyncio.CancelledError:
        fiber.interrupt_unsafe()
        await fut
        raise
    finally:
        remove()


async def run_exit[A, E](
    eff: Effect[A, E, Never],
    *,
    scheduler: SchedulerService | None = None,
    uninterruptible: bool = False,
    on_fiber_start: FiberStartHook | None = None,
) -> Exit[A, E]:
    """Run on the current asyncio loop and return the Exit. The fiber starts at once, so its
    synchronous prefix runs before this first awaits (internal/effect.ts:5777, runForkWith).
    Cancelling the awaiting task interrupts the fiber and waits for its finalizers before
    re-raising CancelledError (``await_exit``)."""
    return await _EMPTY_RUNNER.async_exit(
        eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
    )


async def run[A](
    eff: Effect[A, Never, Never],
    *,
    scheduler: SchedulerService | None = None,
    uninterruptible: bool = False,
    on_fiber_start: FiberStartHook | None = None,
) -> A:
    """Run and return the value; a failure raises cause.squash()."""
    exit_ = await run_exit(
        eff, scheduler=scheduler, uninterruptible=uninterruptible, on_fiber_start=on_fiber_start
    )
    return _value_or_raise(exit_)


def _value_or_raise[A, E](exit_: Exit[A, E]) -> A:
    if isinstance(exit_, Success):
        return exit_.value
    raise exit_.cause.squash()


__all__ = [
    "DEFAULT_SCHEDULER",
    "UNIT",
    "AsyncFiberError",
    "CancelRun",
    "Fiber",
    "FiberOwner",
    "FiberStartHook",
    "MixedScheduler",
    "RootRunner",
    "SchedulerDispatcher",
    "SchedulerService",
    "all",
    "await_all",
    "await_exit",
    "for_each",
    "fork",
    "fork_daemon",
    "fork_in_owner",
    "interrupt_all",
    "interrupt_all_as",
    "interrupt_as",
    "join_all",
    "race",
    "race_all",
    "race_all_first",
    "race_first",
    "run",
    "run_callback",
    "run_callback_with",
    "run_exit",
    "run_exit_with",
    "run_fork",
    "run_fork_with",
    "run_in_owner",
    "run_sync",
    "run_sync_exit",
    "run_sync_exit_with",
    "run_sync_with",
    "run_with",
    "with_dispatcher",
]
