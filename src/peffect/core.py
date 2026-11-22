"""The kernel: Effect nodes, stack frames, and the combinators derived from them.

An Effect is a *description*. Nothing runs until a Fiber (fiber.py) evaluates it. The fiber's run
loop calls ``node._eval(fiber)``, which returns the NEXT node to evaluate (or None: "parked").
Combinators never call each other recursively; they push frames on the fiber's stack. That's what
keeps a million ``flat_map``s from blowing Python's recursion limit.

Seven nodes (Effect v4: internal/core.ts, internal/effect.ts):

    Success(a)        done: hand a to the next on_ok frame
    Failure(cause)    done: hand cause to the next on_err frame
    Sync(thunk)       run a side effect now
    Suspend(thunk)    build the next effect lazily
    Async(register)   park until resume(effect) is called, once
    WithFiber(f)      look at / change the running fiber
    YieldNow          queue the next step on the fiber's dispatcher

Frames (pushed on the stack; up to three hooks):

    on_ok(value)      success arrives
    on_err(cause)     failure arrives
    on_any(ok)        runs whenever the frame is popped, even if it's being skipped
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Generator, Mapping
from dataclasses import dataclass
from functools import wraps
from traceback import extract_stack, format_list
from types import MappingProxyType
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Final,
    Generic,
    Never,
    Protocol,
    TypeGuard,
    TypeVar,
    cast,
    final,
    overload,
)

from peffect.cause import Cause, Fail, Interrupt

if TYPE_CHECKING:
    from peffect.fiber import Fiber, SchedulerDispatcher

A_co = TypeVar("A_co", covariant=True)
E_co = TypeVar("E_co", covariant=True)
R_co = TypeVar("R_co", covariant=True)

type AnyEffect = Effect[Any, Any, Any]
type AnyFiber = Fiber[Any, Any]
type _TagClasses[X] = type[X] | tuple[type[X], *tuple[type[X], ...]]

type _F[X, Y] = Callable[[X], Y]
"""One pipe step: what `Effect.pipe` and the pipeables take."""
type ContextMap = Mapping[str, Any]
"""A fiber's services, keyed by tag key string. Read-only: update_context installs a fresh copy."""

EMPTY_CONTEXT: ContextMap = MappingProxyType({})
STACK_FRAME_KEY: Final = "effect/References/CurrentStackFrame"


@final
@dataclass(frozen=True, slots=True, eq=False)
class StackFrame:
    """A captured Effect call site and its parent. Holds only text, never a Python frame."""

    name: str
    stack: str | None = None
    parent: StackFrame | None = None


class Effect(Generic[A_co, E_co, R_co]):
    """A program that succeeds with A, fails with E, and needs services R. Lazy and reusable."""

    __slots__ = ()

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        raise NotImplementedError

    # `x = yield from eff` inside @gen: yield this effect, receive its success value.
    def __iter__(self) -> Generator[Effect[A_co, E_co, R_co], Any, A_co]:
        return cast(A_co, (yield self))

    # pipe(f1, ..., fn): each step gets the previous result, left to right. 0-20 steps, like
    # upstream's Pipeable overloads (Pipeable.ts:46-526); nest a second pipe for more.
    @overload
    def pipe(self, /) -> Effect[A_co, E_co, R_co]: ...
    @overload
    def pipe[T1](self, f1: _F[Effect[A_co, E_co, R_co], T1], /) -> T1: ...
    @overload
    def pipe[T1, T2](self, f1: _F[Effect[A_co, E_co, R_co], T1], f2: _F[T1, T2], /) -> T2: ...
    @overload
    def pipe[T1, T2, T3](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        /,
    ) -> T3: ...
    @overload
    def pipe[T1, T2, T3, T4](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        /,
    ) -> T4: ...
    @overload
    def pipe[T1, T2, T3, T4, T5](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        /,
    ) -> T5: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        /,
    ) -> T6: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        /,
    ) -> T7: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        /,
    ) -> T8: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        /,
    ) -> T9: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        /,
    ) -> T10: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        /,
    ) -> T11: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        /,
    ) -> T12: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        /,
    ) -> T13: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        /,
    ) -> T14: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        f15: _F[T14, T15],
        /,
    ) -> T15: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        f15: _F[T14, T15],
        f16: _F[T15, T16],
        /,
    ) -> T16: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        f15: _F[T14, T15],
        f16: _F[T15, T16],
        f17: _F[T16, T17],
        /,
    ) -> T17: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        f15: _F[T14, T15],
        f16: _F[T15, T16],
        f17: _F[T16, T17],
        f18: _F[T17, T18],
        /,
    ) -> T18: ...
    @overload
    def pipe[T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        f15: _F[T14, T15],
        f16: _F[T15, T16],
        f17: _F[T16, T17],
        f18: _F[T17, T18],
        f19: _F[T18, T19],
        /,
    ) -> T19: ...
    @overload
    def pipe[
        T1,
        T2,
        T3,
        T4,
        T5,
        T6,
        T7,
        T8,
        T9,
        T10,
        T11,
        T12,
        T13,
        T14,
        T15,
        T16,
        T17,
        T18,
        T19,
        T20,
    ](
        self,
        f1: _F[Effect[A_co, E_co, R_co], T1],
        f2: _F[T1, T2],
        f3: _F[T2, T3],
        f4: _F[T3, T4],
        f5: _F[T4, T5],
        f6: _F[T5, T6],
        f7: _F[T6, T7],
        f8: _F[T7, T8],
        f9: _F[T8, T9],
        f10: _F[T9, T10],
        f11: _F[T10, T11],
        f12: _F[T11, T12],
        f13: _F[T12, T13],
        f14: _F[T13, T14],
        f15: _F[T14, T15],
        f16: _F[T15, T16],
        f17: _F[T16, T17],
        f18: _F[T17, T18],
        f19: _F[T18, T19],
        f20: _F[T19, T20],
        /,
    ) -> T20: ...
    def pipe(self, /, *fs: _F[Any, Any]) -> Any:
        """Apply each function to the previous result, eagerly (pipeArguments, Pipeable.ts:567)."""
        out: Any = self
        for f in fs:
            out = f(out)
        return out

    def map[B](self, f: Callable[[A_co], B]) -> Effect[B, E_co, R_co]:
        """``f``'s result goes to the next continuation in the same operation (mapCont,
        internal/effect.ts:1599-1602, :1972)."""
        return PureCont(self, lambda a: Success(f(a)))

    def flat_map[B, E2, R2](
        self, f: Callable[[A_co], Effect[B, E2, R2]]
    ) -> Effect[B, E_co | E2, R_co | R2]:
        return OnSuccess(self, f)

    def as_[B](self, value: B) -> Effect[B, E_co, R_co]:
        return OnSuccess(self, lambda _: Success(value))

    def tap[B, E2, R2](
        self, f: Callable[[A_co], Effect[B, E2, R2]] | Effect[B, E2, R2]
    ) -> Effect[A_co, E_co | E2, R_co | R2]:
        """After success run ``f(a)``, or the effect ``f``, then succeed with ``a`` again; its
        failure fails the whole (internal/effect.ts:1607-1613, :1654-1675)."""
        return _tap(self, f)

    def catch_all[B, E2 = Never, R2 = Never](
        self, handler: Callable[[E_co], Effect[B, E2, R2]]
    ) -> Effect[A_co | B, E2, R_co | R2]:
        return _catch_all(self, handler)

    @overload
    def catch_if[X, B, E2 = Never, R2 = Never](
        self,
        predicate: Callable[[E_co], TypeGuard[X]],
        handler: Callable[[X], Effect[B, E2, R2]],
        *,
        or_else: Callable[[E_co], Effect[B, E2, R2]] | None = None,
    ) -> Effect[A_co | B, E_co | E2, R_co | R2]: ...
    @overload
    def catch_if[B, E2 = Never, R2 = Never](
        self,
        predicate: Callable[[E_co], bool],
        handler: Callable[[E_co], Effect[B, E2, R2]],
        *,
        or_else: Callable[[E_co], Effect[B, E2, R2]] | None = None,
    ) -> Effect[A_co | B, E_co | E2, R_co | R2]: ...
    def catch_if(
        self,
        predicate: Callable[[E_co], bool],
        handler: Callable[[Any], AnyEffect],
        *,
        or_else: Callable[[E_co], AnyEffect] | None = None,
    ) -> AnyEffect:
        """Test the first recoverable error. A TypeGuard narrows the selected handler's input.

        The source E is retained in the result: a miss passes through the whole cause, and a
        cause with a defect can retain a typed Done without calling either arm.
        """
        return _catch_filtered(
            self, lambda error: handler(error) if predicate(error) else None, or_else
        )

    def catch_tag[X, B, E2 = Never, R2 = Never](
        self,
        classes: _TagClasses[X],
        handler: Callable[[X], Effect[B, E2, R2]],
        *,
        or_else: Callable[[E_co], Effect[B, E2, R2]] | None = None,
    ) -> Effect[A_co | B, E_co | E2, R_co | R2]:
        """Match the first recoverable error against one class or a nonempty tuple of classes.

        On a miss, call the fallback with that error or pass through the original cause.
        Source E remains in the result, as in catch_if.
        """
        case = CatchTagCase(classes, handler)
        return _catch_filtered(self, case.apply, or_else)

    def catch_tags[B = Never, E2 = Never, R2 = Never](
        self,
        *cases: CatchTagCase[B, E2, R2],
        or_else: Callable[[E_co], Effect[B, E2, R2]] | None = None,
    ) -> Effect[A_co | B, E_co | E2, R_co | R2]:
        """Try ordered class/handler cases on the first recoverable error, stopping at a match.

        The fallback sees the original error when no case matches. Without it, the whole
        cause passes through. Source E remains in the result, as in catch_if.
        """

        def select(error: object) -> Effect[B, E2, R2] | None:
            for case in cases:
                selected = case.apply(error)
                if selected is not None:
                    return selected
            return None

        return _catch_filtered(self, select, or_else)

    def catch_cause[B, E2 = Never, R2 = Never](
        self, handler: Callable[[Cause[E_co]], Effect[B, E2, R2]]
    ) -> Effect[A_co | B, E2, R_co | R2]:
        return OnFailure(self, handler)

    # -- value/error transforms and matching (PARITY_PLAN P03 S1) --------------------------------
    # Match arms are isolated: a failure or raise in on_success never reaches on_failure, and
    # the reverse. A raise in any callback is a defect (Die) of the result. Both arms share one
    # typevar per channel, which pyright widens to the union of the arms; two typevars that
    # both solve to Never would be reported as Unknown (same as schedule.while_).

    def as_void(self) -> Effect[None, E_co, R_co]:
        """Succeed with None instead of the value (internal/effect.ts:1678)."""
        return OnSuccess(self, _unit)

    def map_error[E2](self, f: Callable[[E_co], E2]) -> Effect[A_co, E2, R_co]:
        """Map every Fail in the cause in place, Done payloads included; Die and Interrupt
        reasons and the order are kept. Not recovery: a cause with a defect still has its
        Fails mapped (mapError via causeMap, internal/effect.ts:271-287, :3454)."""
        return OnFailure(self, lambda cause: Failure(_map_fails(cause, f)))

    def map_both[B, E2](
        self, *, on_failure: Callable[[E_co], E2], on_success: Callable[[A_co], B]
    ) -> Effect[B, E2, R_co]:
        """map_error and map together (internal/effect.ts:3471)."""
        return _match_exit(
            self,
            lambda cause: Failure(_map_fails(cause, on_failure)),
            lambda a: Sync(lambda: on_success(a)),
        )

    def flip(self) -> Effect[E_co, A_co, R_co]:
        """Swap channels: the first typed failure succeeds, the value fails. A defect is not
        recoverable, so it stays a failure (matchEffect, internal/effect.ts:1621)."""
        return _match_exit(self, lambda cause: _recover_first(cause, Success), fail)

    def or_die(self) -> Effect[A_co, Never, R_co]:
        """The first typed failure becomes a defect holding that same value, not wrapped
        (catch_(self, die), internal/effect.ts:3489). With a defect already present, every
        non-Done Fail is elected to a Die."""
        return _catch_all(self, die)

    def or_else_succeed[B](self, f: Callable[[E_co], B]) -> Effect[A_co | B, Never, R_co]:
        """Recover the first typed failure with a plain value (internal/effect.ts:3494)."""
        return _catch_all(self, lambda e: Success(f(e)))

    def ignore(self) -> Effect[None, Never, R_co]:
        """Drop the value and any recoverable typed failure. Defects and interrupts still fail
        (matchEffect, internal/effect.ts:3543). Upstream's log/message options are not ported."""
        return _catch_all(OnSuccess(self, _unit), _unit)

    def tap_error[B, E2 = Never, R2 = Never](
        self, f: Callable[[E_co], Effect[B, E2, R2]]
    ) -> Effect[A_co, E_co | E2, R_co | R2]:
        """Run ``f`` on the first typed failure, even beside a defect, then fail with the
        original cause; ``f``'s own failure replaces it (tapCauseFilter with findError,
        internal/effect.ts:161-170, :2872)."""
        return OnFailure(self, lambda cause: _tap_first_fail(cause, f))

    def tap_cause[B, E2 = Never, R2 = Never](
        self, f: Callable[[Cause[E_co]], Effect[B, E2, R2]]
    ) -> Effect[A_co, E_co | E2, R_co | R2]:
        """Run ``f`` on any failure's cause, then fail with that same cause
        (internal/effect.ts:2803)."""
        return OnFailure(self, lambda cause: OnSuccess(f(cause), lambda _: Failure(cause)))

    def match[B](
        self, *, on_failure: Callable[[E_co], B], on_success: Callable[[A_co], B]
    ) -> Effect[B, Never, R_co]:
        """Fold the value or the first recoverable typed failure into a value; a defect stays a
        failure (MatchImpl, internal/effect.ts:3690-3700)."""
        return PureCont(
            exit_(self),
            _arm(
                lambda cause: _recover_first(cause, lambda e: Success(on_failure(e))),
                lambda a: Success(on_success(a)),
            ),
        )

    def match_cause[B](
        self, *, on_failure: Callable[[Cause[E_co]], B], on_success: Callable[[A_co], B]
    ) -> Effect[B, Never, R_co]:
        """Fold the value or the whole cause into a value (internal/effect.ts:3701-3725)."""
        return PureCont(
            exit_(self),
            _arm(lambda cause: Success(on_failure(cause)), lambda a: Success(on_success(a))),
        )

    def match_effect[B, E2, R2](
        self,
        *,
        on_failure: Callable[[E_co], Effect[B, E2, R2]],
        on_success: Callable[[A_co], Effect[B, E2, R2]],
    ) -> Effect[B, E2, R_co | R2]:
        """Continue with either arm; only a recoverable typed failure reaches on_failure
        (internal/effect.ts:3752-3784)."""
        return _match_exit(self, lambda cause: _recover_first(cause, on_failure), on_success)

    def match_cause_effect[B, E2, R2](
        self,
        *,
        on_failure: Callable[[Cause[E_co]], Effect[B, E2, R2]],
        on_success: Callable[[A_co], Effect[B, E2, R2]],
    ) -> Effect[B, E2, R_co | R2]:
        """Continue with either arm; on_failure gets every cause, defects and interrupts
        included (internal/effect.ts:3637-3667)."""
        return _match_exit(self, on_failure, on_success)

    def on_exit[E2 = Never, R2 = Never](
        self, f: Callable[[Exit[A_co, E_co]], Effect[Any, E2, R2]]
    ) -> Effect[A_co, E_co | E2, R_co | R2]:
        return OnExit.of(self, f)

    def ensuring[R2 = Never](
        self, finalizer: Effect[Any, Never, R2]
    ) -> Effect[A_co, E_co, R_co | R2]:
        return OnExit.of(self, lambda _exit: finalizer)


# ================================================================================================
# Exit = Success | Failure. An Exit is an effect that is already done.
# ================================================================================================


@final
class Success(Effect[A_co, Never, Never]):
    __slots__ = ("_value",)
    __match_args__ = ("value",)

    def __init__(self, value: A_co) -> None:
        self._value = value

    @property
    def value(self) -> A_co:
        return self._value

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        k = fiber._pop(ok=True)  # pyright: ignore[reportPrivateUsage]
        return k.on_ok(self.value, fiber) if k is not None else fiber._done(self)  # pyright: ignore[reportPrivateUsage]

    def __repr__(self) -> str:
        return f"Success({self.value!r})"


@final
class Failure(Effect[Never, E_co, Never]):
    __slots__ = ("cause",)
    __match_args__ = ("cause",)

    def __init__(self, cause: Cause[E_co]) -> None:
        self.cause = cause

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        cause: Cause[Any] = fiber.annotate_failure(self.cause)
        k = fiber._pop(ok=False)  # pyright: ignore[reportPrivateUsage]
        if fiber.interrupted is not None and fiber.interruptible:
            # Interrupted: skip every handler until something masks the fiber (a finalizer frame
            # does, as it's popped). Recovering from an interrupt must not be possible.
            # Effect v4: internal/core.ts:601-629
            skipped = False
            while k is not None and fiber.interruptible:
                skipped = skipped or not k.restoring
                k = fiber._pop(ok=False)  # pyright: ignore[reportPrivateUsage]
            if skipped:
                cause = cause.without_fails()
            cause = append_interrupts(cause, fiber.take_interrupt())
        return k.on_err(cause, fiber) if k is not None else fiber._done(Failure(cause))  # pyright: ignore[reportPrivateUsage]

    def __repr__(self) -> str:
        return f"Failure({self.cause!r})"


def append_interrupts[E](cause: Cause[E], interrupts: Cause[object]) -> Cause[E]:
    """Merge pending signals by interruptor and backing annotation map identity.

    General Cause combination can call user equality while the fiber is unwinding.
    This operation only compares interrupt IDs and never compares reason payloads
    or annotation values (internal/core.ts:332-345).
    """
    reasons = list(cause.reasons)
    for reason in interrupts.reasons:
        if isinstance(reason, Interrupt) and not any(
            isinstance(previous, Interrupt)
            and previous.annotations is reason.annotations
            and _same_interruptor(previous.by, reason.by)
            for previous in reasons
        ):
            reasons.append(reason)
    return cause if len(reasons) == len(cause.reasons) else Cause(tuple(reasons))


def _same_interruptor(left: int | None, right: int | None) -> bool:
    return left is right or (
        left is not None and right is not None and int.__eq__(left, right) is True
    )


type Exit[A, E] = Success[A] | Failure[E]

EXIT_TYPE_ID: Final = "~effect/Exit"
setattr(Success, EXIT_TYPE_ID, EXIT_TYPE_ID)
setattr(Failure, EXIT_TYPE_ID, EXIT_TYPE_ID)

UNIT: Success[None] = Success(None)


# ================================================================================================
# Other nodes
# ================================================================================================


@final
class Sync(Effect[A_co, Never, Never]):
    __slots__ = ("thunk",)

    def __init__(self, thunk: Callable[[], A_co]) -> None:
        self.thunk = thunk

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        # Delivered in this operation (internal/effect.ts:1033-1042); a raise -> Die.
        return fiber.continue_with(self.thunk())


@final
class Suspend(Effect[A_co, E_co, R_co]):
    __slots__ = ("thunk",)

    def __init__(self, thunk: Callable[[], Effect[A_co, E_co, R_co]]) -> None:
        self.thunk = thunk

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        return self.thunk()


@final
class SuspendExit(Effect[A_co, E_co, R_co]):
    """Queue.ts:2042-2049: deliver a terminal result in the thunk's own step."""

    __slots__ = ("thunk",)

    def __init__(self, thunk: Callable[[], Effect[A_co, E_co, R_co]]) -> None:
        self.thunk = thunk

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        effect = self.thunk()
        if type(effect) in (Success, Failure):
            return effect._eval(fiber)
        return effect


@final
class WithFiber(Effect[A_co, E_co, R_co]):
    __slots__ = ("f",)

    def __init__(self, f: Callable[[AnyFiber], Effect[A_co, E_co, R_co]]) -> None:
        self.f = f

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        return self.f(fiber)


fiber_id: Effect[int, Never, Never] = WithFiber(lambda fiber: succeed(fiber.id))
"""The executing fiber's id, read on every run (Effect v4 internal/effect.ts:1196-1204)."""


@final
class YieldNow(Effect[None, Never, Never]):
    __slots__ = ()

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        fiber.yield_now(UNIT)
        return None


type Resume[A, E, R] = Callable[[Effect[A, E, R]], None]
type Register[A, E, R] = Callable[[Resume[A, E, R]], Effect[Any, Any, Any] | None]


class Park:
    """One parked Async or queued step. ``done`` flips once: by resume or the queued step, or by
    an interrupt that got there first."""

    __slots__ = ("done", "registering", "sync")

    def __init__(self) -> None:
        self.done = False
        self.registering = True
        self.sync: AnyEffect | None = None


@final
class Async(Effect[A_co, E_co, R_co]):
    """Suspend the fiber. ``register(resume)`` starts the work and may return a cancel effect.

    resume(effect) continues the fiber with that effect. Only the first call counts.
    Effect v4: internal/effect.ts:1206-1273
    """

    __slots__ = ("register",)

    def __init__(self, register: Register[A_co, E_co, R_co]) -> None:
        self.register = register

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        park = Park()

        def resume(eff: Effect[A_co, E_co, R_co]) -> None:
            fiber.resume_async(park, eff)

        cancel = self.register(resume)
        park.registering = False
        if park.sync is not None:
            return park.sync
        fiber._park(park)  # pyright: ignore[reportPrivateUsage]
        if cancel is not None:
            fiber.stack.append(_AsyncCancel(cancel))
        return None


# ================================================================================================
# Frames
# ================================================================================================

OK, ERR, ANY = 1, 2, 4


class Frame:
    __slots__ = ()
    kind: ClassVar[int] = 0
    restoring: ClassVar[bool] = False  # True = bookkeeping, not a user handler

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        raise NotImplementedError

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        raise NotImplementedError

    def on_any(self, fiber: AnyFiber, ok: bool) -> AnyEffect | None:
        return None


@final
class Then(Frame):
    """Whatever arrives, continue with ``eff``. Produced when an on_any hook takes over."""

    __slots__ = ("eff",)
    kind = OK | ERR
    restoring = True

    def __init__(self, eff: AnyEffect) -> None:
        self.eff = eff

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        return self.eff

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        return self.eff


@final
class OnSuccess(Effect[A_co, E_co, R_co], Frame):
    __slots__ = ("eff", "f")
    kind = OK

    def __init__(self, eff: AnyEffect, f: Callable[[Any], AnyEffect]) -> None:
        self.eff = eff
        self.f = f

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        fiber.stack.append(self)
        return self.eff

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        return self.f(value)


@final
class OnFailure(Effect[A_co, E_co, R_co], Frame):
    __slots__ = ("eff", "f")
    kind = ERR

    def __init__(self, eff: AnyEffect, f: Callable[[Cause[Any]], AnyEffect]) -> None:
        self.eff = eff
        self.f = f

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        fiber.stack.append(self)
        return self.eff

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        return self.f(cause)


@final
class ExitFrame(Effect[Any, Never, R_co], Frame):
    """``exit_``'s frame: either outcome of ``eff`` becomes the success value, as an Exit. Not a
    restoring frame, so an interrupt delivered while interruptible skips it like any other
    handler (``Failure._eval``). Effect v4: exitPrimitive, internal/effect.ts:3876-3889."""

    __slots__ = ("eff",)
    kind = OK | ERR

    def __init__(self, eff: AnyEffect) -> None:
        self.eff = eff

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        fiber.stack.append(self)
        return self.eff

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        return fiber.succeed_with(Success(value))

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        return fiber.succeed_with(Failure(cause))


@final
class PureCont(Effect[Any, Any, Any], Frame):
    """A continuation that computes its outcome without running an effect: ``f`` returns an
    Exit. A Success goes on to the next continuation in this same operation through
    ``Fiber.succeed_with``; a Failure goes back to the loop. Effect v4: mapCont, succeedPayload
    and matchSuccess / Match / MatchCause, internal/effect.ts:1579-1602, :3686-3725."""

    __slots__ = ("eff", "f")
    kind = OK

    def __init__(self, eff: AnyEffect, f: Callable[[Any], Exit[Any, Any]]) -> None:
        self.eff = eff
        self.f = f

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        fiber.stack.append(self)
        return self.eff

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        outcome = self.f(value)
        return fiber.succeed_with(outcome.value) if isinstance(outcome, Success) else outcome


def _mask_while_popping(fiber: AnyFiber) -> None:
    """Make the fiber uninterruptible for the handler about to run; restore it afterwards."""
    if fiber.interruptible:
        fiber.interruptible = False
        fiber.stack.append(RESTORE_INTERRUPTIBLE)


@final
class OnExit(Effect[A_co, E_co, R_co], Frame):
    """Run ``f(exit, fiber)`` after ``eff`` however it ends, uninterruptibly, then re-emit the exit.

    on_any masks the fiber as the frame is popped. That is what stops Failure's skip-loop from
    skipping this frame when the fiber is being interrupted. ``f`` returns the finalizer effect,
    or None when its work is already done (upstream's ``| undefined``). It gets the fiber for
    on_exit_with_dispatcher; everything else builds through OnExit.of.
    Effect v4: internal/effect.ts:4270-4319
    """

    __slots__ = ("eff", "f")
    kind = OK | ERR | ANY

    def __init__(
        self, eff: AnyEffect, f: Callable[[Exit[Any, Any], AnyFiber], AnyEffect | None]
    ) -> None:
        self.eff = eff
        self.f = f

    @staticmethod
    def of(eff: AnyEffect, f: Callable[[Exit[Any, Any]], AnyEffect]) -> OnExit[Any, Any, Any]:
        return OnExit(eff, lambda exit_, _fiber: f(exit_))

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        fiber.stack.append(self)
        return self.eff

    def on_any(self, fiber: AnyFiber, ok: bool) -> AnyEffect | None:
        _mask_while_popping(fiber)
        return None

    def _finalizer(self, exit_: Exit[Any, Any], fiber: AnyFiber) -> AnyEffect | None:
        try:
            return self.f(exit_, fiber)
        except BaseException as e:  # f raised instead of returning: a defect of the finalizer
            cause = Cause.interrupt() if isinstance(e, asyncio.CancelledError) else Cause.die(e)
            return Failure(cause)

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        exit_ = Success(value)
        fin = self._finalizer(exit_, fiber)
        return exit_ if fin is None else OnSuccess(fin, lambda _: exit_)

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        exit_: Failure[Any] = Failure(cause)
        fin = self._finalizer(exit_, fiber)
        if fin is None:
            return exit_
        # a failing finalizer adds its cause to the original, then defects are elected
        # (combineFinalizerCause, internal/effect.ts:4069-4075)
        combined: AnyEffect = OnFailure(fin, lambda c2: Failure((cause + c2).elect_defects()))
        return OnSuccess(combined, lambda _: exit_)


def on_exit_with_dispatcher[A, E, R](
    eff: Effect[A, E, R], f: Callable[[Exit[A, E], SchedulerDispatcher], None]
) -> Effect[A, E, R]:
    """Run the synchronous ``f(exit, dispatcher)`` as the frame pops, masked, with the running
    fiber's dispatcher: upstream onExitPrimitive with a callback that returns undefined and reads
    getCurrentFiber() (internal/effect.ts:4270-4319; Semaphore.ts:365-368). Work ``f`` queues on
    the dispatcher is published in the same step as its state changes. A raising ``f`` is a
    defect, combined like any failing finalizer (OnExit)."""

    def run(exit_: Exit[Any, Any], fiber: AnyFiber) -> None:
        f(exit_, fiber.current_dispatcher)

    return OnExit(eff, run)


@final
class SetInterruptible(Frame):
    """Restore interruptibility when popped; deliver an interrupt that waited for it."""

    __slots__ = ("value",)
    kind = ANY
    restoring = True

    def __init__(self, value: bool) -> None:
        self.value = value

    def on_any(self, fiber: AnyFiber, ok: bool) -> AnyEffect | None:
        fiber.interruptible = self.value
        if self.value and fiber.interrupted is not None:
            return Failure(fiber.take_interrupt())
        return None


RESTORE_INTERRUPTIBLE = SetInterruptible(True)
RESTORE_UNINTERRUPTIBLE = SetInterruptible(False)


@final
class RestoreContext(Frame):
    """Put back the context from before update_context, however the effect ends (on_any runs
    on success, failure, and when an interrupt skips the frame)."""

    __slots__ = ("context",)
    kind = ANY
    restoring = True

    def __init__(self, context: ContextMap) -> None:
        self.context = context

    def on_any(self, fiber: AnyFiber, ok: bool) -> AnyEffect | None:
        fiber.swap_context(self.context)
        return None


@final
class _AsyncCancel(Frame):
    """Sits under a parked Async. If the fiber is interrupted while parked, run the cancel effect
    (masked) before the interrupt continues upward. Passes successes straight through."""

    __slots__ = ("cancel",)
    kind = ERR | ANY
    restoring = True

    def __init__(self, cancel: AnyEffect) -> None:
        self.cancel = cancel

    def on_any(self, fiber: AnyFiber, ok: bool) -> AnyEffect | None:
        _mask_while_popping(fiber)
        return None

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        if not cause.is_interrupted:
            return Failure(cause)
        # asyncFinalizer uses combineFinalizerCause: original interrupt first,
        # then cancellation failures, electing typed failures when a defect exists.
        finalizer: AnyEffect = OnFailure(
            self.cancel, lambda cleanup: Failure((cause + cleanup).elect_defects())
        )
        return OnSuccess(finalizer, lambda _: Failure(cause))


@final
class GenFrame(Effect[Any, Any, Any], Frame):
    """Drives a generator: send each success in, run whatever it yields next.

    A failure never re-enters the generator (no .throw(), like Effect v4 internal/effect.ts:1487).
    Python adaptation: upstream never closes the iterator, so a JS ``finally`` doesn't run on
    failure. We .close() it so ``finally`` blocks run now rather than at garbage collection. If
    that cleanup raises (or yields: Python then raises RuntimeError), the original cause is kept
    and the error is added as a defect, the rule for a failing finalizer (combineFinalizerCause,
    :4069-4075); see _CloseFailed and tests/test_gen_cleanup.py.
    """

    __slots__ = ("gen",)
    kind = OK | ANY

    def __init__(self, gen: Generator[AnyEffect, Any, Any]) -> None:
        self.gen = gen

    def _eval(self, fiber: AnyFiber) -> AnyEffect | None:
        return self.on_ok(None, fiber)

    def on_ok(self, value: Any, fiber: AnyFiber) -> AnyEffect | None:
        while True:
            try:
                nxt = self.gen.send(value)
            except StopIteration as stop:
                return Success(stop.value)
            if isinstance(nxt, Success):  # already done: skip the push/pop round trip
                value = nxt.value
                continue
            if not isinstance(nxt, Effect):  # pyright: ignore[reportUnnecessaryIsInstance]
                self.gen.close()
                raise TypeError(f"@gen body yielded {nxt!r}; use `yield from` on an Effect")
            fiber.stack.append(self)
            return nxt

    def on_any(self, fiber: AnyFiber, ok: bool) -> AnyEffect | None:
        if not ok:
            try:
                self.gen.close()
            except BaseException as e:  # cleanup defect, masked like OnExit
                _mask_while_popping(fiber)
                fiber.stack.append(_CloseFailed(e))
        return None


@final
class _CloseFailed(Frame):
    """Pushed by GenFrame.on_any while a failure pops it, and popped straight after by the same
    _pop: the failure that closed the generator, plus the cleanup's defect, defects elected.
    GenFrame's mask stops Failure's interrupt skip-loop here, so an Interrupt is kept too."""

    __slots__ = ("defect",)
    kind = ERR

    def __init__(self, defect: BaseException) -> None:
        self.defect = defect

    def on_err(self, cause: Cause[Any], fiber: AnyFiber) -> AnyEffect | None:
        cleanup = (
            Cause.interrupt()
            if isinstance(self.defect, asyncio.CancelledError)
            else Cause.die(self.defect)
        )
        return Failure((cause + cleanup).elect_defects())


# ================================================================================================
# Constructors
# ================================================================================================


def succeed[A](value: A) -> Effect[A, Never, Never]:
    return Success(value)


def fail[E](error: E) -> Effect[Never, E, Never]:
    return Failure(Cause.fail(error))


def fail_cause[E](cause: Cause[E]) -> Effect[Never, E, Never]:
    return Failure(cause)


def die(defect: object) -> Effect[Never, Never, Never]:
    """Die with the given payload. run_exit preserves it; run wraps non-exceptions."""
    return Failure(Cause.die(defect))


def sync[A](thunk: Callable[[], A]) -> Effect[A, Never, Never]:
    """A side effect. Exceptions it raises are defects (Die), not typed errors."""
    return Sync(thunk)


def suspend[A, E, R](thunk: Callable[[], Effect[A, E, R]]) -> Effect[A, E, R]:
    return Suspend(thunk)


def suspend_exit[A, E, R](thunk: Callable[[], Effect[A, E, R]]) -> Effect[A, E, R]:
    """Suspend lazily, delivering a returned Exit without another operation boundary.

    A destructive read can remove a value and return Success(value) without an
    intervening budget yield or pending-interrupt check losing that value before
    its first consumer. Nonterminal effects are delegated normally. This does not
    mask waiting or roll back work after a continuation receives the result.
    """
    return SuspendExit(thunk)


def async_[A, E = Never, R = Never](register: Register[A, E, R]) -> Effect[A, E, R]:
    return Async(register)


def exit_[A, E, R](eff: Effect[A, E, R]) -> Effect[Exit[A, E], Never, R]:
    """Run ``eff`` and succeed with how it ended. An Exit passed in is the value as it is.
    Effect v4: exit, internal/effect.ts:3873-3874."""
    if isinstance(eff, (Success, Failure)):
        return Success(eff)
    return ExitFrame(eff)


yield_now: Effect[None, Never, Never] = YieldNow()
never: Effect[Never, Never, Never] = Async(lambda _resume: None)


def attempt[A, X: BaseException](
    thunk: Callable[[], A] | Callable[[], Awaitable[A]],
    catch: type[X] | tuple[type[X], ...] = (),
) -> Effect[A, X, Never]:
    """Call sync or async code. Exceptions of type ``catch`` become typed failures; others, defects.

    An awaitable result runs as an asyncio task; interrupting the fiber cancels the task and waits
    for it to finish.
    """

    def start() -> AnyEffect:
        try:
            out = thunk()
        except catch as e:
            return Failure(Cause.fail(e))
        if inspect.isawaitable(out):
            return _await(cast(Awaitable[A], out), catch)
        return Success(out)

    return Suspend(start)


def from_async[A](thunk: Callable[[], Awaitable[A]]) -> Effect[A, Never, Never]:
    return attempt(thunk)  # no exception is expected: all of them are defects


def _await(
    aw: Awaitable[Any], catch: type[BaseException] | tuple[type[BaseException], ...]
) -> AnyEffect:
    def register(resume: Resume[Any, Any, Any]) -> AnyEffect:
        task = asyncio.ensure_future(aw)

        def done(t: asyncio.Future[Any]) -> None:
            if t.cancelled():
                resume(Failure(Cause.interrupt()))
            elif (e := t.exception()) is not None:
                resume(Failure(Cause.fail(e) if isinstance(e, catch) else Cause.die(e)))
            else:
                resume(Success(t.result()))

        task.add_done_callback(done)

        def cancel_and_wait(resume_cancel: Resume[None, Never, Never]) -> None:
            task.cancel()
            task.add_done_callback(lambda _: resume_cancel(UNIT))

        return Async(cancel_and_wait)

    return Async(register)


# ================================================================================================
# Interruptibility
# ================================================================================================


def uninterruptible[A, E, R](eff: Effect[A, E, R]) -> Effect[A, E, R]:
    def go(fiber: AnyFiber) -> AnyEffect:
        if fiber.interruptible:
            fiber.interruptible = False
            fiber.stack.append(RESTORE_INTERRUPTIBLE)
        return eff

    return WithFiber(go)


def interruptible[A, E, R](eff: Effect[A, E, R]) -> Effect[A, E, R]:
    def go(fiber: AnyFiber) -> AnyEffect:
        if fiber.interruptible:
            return eff
        fiber.interruptible = True
        fiber.stack.append(RESTORE_UNINTERRUPTIBLE)
        if fiber.interrupted is not None:
            return Failure(fiber.take_interrupt())
        return eff

    return WithFiber(go)


@final
class Restore:
    """Passed to uninterruptible_mask's body: puts back the interruptibility from outside."""

    __slots__ = ("was",)

    def __init__(self, was: bool) -> None:
        self.was = was

    def __call__[A, E, R](self, eff: Effect[A, E, R]) -> Effect[A, E, R]:
        return interruptible(eff) if self.was else eff


def uninterruptible_mask[A, E, R](body: Callable[[Restore], Effect[A, E, R]]) -> Effect[A, E, R]:
    """Run ``body`` uninterruptibly, except the parts it wraps in ``restore(...)``.

    The acquire/use/release shape: acquire and release can't be interrupted halfway; use can.
    """

    def go(fiber: AnyFiber) -> AnyEffect:
        was = fiber.interruptible
        if was:
            fiber.interruptible = False
            fiber.stack.append(RESTORE_INTERRUPTIBLE)
        return body(Restore(was))

    return WithFiber(go)


# ================================================================================================
# Context
# ================================================================================================


def update_context[A, E, R](
    eff: Effect[A, E, R], f: Callable[[ContextMap], ContextMap]
) -> Effect[A, E, R]:
    """Run ``eff`` with the context ``f(current)``; the current one comes back on every exit.

    The new context is a read-only copy of what f returns, so changing that mapping later can't
    reach the fiber. Swap and restore frame happen in one step, like ``uninterruptible``: no
    interrupt can land between them. If f raises, nothing changed and the raise is a defect.
    R is unchanged; context.provide is what removes services from R.
    Effect v4: internal/effect.ts:2269-2293 (updateContext).
    """

    def go(fiber: AnyFiber) -> AnyEffect:
        old = fiber.swap_context(MappingProxyType(dict(f(fiber.context))))
        fiber.stack.append(RestoreContext(old))
        return eff

    return WithFiber(go)


# ================================================================================================
# Error handling and finalization
#
# Methods and data-first calls know the source error type. Curried calls bind callbacks before
# seeing the source, so annotate a callback when its input is otherwise unknown. catch_tag can
# infer the handler input from the class, and catch_all defaults an untyped handler input to Any.
# ================================================================================================


def _recover_first[T](cause: Cause[Any], on_error: Callable[[Any], T]) -> T | Failure[Any]:
    """Hand the first typed failure to ``on_error`` unless a defect is present; then every
    non-Done failure is elected to a defect and nothing recovers. An interrupt does not block
    recovery. A cause without any Fail passes through as the same object.
    Effect v4: findRecoverableError, internal/effect.ts:184-200."""
    if cause.defects:
        return Failure(cause.elect_defects())
    failures = cause.failures
    return on_error(failures[0]) if failures else Failure(cause)


def _catch_all(eff: AnyEffect, handler: Callable[[Any], AnyEffect]) -> AnyEffect:
    return OnFailure(eff, lambda cause: _recover_first(cause, handler))


def _catch_filtered[A, E, R, B, E2, R2](
    eff: Effect[A, E, R],
    select: Callable[[E], Effect[B, E2, R2] | None],
    or_else: Callable[[E], Effect[B, E2, R2]] | None,
) -> Effect[A | B, E | E2, R | R2]:
    def on_failure(cause: Cause[E]) -> Effect[B, E | E2, R2]:
        def recover(error: E) -> Effect[B, E | E2, R2]:
            selected = select(error)
            if selected is not None:
                return selected
            return Failure(cause) if or_else is None else or_else(error)

        return _recover_first(cause, recover)

    return OnFailure(eff, on_failure)


def _unit(_: object) -> Success[None]:
    return UNIT


def _map_fails(cause: Cause[Any], f: Callable[[Any], object]) -> Cause[Any]:
    """Every Fail's error through ``f``, in place and without dedupe; a cause without a Fail is
    returned as the same object. Effect v4: causeMap, internal/effect.ts:271-287."""
    if not cause.failures:
        return cause
    return Cause(tuple(Fail(f(r.error)) if isinstance(r, Fail) else r for r in cause.reasons))


def _tap_first_fail(cause: Cause[Any], f: Callable[[Any], AnyEffect]) -> AnyEffect:
    failures = cause.failures
    if not failures:
        return Failure(cause)
    return OnSuccess(f(failures[0]), lambda _: Failure(cause))


def _match_exit(
    eff: AnyEffect,
    on_failure: Callable[[Cause[Any]], AnyEffect],
    on_success: Callable[[Any], AnyEffect],
) -> AnyEffect:
    """matchCauseEffect without a new frame: ``exit_`` turns the outcome into a value, then one
    continuation picks an arm. No handler sits above either arm, so they are isolated, and an
    interrupt skips both like any non-restoring handler (internal/effect.ts:3637-3667)."""

    return OnSuccess(exit_(eff), _arm(on_failure, on_success))


def _arm[T](
    on_failure: Callable[[Cause[Any]], T], on_success: Callable[[Any], T]
) -> Callable[[Exit[Any, Any]], T]:
    def arm(outcome: Exit[Any, Any]) -> T:
        if isinstance(outcome, Success):
            return on_success(outcome.value)
        return on_failure(outcome.cause)

    return arm


# The no-extra-services overloads avoid an unsolved R | R2 when both are Never.
# Curried signatures bind callback inputs first and infer the remaining channels on application.
class _CatchAll[E, B, E2, R2](Protocol):
    def __call__[A, R](self, eff: Effect[A, E, R], /) -> Effect[A | B, E2, R | R2]: ...


@overload
def catch_all[A, E, B, E2 = Never, R = Never](
    eff: Effect[A, E, R], handler: Callable[[E], Effect[B, E2, Never]], /
) -> Effect[A | B, E2, R]: ...
@overload
def catch_all[A, E, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R], handler: Callable[[E], Effect[B, E2, R2]], /
) -> Effect[A | B, E2, R | R2]: ...
@overload
def catch_all[B, E = Any, E2 = Never, R2 = Never](
    handler: Callable[[E], Effect[B, E2, R2]],
) -> _CatchAll[E, B, E2, R2]: ...
def catch_all(handler: Any, f: Any = None) -> Any:
    if f is not None:
        return handler.catch_all(f)

    def apply(source: AnyEffect) -> AnyEffect:
        return source.catch_all(handler)

    return apply


@overload
def map_error[A, E, R, E2](eff: Effect[A, E, R], f: Callable[[E], E2], /) -> Effect[A, E2, R]: ...
@overload
def map_error[A, E, R, E2](
    f: Callable[[E], E2], /
) -> Callable[[Effect[A, E, R]], Effect[A, E2, R]]: ...
def map_error(eff: Any, f: Any = None, /) -> Any:
    if f is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.map_error(eff)

        return apply
    return eff.map_error(f)


@overload
def or_else_succeed[A, E, R, B](
    eff: Effect[A, E, R], f: Callable[[E], B], /
) -> Effect[A | B, Never, R]: ...
@overload
def or_else_succeed[A, E, R, B](
    f: Callable[[E], B], /
) -> Callable[[Effect[A, E, R]], Effect[A | B, Never, R]]: ...
def or_else_succeed(eff: Any, f: Any = None, /) -> Any:
    if f is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.or_else_succeed(eff)

        return apply
    return eff.or_else_succeed(f)


class _TapError[E, E2, R2](Protocol):
    def __call__[A, R](self, eff: Effect[A, E, R], /) -> Effect[A, E | E2, R | R2]: ...


@overload
def tap_error[A, E, B, E2 = Never, R = Never](
    eff: Effect[A, E, R], f: Callable[[E], Effect[B, E2, Never]], /
) -> Effect[A, E | E2, R]: ...
@overload
def tap_error[A, E, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R], f: Callable[[E], Effect[B, E2, R2]], /
) -> Effect[A, E | E2, R | R2]: ...
@overload
def tap_error[E, B, E2 = Never, R2 = Never](
    f: Callable[[E], Effect[B, E2, R2]], /
) -> _TapError[E, E2, R2]: ...
def tap_error(eff: Any, f: Any = None, /) -> Any:
    if f is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.tap_error(eff)

        return apply
    return eff.tap_error(f)


@overload
def tap_cause[A, E, B, E2 = Never, R = Never](
    eff: Effect[A, E, R], f: Callable[[Cause[E]], Effect[B, E2, Never]], /
) -> Effect[A, E | E2, R]: ...
@overload
def tap_cause[A, E, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R], f: Callable[[Cause[E]], Effect[B, E2, R2]], /
) -> Effect[A, E | E2, R | R2]: ...
@overload
def tap_cause[E, B, E2 = Never, R2 = Never](
    f: Callable[[Cause[E]], Effect[B, E2, R2]], /
) -> _TapError[E, E2, R2]: ...
def tap_cause(eff: Any, f: Any = None, /) -> Any:
    if f is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.tap_cause(eff)

        return apply
    return eff.tap_cause(f)


@overload
def map_both[A, E, R, B, E2](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[E], E2],
    on_success: Callable[[A], B],
) -> Effect[B, E2, R]: ...
@overload
def map_both[A, E, R, B, E2](
    *,
    on_failure: Callable[[E], E2],
    on_success: Callable[[A], B],
) -> Callable[[Effect[A, E, R]], Effect[B, E2, R]]: ...
def map_both(
    eff: AnyEffect | None = None,
    /,
    *,
    on_failure: Callable[[Any], Any],
    on_success: Callable[[Any], Any],
) -> Any:
    if eff is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.map_both(on_failure=on_failure, on_success=on_success)

        return apply
    return eff.map_both(on_failure=on_failure, on_success=on_success)


@overload
def match[A, E, R, B](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[E], B],
    on_success: Callable[[A], B],
) -> Effect[B, Never, R]: ...
@overload
def match[A, E, R, B](
    *,
    on_failure: Callable[[E], B],
    on_success: Callable[[A], B],
) -> Callable[[Effect[A, E, R]], Effect[B, Never, R]]: ...
def match(
    eff: AnyEffect | None = None,
    /,
    *,
    on_failure: Callable[[Any], Any],
    on_success: Callable[[Any], Any],
) -> Any:
    if eff is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.match(on_failure=on_failure, on_success=on_success)

        return apply
    return eff.match(on_failure=on_failure, on_success=on_success)


@overload
def match_cause[A, E, R, B](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[Cause[E]], B],
    on_success: Callable[[A], B],
) -> Effect[B, Never, R]: ...
@overload
def match_cause[A, E, R, B](
    *,
    on_failure: Callable[[Cause[E]], B],
    on_success: Callable[[A], B],
) -> Callable[[Effect[A, E, R]], Effect[B, Never, R]]: ...
def match_cause(
    eff: AnyEffect | None = None,
    /,
    *,
    on_failure: Callable[[Any], Any],
    on_success: Callable[[Any], Any],
) -> Any:
    if eff is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.match_cause(on_failure=on_failure, on_success=on_success)

        return apply
    return eff.match_cause(on_failure=on_failure, on_success=on_success)


@overload
def match_effect[A, E, B, E2 = Never, R = Never](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[E], Effect[B, E2, Never]],
    on_success: Callable[[A], Effect[B, E2, Never]],
) -> Effect[B, E2, R]: ...
@overload
def match_effect[A, E, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[E], Effect[B, E2, R2]],
    on_success: Callable[[A], Effect[B, E2, R2]],
) -> Effect[B, E2, R | R2]: ...
@overload
def match_effect[A, E, B, E2 = Never, R = Never](
    *,
    on_failure: Callable[[E], Effect[B, E2, Never]],
    on_success: Callable[[A], Effect[B, E2, Never]],
) -> Callable[[Effect[A, E, R]], Effect[B, E2, R]]: ...
@overload
def match_effect[A, E, B, E2 = Never, R2 = Never, R = Never](
    *,
    on_failure: Callable[[E], Effect[B, E2, R2]],
    on_success: Callable[[A], Effect[B, E2, R2]],
) -> Callable[[Effect[A, E, R]], Effect[B, E2, R | R2]]: ...
def match_effect(
    eff: AnyEffect | None = None,
    /,
    *,
    on_failure: Callable[[Any], Any],
    on_success: Callable[[Any], Any],
) -> Any:
    if eff is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.match_effect(on_failure=on_failure, on_success=on_success)

        return apply
    return eff.match_effect(on_failure=on_failure, on_success=on_success)


@overload
def match_cause_effect[A, E, B, E2 = Never, R = Never](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[Cause[E]], Effect[B, E2, Never]],
    on_success: Callable[[A], Effect[B, E2, Never]],
) -> Effect[B, E2, R]: ...
@overload
def match_cause_effect[A, E, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R],
    /,
    *,
    on_failure: Callable[[Cause[E]], Effect[B, E2, R2]],
    on_success: Callable[[A], Effect[B, E2, R2]],
) -> Effect[B, E2, R | R2]: ...
@overload
def match_cause_effect[A, E, B, E2 = Never, R = Never](
    *,
    on_failure: Callable[[Cause[E]], Effect[B, E2, Never]],
    on_success: Callable[[A], Effect[B, E2, Never]],
) -> Callable[[Effect[A, E, R]], Effect[B, E2, R]]: ...
@overload
def match_cause_effect[A, E, B, E2 = Never, R2 = Never, R = Never](
    *,
    on_failure: Callable[[Cause[E]], Effect[B, E2, R2]],
    on_success: Callable[[A], Effect[B, E2, R2]],
) -> Callable[[Effect[A, E, R]], Effect[B, E2, R | R2]]: ...
def match_cause_effect(
    eff: AnyEffect | None = None,
    /,
    *,
    on_failure: Callable[[Any], Any],
    on_success: Callable[[Any], Any],
) -> Any:
    if eff is None:

        def apply(source: AnyEffect) -> AnyEffect:
            return source.match_cause_effect(on_failure=on_failure, on_success=on_success)

        return apply
    return eff.match_cause_effect(on_failure=on_failure, on_success=on_success)


@overload
def ignore[R](eff: Effect[object, object, R], /) -> Effect[None, Never, R]: ...
@overload
def ignore[R]() -> Callable[[Effect[object, object, R]], Effect[None, Never, R]]: ...
def ignore[R](
    eff: Effect[object, object, R] | None = None, /
) -> Effect[None, Never, R] | Callable[[Effect[object, object, R]], Effect[None, Never, R]]:
    def apply(source: Effect[object, object, R]) -> Effect[None, Never, R]:
        return source.ignore()

    return apply if eff is None else eff.ignore()


@final
class catch_cause[B, E2, R2]:
    """See the whole Cause (failures, defects). Interrupts can't be caught."""

    __slots__ = ("handler",)

    def __init__(self, handler: Callable[[Cause[Any]], Effect[B, E2, R2]]) -> None:
        self.handler = handler

    def __call__[A, R](self, eff: Effect[A, Any, R]) -> Effect[A | B, E2, R | R2]:
        return OnFailure(eff, self.handler)


@final
class CatchTagCase(Generic[A_co, E_co, R_co]):
    """A class and its handler, with the input type checked when the case is built."""

    __slots__ = ("apply",)

    def __init__[X](
        self,
        classes: _TagClasses[X],
        handler: Callable[[X], Effect[A_co, E_co, R_co]],
    ) -> None:
        def apply(error: object) -> Effect[A_co, E_co, R_co] | None:
            return handler(error) if isinstance(error, classes) else None

        self.apply: Final[Callable[[object], Effect[A_co, E_co, R_co] | None]] = apply


class _CatchTag[B, E2, R2](Protocol):
    def __call__[A, E, R](self, eff: Effect[A, E, R], /) -> Effect[A | B, E | E2, R | R2]: ...


class _CatchSelected[E, B, E2, R2](Protocol):
    def __call__[A, R](self, eff: Effect[A, E, R], /) -> Effect[A | B, E | E2, R | R2]: ...


@overload
def catch_tag[A, E, X, B, E2 = Never, R = Never](
    eff: Effect[A, E, R],
    classes: _TagClasses[X],
    handler: Callable[[X], Effect[B, E2, Never]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, Never]] | None = None,
) -> Effect[A | B, E | E2, R]: ...
@overload
def catch_tag[A, E, X, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R],
    classes: _TagClasses[X],
    handler: Callable[[X], Effect[B, E2, R2]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, R2]] | None = None,
) -> Effect[A | B, E | E2, R | R2]: ...
@overload
def catch_tag[X, B, E2 = Never, R2 = Never](
    cls: _TagClasses[X],
    handler: Callable[[X], Effect[B, E2, R2]],
    *,
    or_else: None = None,
) -> _CatchTag[B, E2, R2]: ...
@overload
def catch_tag[E, X, B, E2 = Never, R2 = Never](
    cls: _TagClasses[X],
    handler: Callable[[X], Effect[B, E2, R2]],
    *,
    or_else: Callable[[E], Effect[B, E2, R2]] | None,
) -> _CatchSelected[E, B, E2, R2]: ...
def catch_tag(cls: Any, handler: Any, f: Any = None, *, or_else: Any = None) -> Any:
    """Match a class against the first recoverable error. A miss can retain the whole cause."""
    if f is not None:
        return cls.catch_tag(handler, f, or_else=or_else)

    def apply(source: AnyEffect) -> AnyEffect:
        return source.catch_tag(cls, handler, or_else=or_else)

    return apply


@overload
def catch_if[A, E, X, B, E2 = Never, R = Never](
    eff: Effect[A, E, R],
    predicate: Callable[[E], TypeGuard[X]],
    handler: Callable[[X], Effect[B, E2, Never]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, Never]] | None = None,
) -> Effect[A | B, E | E2, R]: ...
@overload
def catch_if[A, E, X, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R],
    predicate: Callable[[E], TypeGuard[X]],
    handler: Callable[[X], Effect[B, E2, R2]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, R2]] | None = None,
) -> Effect[A | B, E | E2, R | R2]: ...
@overload
def catch_if[A, E, B, E2 = Never, R = Never](
    eff: Effect[A, E, R],
    predicate: Callable[[E], bool],
    handler: Callable[[E], Effect[B, E2, Never]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, Never]] | None = None,
) -> Effect[A | B, E | E2, R]: ...
@overload
def catch_if[A, E, B, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R],
    predicate: Callable[[E], bool],
    handler: Callable[[E], Effect[B, E2, R2]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, R2]] | None = None,
) -> Effect[A | B, E | E2, R | R2]: ...
@overload
def catch_if[E, X, B, E2 = Never, R2 = Never](
    predicate: Callable[[E], TypeGuard[X]],
    handler: Callable[[X], Effect[B, E2, R2]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, R2]] | None = None,
) -> _CatchSelected[E, B, E2, R2]: ...
@overload
def catch_if[E, B, E2 = Never, R2 = Never](
    predicate: Callable[[E], bool],
    handler: Callable[[E], Effect[B, E2, R2]],
    /,
    *,
    or_else: Callable[[E], Effect[B, E2, R2]] | None = None,
) -> _CatchSelected[E, B, E2, R2]: ...
def catch_if(first: Any, second: Any, handler: Any = None, /, *, or_else: Any = None) -> Any:
    if handler is not None:
        return first.catch_if(second, handler, or_else=or_else)

    def apply(source: AnyEffect) -> AnyEffect:
        return source.catch_if(first, second, or_else=or_else)

    return apply


@overload
def catch_tags[A, E, B = Never, E2 = Never, R = Never](
    eff: Effect[A, E, R],
    /,
    *cases: CatchTagCase[B, E2, Never],
    or_else: Callable[[E], Effect[B, E2, Never]] | None = None,
) -> Effect[A | B, E | E2, R]: ...
@overload
def catch_tags[A, E, B = Never, E2 = Never, R2 = Never, R = Never](
    eff: Effect[A, E, R],
    /,
    *cases: CatchTagCase[B, E2, R2],
    or_else: Callable[[E], Effect[B, E2, R2]] | None = None,
) -> Effect[A | B, E | E2, R | R2]: ...
@overload
def catch_tags[B = Never, E2 = Never, R2 = Never](
    *cases: CatchTagCase[B, E2, R2],
    or_else: None = None,
) -> _CatchTag[B, E2, R2]: ...
@overload
def catch_tags[E, B = Never, E2 = Never, R2 = Never](
    *cases: CatchTagCase[B, E2, R2],
    or_else: Callable[[E], Effect[B, E2, R2]] | None,
) -> _CatchSelected[E, B, E2, R2]: ...
def catch_tags(*args: Any, or_else: Any = None) -> Any:
    eff: Any = args[0] if args else None
    if args and isinstance(args[0], Effect):
        return eff.catch_tags(*args[1:], or_else=or_else)

    def apply(source: AnyEffect) -> AnyEffect:
        return source.catch_tags(*args, or_else=or_else)

    return apply


@final
class on_exit[R2 = Never, E2 = Never]:
    """Run ``f(exit)`` after the effect however it ends (success, failure, interrupt), masked."""

    __slots__ = ("f",)

    def __init__(self, f: Callable[[Exit[Any, Any]], Effect[Any, E2, R2]]) -> None:
        self.f = f

    def __call__[A, E, R](self, eff: Effect[A, E, R]) -> Effect[A, E | E2, R | R2]:
        return OnExit.of(eff, self.f)


def ensuring[R2](finalizer: Effect[Any, Never, R2]) -> on_exit[R2]:
    return on_exit(lambda _exit: finalizer)


def on_error[R2](f: Callable[[Cause[Any]], Effect[Any, Never, R2]]) -> on_exit[R2]:
    """Run ``f(cause)`` if the effect fails (interruption included), masked. Effect v4:
    onError, internal/effect.ts:4411-4425."""

    def finalizer(exit_: Exit[Any, Any]) -> Effect[Any, Never, R2]:
        return f(exit_.cause) if isinstance(exit_, Failure) else succeed(None)

    return on_exit(finalizer)


def on_interrupt[R2](f: Callable[[frozenset[int]], Effect[Any, Never, R2]]) -> on_exit[R2]:
    """Run ``f(interruptors)`` if the effect's cause holds an interruption, masked. The set holds
    the interrupting fiber ids that are known. Effect v4: onInterrupt, internal/effect.ts:4485-4499
    (causeFilterInterruptors, :224)."""

    def on_cause(cause: Cause[Any]) -> Effect[Any, Never, R2]:
        if not cause.is_interrupted:
            return succeed(None)
        ids = frozenset(
            r.by for r in cause.reasons if isinstance(r, Interrupt) and r.by is not None
        )
        return f(ids)

    return on_error(on_cause)


# ================================================================================================
# Composition
# ================================================================================================


def _tap(eff: AnyEffect, f: Callable[[Any], AnyEffect] | AnyEffect) -> AnyEffect:
    def cont(a: Any) -> AnyEffect:
        tapped = f(a) if callable(f) else f
        return PureCont(tapped, lambda _: Success(a))  # succeedPayload, internal/effect.ts:1609

    return OnSuccess(eff, cont)


@final
class tap[B, E2, R2]:
    """eff.pipe(tap(lambda a: ...)) or eff.pipe(tap(effect)): run after success, keep the value.
    Like catch_all, the function's parameter is Any; use the method for a typed parameter."""

    __slots__ = ("f",)

    def __init__(self, f: Callable[[Any], Effect[B, E2, R2]] | Effect[B, E2, R2]) -> None:
        self.f = f

    def __call__[A, E, R](self, eff: Effect[A, E, R]) -> Effect[A, E | E2, R | R2]:
        return _tap(eff, self.f)


# ================================================================================================
# Generators: Effect.gen
# ================================================================================================

type Do[A, E, R] = Generator[Effect[Any, E, R], Any, A]
"""Declared @gen body type (mypy needs it): ``def get(uid: int) -> Do[User, NotFound, Db]``"""


def gen[**P, A, E = Never, R = Never](
    f: Callable[P, Generator[Effect[Any, E, R], Any, A]],
) -> Callable[P, Effect[A, E, R]]:
    """Write effects as generator functions; pyright infers Effect[A, E, R] from the yields.

    @gen
    def greet(uid: str):
        users = yield from Users()
        user = yield from users.find(uid)
        return user.name
    """

    @wraps(f)
    def build(*args: P.args, **kwargs: P.kwargs) -> Effect[A, E, R]:
        return Suspend(lambda: GenFrame(f(*args, **kwargs)))

    return build


type _FnBody[A, E, R] = Effect[A, E, R] | Do[A, E, R]


class _FnDecorator(Protocol):
    def __call__[**P, A, E, R](
        self, body: Callable[P, _FnBody[A, E, R]], /
    ) -> Callable[P, Effect[A, E, R]]: ...


@overload
def fn[**P, A, E = Never, R = Never](
    body: Callable[P, _FnBody[A, E, R]], /
) -> Callable[P, Effect[A, E, R]]: ...
@overload
def fn(body: str, /) -> _FnDecorator: ...
def fn(body: Any, /) -> Any:
    """Decorate a lazy effect function with call and definition frames (Effect.fn)."""
    definition = _stack_site()
    if isinstance(body, str):
        def decorate[**P, A, E, R](
            f: Callable[P, _FnBody[A, E, R]], /
        ) -> Callable[P, Effect[A, E, R]]:
            return _traced_fn(f, body, definition)

        return decorate
    return _traced_fn(body, "Effect.fn", definition)


def _traced_fn[**P, A, E, R](
    body: Callable[P, _FnBody[A, E, R]], name: str, definition: str
) -> Callable[P, Effect[A, E, R]]:
    definition_name = f"{name} (definition)"

    @wraps(body)
    def build(*args: P.args, **kwargs: P.kwargs) -> Effect[A, E, R]:
        call = _stack_site()

        def start() -> Effect[A, E, R]:
            result = body(*args, **kwargs)
            return result if isinstance(result, Effect) else GenFrame(result)

        def with_frame(context: ContextMap) -> ContextMap:
            parent = StackFrame(definition_name, definition, context.get(STACK_FRAME_KEY))
            return {**context, STACK_FRAME_KEY: StackFrame(name, call, parent)}

        return update_context(Suspend(start), with_frame)

    return build


def _stack_site() -> str:
    # Skip this helper and its caller (fn or build). Store only formatted text.
    return "".join(format_list(extract_stack(limit=3)[:-2])).rstrip()
