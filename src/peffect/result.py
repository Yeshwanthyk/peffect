"""Result: a plain success-or-failure value, not an Effect (PARITY_PLAN P02 prerequisite R1).

Pinned Effect v4 Result.ts and internal/result.ts: `succeed(a)` is `Success(a)` with field
`.success`, `fail(e)` is `Failure(e)` with field `.failure`. These classes are unrelated to the
Exit cases `peffect.Success` / `peffect.Failure` (Effects in peffect.core), as upstream keeps
`Result.Success` apart from `Exit.Success`; reach them module-qualified
(`from peffect import result` then `result.Success`). Only the constructors, guards, getters and
`fromOption` are ported; the rest of Result.ts stays open in docs/parity/ledger.toml.

Open adaptations: equality and hashing use Python `==` / `hash` on the payload, not upstream's
`Equal.equals` / `Hash.hash` (as Option's Some); Results are not iterable (`SingleShotGen`
and `yield*` belong with Option's Do/gen slice); `toString` / `toJSON` are not ported.

peffect.option imports this module and this module imports peffect.option; each binds the other
as a module object (`import peffect.option as _option`) and reads its attributes only when a
function runs, so either can be imported first.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Never, TypeIs, cast, final

import peffect.option as _option


class _Immutable:
    """Shared immutability for the two cases: values are written once in `__init__`."""

    __slots__ = ()

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable: cannot set {name!r}")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable: cannot delete {name!r}")


@final
class Success[A](_Immutable):
    """internal/result.ts SuccessProto: a successful Result. Covariant like upstream's
    `Success<out A, out E>`: `success` is a read-only property, as Option's Some."""

    __slots__ = ("_success",)
    __match_args__ = ("success",)

    def __init__(self, success: A) -> None:
        object.__setattr__(self, "_success", success)

    @property
    def success(self) -> A:
        return self._success

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Success) and bool(
            self._success == cast(Success[object], other).success
        )

    def __hash__(self) -> int:
        return hash((Success, self._success))

    def __repr__(self) -> str:
        return f"Success({self._success!r})"


@final
class Failure[E](_Immutable):
    """internal/result.ts FailureProto: a failed Result, covariant in E."""

    __slots__ = ("_failure",)
    __match_args__ = ("failure",)

    def __init__(self, failure: E) -> None:
        object.__setattr__(self, "_failure", failure)

    @property
    def failure(self) -> E:
        return self._failure

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Failure) and bool(
            self._failure == cast(Failure[object], other).failure
        )

    def __hash__(self) -> int:
        return hash((Failure, self._failure))

    def __repr__(self) -> str:
        return f"Failure({self._failure!r})"


type Result[A, E] = Success[A] | Failure[E]


def succeed[A](success: A) -> Result[A, Never]:
    """Result.ts:288 `succeed`."""
    return Success(success)


def fail[E](failure: E) -> Result[Never, E]:
    """Result.ts:316 `fail`."""
    return Failure(failure)


def is_result(input: object) -> TypeIs[Result[object, object]]:
    """Result.ts:550 `isResult`: True only for this module's Success and Failure. Upstream checks
    a TypeId property; an Exit or any other object with a `success` field is not a Result."""
    return isinstance(input, Success | Failure)


def is_failure[A, E](self: Result[A, E]) -> TypeIs[Failure[E]]:
    """Result.ts:583 `isFailure`."""
    return isinstance(self, Failure)


def is_success[A, E](self: Result[A, E]) -> TypeIs[Success[A]]:
    """Result.ts:616 `isSuccess`."""
    return isinstance(self, Success)


def get_success[A](self: Result[A, object]) -> _option.Option[A]:
    """Result.ts:648 `getSuccess`; a success holding None is `Some(None)`."""
    return None if is_failure(self) else _option.Some(self.success)


def get_failure[E](self: Result[object, E]) -> _option.Option[E]:
    """Result.ts:680 `getFailure`."""
    return None if is_success(self) else _option.Some(self.failure)


def from_option[A, E](self: _option.Option[A], on_none: Callable[[], E]) -> Result[A, E]:
    """Result.ts:453 `fromOption`; `on_none` runs only when absent."""
    return fail(on_none()) if self is None else succeed(self.value)
