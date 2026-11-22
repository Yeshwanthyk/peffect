"""Type contracts for collection success, typed errors, and service requirements."""

from collections.abc import Iterable, Mapping
from typing import Never, assert_type

from peffect import Effect, Exit, Fiber, ManagedRuntime, Tag
from peffect.fiber import (
    AsyncFiberError,
    CancelRun,
    for_each,
    interrupt_all_as,
    interrupt_as,
    join_all,
    run_callback,
    run_sync,
    run_sync_exit,
)
from peffect.fiber import all as all_effects
from peffect.result import Result


class Left(Tag[int], key="typetests/fiber/Left"): ...


class Right(Tag[str], key="typetests/fiber/Right"): ...


class RequestError(Exception): ...


class BuildError(Exception): ...


def heterogeneous(
    left: Effect[int, RequestError, Left],
    right: Effect[str, KeyError, Right],
) -> None:
    assert_type(
        all_effects([left, right]), Effect[list[int | str], RequestError | KeyError, Left | Right]
    )
    assert_type(
        all_effects({"left": left, "right": right}, mode="result"),
        Effect[dict[str, Result[int | str, RequestError | KeyError]], Never, Left | Right],
    )


def collect(
    items: Iterable[Effect[int | str, RequestError | KeyError, Left | Right]],
    record: Mapping[str, Effect[int | str, RequestError | KeyError, Left | Right]],
    callback: Effect[int, RequestError, Never],
    effect: Effect[int, RequestError, Left],
    runtime: ManagedRuntime[Left, BuildError],
    handles: Iterable[Fiber[int | str, RequestError | KeyError]],
    fiber: Fiber[int, RequestError],
    discard: bool,
) -> None:
    assert_type(all_effects(items), Effect[list[int | str], RequestError | KeyError, Left | Right])
    assert_type(
        all_effects(record), Effect[dict[str, int | str], RequestError | KeyError, Left | Right]
    )
    assert_type(
        all_effects(items, mode="result"),
        Effect[list[Result[int | str, RequestError | KeyError]], Never, Left | Right],
    )
    assert_type(
        all_effects(record, mode="result"),
        Effect[dict[str, Result[int | str, RequestError | KeyError]], Never, Left | Right],
    )
    assert_type(
        all_effects(record, discard=True), Effect[None, RequestError | KeyError, Left | Right]
    )
    assert_type(all_effects(items, mode="result", discard=True), Effect[None, Never, Left | Right])
    assert_type(
        for_each(items, lambda item, _: item, discard=discard),
        Effect[list[int | str] | None, RequestError | KeyError, Left | Right],
    )
    assert_type(
        for_each(items, lambda item, _: item, discard=True),
        Effect[None, RequestError | KeyError, Left | Right],
    )
    assert_type(join_all(handles), Effect[list[int | str], RequestError | KeyError, Never])
    assert_type(interrupt_as(fiber, 123), Effect[None, Never, Never])
    assert_type(interrupt_all_as(handles, 123), Effect[None, Never, Never])

    def on_exit(exit_: Exit[int, RequestError]) -> None:
        pass

    def managed_exit(exit_: Exit[int, RequestError | BuildError]) -> None:
        pass

    cancel = assert_type(run_callback(callback, on_exit=on_exit), CancelRun)
    cancel()
    cancel(73)
    cancel(by=None)
    assert_type(runtime.run_callback(effect, on_exit=managed_exit), CancelRun)
    assert_type(run_sync(callback), int)
    assert_type(run_sync_exit(callback), Exit[int, RequestError])
    assert_type(runtime.run_sync(effect), int)
    assert_type(runtime.run_sync_exit(effect), Exit[int, RequestError | BuildError])


async def owns_boundary(error: AsyncFiberError) -> None:
    assert_type(error.fiber, Fiber[object, object])
    assert_type(await error.await_exit(), Exit[object, object])
    assert_type(await error.interrupt(), None)
