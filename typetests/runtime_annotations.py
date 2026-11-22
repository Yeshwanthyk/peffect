"""Channel inference across the Context-first runners and fiber combinators."""

from typing import Never, assert_type

from peffect import Effect, Exit, Tag, TagBinding
from peffect.core import fn
from peffect.fiber import (
    CancelRun,
    Fiber,
    for_each,
    fork,
    fork_daemon,
    interrupt_all_as,
    interrupt_as,
    race,
    race_first,
    run_callback_with,
    run_exit_with,
    run_sync_exit_with,
    run_sync_with,
    run_with,
)


class Count(Tag[int], key="types/RuntimeAnnotations/Count"): ...


class CountBinding(TagBinding[int, Count]): ...


class Label(Tag[str], key="types/RuntimeAnnotations/Label"): ...


async def check_runners(effect: Effect[int, ValueError, Count]) -> None:
    context = CountBinding.context(4)

    def observe(_: Exit[int, ValueError]) -> None:
        pass

    assert_type(run_callback_with(context)(effect, on_exit=observe), CancelRun)
    assert_type(run_callback_with(context)(effect), CancelRun)
    assert_type(await run_exit_with(context)(effect), Exit[int, ValueError])
    assert_type(await run_with(context)(effect), int)
    assert_type(run_sync_exit_with(context)(effect), Exit[int, ValueError])
    assert_type(run_sync_with(context)(effect), int)


def check_fiber_forms(
    effect: Effect[int, ValueError, Count],
    other: Effect[str, KeyError, Label],
    discard: bool,
) -> None:
    def observe(_: Exit[int, ValueError]) -> None:
        pass

    def observe_broad(_: Exit[object, object]) -> None:
        pass

    def observe_broad_value(_: Exit[object, ValueError]) -> None:
        pass

    def observe_broad_error(_: Exit[int, Exception]) -> None:
        pass

    def item(_: int, _index: int) -> Effect[int, ValueError, Count]:
        return effect

    assert_type(fork()(effect), Effect[Fiber[int, ValueError], Never, Count])
    assert_type(fork_daemon()(effect), Effect[Fiber[int, ValueError], Never, Count])
    assert_type(fork_daemon(on_exit=observe)(effect), Effect[Fiber[int, ValueError], Never, Count])
    assert_type(
        fork_daemon(on_exit=observe_broad)(effect), Effect[Fiber[int, ValueError], Never, Count]
    )
    # OPEN typing gap: observer-first binding can widen A/E, but R still comes from the effect.
    assert_type(
        fork_daemon(on_exit=observe_broad_value)(effect),
        Effect[Fiber[object, ValueError], Never, Count],
    )
    assert_type(
        fork_daemon(on_exit=observe_broad_error)(effect),
        Effect[Fiber[int, Exception], Never, Count],
    )
    assert_type(
        effect.pipe(fork_daemon(on_exit=observe_broad_error)),
        Effect[Fiber[int, ValueError], Never, Count],
    )
    assert_type(
        fork_daemon(effect, on_exit=observe_broad_value),
        Effect[Fiber[int, ValueError], Never, Count],
    )
    assert_type(
        fork_daemon(effect, on_exit=observe_broad_error),
        Effect[Fiber[int, ValueError], Never, Count],
    )
    assert_type(for_each(item)([1]), Effect[list[int], ValueError, Count])
    assert_type(for_each(item, discard=True)([1]), Effect[None, ValueError, Count])
    assert_type(for_each(item, discard=discard)([1]), Effect[list[int] | None, ValueError, Count])
    assert_type(race(other)(effect), Effect[int | str, ValueError | KeyError, Count | Label])
    assert_type(race_first(other)(effect), Effect[int | str, ValueError | KeyError, Count | Label])


def check_interrupt_forms(
    target: Fiber[int, ValueError], targets: list[Fiber[int, ValueError]]
) -> None:
    assert_type(interrupt_as(7)(target), Effect[None, Never, Never])
    assert_type(interrupt_as(None)(target), Effect[None, Never, Never])
    assert_type(interrupt_all_as(7)(targets), Effect[None, Never, Never])


def check_traced_functions(effect: Effect[int, ValueError, Count]) -> None:
    @fn
    def direct(_: int, *, label: str):
        return effect.map(lambda value: (value, label))

    @fn("traced generator")
    def generated(value: int):
        base = yield from effect
        return base + value

    assert_type(direct(3, label="request"), Effect[tuple[int, str], ValueError, Count])
    assert_type(generated(7), Effect[int, ValueError, Count])
