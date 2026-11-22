"""Exact channels for explicit bindings and opaque raw tag contexts."""

from typing import Never, assert_type

from peffect import Context, Effect, Layer, Reference, Tag, TagBinding, provide, provide_layer


class Left(Tag[int], key="types/bindings/left"): ...


class Right(Tag[int], key="types/bindings/right"): ...


class Setting(Reference[int], key="types/bindings/setting"):
    @classmethod
    def default(cls) -> int:
        return 0


class LeftBinding(TagBinding[int, Left]): ...


class RightBinding(TagBinding[int, Right]): ...


class SettingBinding(TagBinding[int, Setting]): ...


def raw[T: Tag[int]](tag: type[T]) -> Context[Never]:
    return tag.context(1)


def generic_context[S, I](binding: type[TagBinding[S, I]], value: S) -> Context[I]:
    return binding.context(value)


def generic_layer[S, I](binding: type[TagBinding[S, I]], value: S) -> Layer[I]:
    return Layer.succeed(binding, value)


def generic_effect[S, I, E, R](
    binding: type[TagBinding[S, I]], effect: Effect[S, E, R]
) -> Layer[I, E, R]:
    return Layer.effect(binding, effect)


def check(
    tag: type[Left] | type[Right], widened: type[Tag[int]], source: Effect[int, ValueError, Right]
) -> None:
    assert_type(raw(tag), Context[Never])
    assert_type(tag.context(1), Context[Never])
    assert_type(widened.context(1), Context[Never])
    assert_type(Left.context(1), Context[Never])
    assert_type(provide(Left.context(1))(Left().use()), Effect[int, Never, Left])
    assert_type(provide(LeftBinding.context(1))(Left().use()), Effect[int, Never, Never])
    assert_type(generic_context(LeftBinding, 1) | RightBinding.context(2), Context[Left | Right])
    assert_type(generic_layer(LeftBinding, 1), Layer[Left])
    assert_type(generic_effect(LeftBinding, source), Layer[Left, ValueError, Right])
    assert_type(
        provide_layer(generic_effect(LeftBinding, source))(Left().use()),
        Effect[int, ValueError, Right],
    )
    assert_type(generic_layer(SettingBinding, 1), Layer[Setting])
    assert_type(Setting().use(), Effect[int, Never, Never])
