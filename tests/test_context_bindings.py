"""Declaration-boundary regressions for Context's membership guarantee."""

import gc
from abc import ABC, abstractmethod
from collections.abc import Callable
from types import new_class
from typing import Generic, Protocol, TypeVar
from weakref import ref

import pytest

from peffect import Context, Layer, Reference, Tag, TagBinding, provide, provide_layer, run_sync
from peffect.context import get_option

_T = TypeVar("_T", default=int)


class Left(Tag[int], key="bindings/left"): ...


class Right(Tag[int], key="bindings/right"): ...


class LeftBinding(TagBinding[int, Left]): ...


class Setting(Reference[int], key="bindings/setting"):
    @classmethod
    def default(cls) -> int:
        return 0


type Both = Left | Right
type Identity[T] = Left
type Number = int
type Numbers = list[Number]
type Variadic[*Ts] = tuple[*Ts]
_UnionAlias = TagBinding[int, Both]
_SingleAlias = TagBinding[int, Left]
_ReferenceAlias = TagBinding[int, Setting | Right]


class NoSuper:
    def __init_subclass__(cls, **kwargs: object) -> None:
        pass


def test_binding_uses_the_declared_class_under_a_shadowed_name():
    class Inner:
        class Left(_SingleAlias):
            key = "counterfeit"

    Inner.Left.key = "also counterfeit"
    context = Inner.Left.context(42)
    assert dict(context.services) == {Left.key: 42}
    assert run_sync(provide(context)(Left().use())) == 42


@pytest.mark.parametrize("alias", [_UnionAlias, _ReferenceAlias, TagBinding[int, Left | Right]])
def test_union_identity_is_rejected_at_declaration(alias: object):
    with pytest.raises(TypeError, match="one concrete tag"):
        new_class("Both", (alias,))


def test_union_alias_cannot_supply_both_requirements_to_layer():
    with pytest.raises(TypeError, match="one concrete tag"):

        class BothBinding(_UnionAlias): ...

        layer = Layer.succeed(BothBinding, 1)
        run_sync(provide_layer(layer)(Left().use().flat_map(lambda _: Right().use())))


def test_unspecialized_binding_root_and_noncooperative_mixin_cannot_mint_context():
    with pytest.raises(TypeError, match="no registered declaration"):
        TagBinding[int, Left | Right].context(1)
    with pytest.raises(TypeError, match="one direct specialization"):

        class BothBinding(NoSuper, _UnionAlias): ...

        assert BothBinding.__name__ == "BothBinding"


def test_bypassing_metaclass_cannot_mint_context():
    bypass = type("Bypass", (type(TagBinding),), {"__new__": type.__new__})
    forged = new_class("Forged", (TagBinding,), {"metaclass": bypass})
    context_method = getattr(forged, TagBinding[int, Left].context.__name__)
    with pytest.raises(TypeError, match="requires its registration metaclass"):
        context_method(1)


def test_tag_declaration_and_immutable_key_cannot_be_bypassed_by_a_mixin():
    with pytest.raises(TypeError, match="is concrete"):

        class Child(NoSuper, Left, key="bindings/child"): ...

        assert Child.__name__ == "Child"

    with pytest.raises(TypeError, match="is concrete"):

        class ChildReference(NoSuper, Setting, key="bindings/child-reference"): ...

        assert ChildReference.__name__ == "ChildReference"

    with pytest.raises(TypeError, match="declare its key"):

        class MissingKey(NoSuper, Tag[int]):
            key = "counterfeit"

        assert MissingKey.__name__ == "MissingKey"

    with pytest.raises(AttributeError, match="read-only"):
        Left.key = Right.key
    with pytest.raises(AttributeError, match="read-only"):
        del Left.key
    with pytest.raises(AttributeError, match="read-only"):
        delattr(Left, "key")
    assert run_sync(provide(LeftBinding.context(9))(Left().use())) == 9


def test_binding_rejects_mismatched_service_and_uses_declaration_snapshot(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(Left, "__orig_bases__", (Tag[str],), raising=True)
    with pytest.raises(TypeError, match="service type must match"):

        class WrongBinding(TagBinding[str, Left]): ...

        assert WrongBinding.__name__ == "WrongBinding"

    with pytest.raises(TypeError, match="service type must match"):

        class WrongReferenceBinding(TagBinding[str, Setting]): ...

        assert WrongReferenceBinding.__name__ == "WrongReferenceBinding"

    class CorrectBinding(TagBinding[int, Left]): ...

    assert run_sync(provide(CorrectBinding.context(9))(Left().use())) == 9


def test_generic_tags_references_and_bindings_are_rejected_before_specialization():
    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class GenericTag(Tag[_T], key="bindings/generic"): ...

        assert GenericTag.__name__ == "GenericTag"

    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class Values[T](Reference[list[T]], key="bindings/generic-reference"):
            @classmethod
            def default(cls) -> list[T]:
                return []

        assert Values.__name__ == "Values"

    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class Unused[T](Tag[int], key="bindings/unused"): ...

        assert Unused.__name__ == "Unused"

    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class OpenViaMixin(NoSuper, Tag[int], Generic[_T], key="bindings/open-mixin"): ...

        assert OpenViaMixin.__name__ == "OpenViaMixin"

    with pytest.raises(TypeError, match="closed concrete type arguments"):

        class Binding(TagBinding[_T, Left]): ...

        assert Binding.__name__ == "Binding"

    with pytest.raises(TypeError, match="one direct specialization"):

        class UnusedBinding[T](TagBinding[int, Left]): ...

        assert UnusedBinding.__name__ == "UnusedBinding"


def test_binding_requires_resolved_service_and_concrete_identity():
    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class Forward(Tag["Future"], key="bindings/forward"): ...

        assert Forward.__name__ == "Forward"

    class Future: ...

    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class VariadicTag(Tag[Variadic[str, int]], key="bindings/variadic"): ...

        assert VariadicTag.__name__ == "VariadicTag"

    with pytest.raises(TypeError, match="one concrete tag"):

        class ParameterizedIdentity(TagBinding[int, Identity[str]]): ...

        assert ParameterizedIdentity.__name__ == "ParameterizedIdentity"

    class Lists(Tag[Numbers], key="bindings/lists"): ...

    with pytest.raises(TypeError, match="service type must match"):

        class SpelledDifferently(TagBinding[list[int], Lists]): ...

        assert SpelledDifferently.__name__ == "SpelledDifferently"

    class ListsBinding(TagBinding[Numbers, Lists]): ...

    assert run_sync(provide(ListsBinding.context([1]))(Lists().use())) == [1]


# The aliases stay lazy until used. The test passes an unresolved alias via a local class.
def test_lazy_service_alias_has_a_clear_declaration_error():
    class AliasOwner:
        type Service = Later

    with pytest.raises(TypeError, match="resolve service aliases"):

        class Lazy(Tag[AliasOwner.Service], key="bindings/lazy"): ...

        assert Lazy.__name__ == "Lazy"

    class Later: ...


class Format(Protocol):
    def format(self) -> str: ...


def test_abc_hooks_and_structural_protocols_work_with_bindings():
    seen: list[str] = []

    class Mixin(ABC):
        def __init_subclass__(cls, *, key: str, **kwargs: object) -> None:
            seen.append(key)
            super().__init_subclass__(**dict(kwargs, key=key))

        @abstractmethod
        def format(self) -> str: ...

    class MixTag(Mixin, Tag[int], key="bindings/mixin"):
        def format(self) -> str:
            return self.key

    class MixBinding(TagBinding[int, MixTag]): ...

    formatted: Format = MixTag()
    assert formatted.format() == "bindings/mixin"
    assert seen == ["bindings/mixin"]
    assert run_sync(provide(MixBinding.context(7))(MixTag().use())) == 7


def test_virtual_reference_does_not_supply_a_default():
    class Virtual(Tag[int], key="bindings/virtual"): ...

    Reference.register(Virtual)
    assert issubclass(Virtual, Reference)
    assert get_option(Context.empty(), Virtual) is None


def test_declarations_can_be_collected_and_reference_default_is_cached():
    calls: list[str] = []

    def create():
        class Local(Reference[object], key="bindings/local"):
            @classmethod
            def default(cls) -> object:
                calls.append("default")
                return object()

        class LocalBinding(TagBinding[object, Local]): ...

        assert Local.get(Context.empty()) is Local.get(Context.empty())
        value = object()
        assert Local.get(LocalBinding.context(value)) is value
        return ref(Local), ref(LocalBinding)

    tag, binding = create()
    gc.collect()
    assert calls == ["default"]
    assert tag() is None
    assert binding() is None


class _Handler[**P]:
    def __init__(self, call: Callable[P, int]) -> None:
        self.call = call


def test_paramspec_tuple_cannot_hide_a_free_reference_service_type():
    with pytest.raises(TypeError, match="closed Tag or Reference"):

        class Callback(Reference[_Handler[[_T]]], key="bindings/open-paramspec"):
            @classmethod
            def default(cls) -> _Handler[[_T]]:
                return _Handler(lambda _arg: 0)

        assert Callback.__name__ == "Callback"


def test_concrete_paramspec_service_supports_defaults_bindings_and_layers():
    class Callback(Reference[_Handler[[int]]], key="bindings/closed-paramspec"):
        @classmethod
        def default(cls) -> _Handler[[int]]:
            return _Handler(lambda arg: arg)

    class CallbackBinding(TagBinding[_Handler[[int]], Callback]): ...

    handler = _Handler[[int]](lambda arg: arg + 1)
    assert run_sync(Callback().use()).call(42) == 42
    assert run_sync(provide(CallbackBinding.context(handler))(Callback().use())).call(42) == 43
    layer = Layer.succeed(CallbackBinding, handler)
    assert run_sync(provide_layer(layer)(Callback().use())).call(42) == 43
