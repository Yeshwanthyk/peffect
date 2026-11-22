"""Services: Tag, Reference, Context, provide. Built on the kernel's update_context.

    class Users(Tag[UserRepo], key="app/Users"): ...  # the key is the identity; R gains Users
    class UsersBinding(TagBinding[UserRepo, Users]): ...
    repo = yield from Users()                          # Effect[UserRepo, Never, Users]
    provide(UsersBinding.context(impl))(program)              # removes Users from program's R

Effect v4: Context.ts (Service, Reference), internal/effect.ts:2379-2397 (provideContext).
"""

from __future__ import annotations

from abc import ABCMeta
from collections.abc import Callable, Generator, Mapping
from types import GenericAlias, MappingProxyType
from typing import (
    Annotated,
    Any,
    ClassVar,
    ForwardRef,
    Generic,
    Literal,
    Never,
    ParamSpec,
    Self,
    TypeAliasType,
    TypeIs,
    TypeVar,
    TypeVarTuple,
    cast,
    final,
    get_args,
    get_origin,
    overload,
)
from weakref import WeakKeyDictionary

from .core import ContextMap, Effect, WithFiber, die, succeed, update_context
from .fiber import Fiber, RootRunner, SchedulerService
from .option import Option, Some

T_contra = TypeVar("T_contra", contravariant=True)
_Service = TypeVar("_Service")
_Identity = TypeVar("_Identity")


class MissingService(Exception):
    """A tag was read with no service provided: a defect, since the types should prevent it."""

    def __init__(self, tag: type[Tag[Any]]) -> None:
        super().__init__("Service not found" + (f": {tag.key}" if tag.key else ""))
        self.tag = tag


_defining_tag_roots = True
_tag_declarations: WeakKeyDictionary[object, tuple[object, str]] = WeakKeyDictionary()


def _unalias(annotation: object) -> object:
    """Unwrap ordinary aliases, leaving recursive and parameterized aliases intact."""
    seen: set[int] = set()
    while isinstance(annotation, TypeAliasType) and not annotation.__type_params__:
        if id(annotation) in seen:
            break
        seen.add(id(annotation))
        annotation = annotation.__value__
    # typing.Generic normalizes a bare None argument, while GenericAlias preserves it.
    return type(None) if annotation is None else annotation


def _is_closed_annotation(
    annotation: object,
    bound: tuple[object, ...] = (),
    active_aliases: frozenset[int] = frozenset(),
) -> bool:
    if isinstance(annotation, (TypeVar, ParamSpec, TypeVarTuple)):
        return annotation in bound
    if isinstance(annotation, (str, ForwardRef)):
        return False
    if isinstance(annotation, (list, tuple)):
        items = cast(list[object] | tuple[object, ...], annotation)
        return all(_is_closed_annotation(item, bound, active_aliases) for item in items)
    origin = get_origin(annotation)
    if origin is Literal:
        return True
    if origin is Annotated:
        return _is_closed_annotation(get_args(annotation)[0], bound, active_aliases)

    args = get_args(annotation)
    if not all(_is_closed_annotation(arg, bound, active_aliases) for arg in args):
        return False
    alias = annotation if isinstance(annotation, TypeAliasType) else origin
    if isinstance(alias, TypeAliasType):
        params = alias.__type_params__
        if len(args) != len(params):
            return False
        if id(alias) not in active_aliases:
            try:
                value = alias.__value__
            except NameError as exc:
                raise TypeError(
                    "resolve service aliases before declaring a tag or binding"
                ) from exc
            return _is_closed_annotation(value, (*bound, *params), active_aliases | {id(alias)})
    return not (isinstance(annotation, type) and getattr(annotation, "__parameters__", ()))


class _TagMeta(ABCMeta):
    def __new__(
        mcls,
        name: str,
        bases: tuple[type[object], ...],
        namespace: dict[str, Any],
        *,
        key: str | None = None,
        **kwargs: Any,
    ) -> _TagMeta:
        if _defining_tag_roots:
            return super().__new__(mcls, name, bases, namespace, **kwargs)
        for base in bases:
            if Tag in base.__mro__ and base not in (Tag, Reference):
                raise TypeError(f"{name}: tag {base.__name__} is concrete; subclass Tag")
        if mcls is not _TagMeta:
            raise TypeError(f"{name}: use the Tag declaration metaclass")
        if not isinstance(key, str):
            raise TypeError(f"{name}: declare its key, class {name}(..., key=...)")
        key = str.__str__(key)
        original = namespace.get("__orig_bases__", ())
        specializations = [base for base in original if get_origin(base) in (Tag, Reference)]
        if len(specializations) != 1:
            raise TypeError(f"{name}: declare one closed Tag or Reference service type")
        (service_type,) = get_args(specializations[0])
        if namespace.get("__type_params__") or not all(
            _is_closed_annotation(base) for base in original
        ):
            raise TypeError(f"{name}: declare one closed Tag or Reference service type")
        namespace["key"] = key
        tag = super().__new__(mcls, name, bases, namespace, key=key, **kwargs)
        _tag_declarations[tag] = (_unalias(service_type), key)
        return tag

    def __setattr__(cls, name: str, value: object) -> None:
        if name == "key":
            raise AttributeError("a tag's declared key is read-only")
        super().__setattr__(name, value)

    def __delattr__(cls, name: str) -> None:
        if name == "key":
            raise AttributeError("a tag's declared key is read-only")
        super().__delattr__(name)


class Tag[S](metaclass=_TagMeta):
    """Subclass once per service: ``class Users(Tag[UserRepo], key="app/Users"): ...``.

    The explicit key is the runtime identity (Context.ts:256-262): two declarations
    with one key read and replace the same service. The class remains the static R.
    Concrete tags cannot be subclassed because a parent context would otherwise
    type-check against a child request under another key.
    """

    __slots__ = ()
    key: ClassVar[str]

    def __init_subclass__(cls, *, key: str | None = None, **kwargs: Any) -> None:
        # Preserve the class keyword's MRO path. The metaclass enforces the declaration.
        super().__init_subclass__(**kwargs)

    def __iter__(self) -> Generator[Effect[S, Never, Self], Any, S]:
        return (yield from self.use())

    def use(self) -> Effect[S, Never, Self]:
        key = type(self)
        return WithFiber(lambda fiber: key._find(fiber.context))

    @classmethod
    def _find(cls, context: ContextMap) -> Effect[S, Never, Never]:
        found = _lookup(cls, context)
        return die(MissingService(cls)) if found is None else succeed(found.value)

    @overload
    @classmethod
    def get(cls, context: Context[Self], /) -> S: ...
    @overload
    @classmethod
    def get(cls, /) -> Callable[[Context[Self]], S]: ...
    @classmethod
    def get(cls, context: Context[Self] | None = None, /) -> S | Callable[[Context[Self]], S]:
        """Read this tag's service, requiring the context to hold it."""

        return cls.get if context is None else get_unsafe(context, cls)

    @classmethod
    def context(cls, service: S) -> Context[Never]:
        """Store a service without claiming membership. Use its binding for typed provisioning."""
        if cls is Tag or cls is Reference:
            raise TypeError(f"subclass {cls.__name__} per service, then call .context on it")
        return Context({cls.key: service}, _TOKEN)

    @overload
    @classmethod
    def add_to[T](cls, context: Context[T], service: S, /) -> Context[T]: ...
    @overload
    @classmethod
    def add_to[T](cls, service: S, /) -> Callable[[Context[T]], Context[T]]: ...
    @classmethod
    def add_to(cls, *args: Any) -> Any:
        """Add the service, preserving the input context's proven membership."""
        if len(args) == 1:
            service = args[0]
            added = cls.context(service)

            def apply[T](source: Context[T], /) -> Context[T]:
                return source | added

            return apply
        source, service = args
        return source | cls.context(service)

    @classmethod
    def capture_context(cls) -> Effect[Context[Never], Never, Self]:
        """Capture the running context, requiring this tag to have a stored entry.

        The snapshot claims no static membership: a generic tag can be a union.
        A Reference's default does not count as a
        stored entry and is never evaluated by capture.
        """

        def read(services: ContextMap) -> Effect[Context[Never], Never, Never]:
            if cls.key not in services:
                return die(MissingService(cls))
            return succeed(Context(dict(services), _TOKEN))

        return WithFiber(lambda fiber: read(fiber.context))


class Reference[S](Tag[S]):
    """A service with a default, so using it never adds to R. Define ``default``.

    The default is built on first unprovided use and cached per declaration: one value for
    every fiber, run and getter, until a provide overrides it (Effect v4 Context.ts:1091-1110).
    A raising default is a defect and is not kept, so the next use calls it again.
    """

    __slots__ = ()
    _default_value: ClassVar[Any]

    @classmethod
    def default(cls) -> S:
        raise NotImplementedError(f"{cls.__name__} must define default()")

    def __iter__(self) -> Generator[Effect[S, Never, Never], Any, S]:
        return (yield from self.use())

    def use(self) -> Effect[S, Never, Never]:
        key = type(self)
        return WithFiber(lambda fiber: key._find(fiber.context))

    @classmethod
    def get_default_value(cls) -> S:
        """Build the declaration's default once; failed construction is retried."""
        if "_default_value" not in cls.__dict__:
            cls._default_value = cls.default()
        return cls._default_value

    @overload
    @classmethod
    def get(cls, context: Context[Any], /) -> S: ...
    @overload
    @classmethod
    def get(cls, /) -> Callable[[Context[Any]], S]: ...
    @classmethod
    def get(cls, context: Context[Any] | None = None, /) -> S | Callable[[Context[Any]], S]:
        """Read the provided service or the declaration's default."""

        return cls.get if context is None else get_unsafe(context, cls)


_defining_tag_roots = False


@final
class _Token:
    __slots__ = ()


_TOKEN = _Token()


def _equal_values(left: Any, right: Any, path: set[tuple[int, int]]) -> bool:
    """Equal.ts:186-238: identity, NaN, and coinductive container comparison.

    Python lists/tuples and dict values recurse; other service objects retain their Python
    equality protocol. Path assumptions are local to this comparison, never cached globally.
    """
    if left is right:
        return True
    if type(left) in (int, float) and type(right) in (int, float):
        # Only exact builtin numbers reach this arm: self-inequality means NaN,
        # without invoking a service object's custom equality/inequality protocol.
        return bool(left == right) or (left != left and right != right)
    if type(left) is not type(right):
        return False
    pair = (id(left), id(right))
    if pair in path:
        return True
    path.add(pair)
    try:
        if isinstance(left, (list, tuple)):
            a, b = cast(list[Any] | tuple[Any, ...], left), cast(list[Any] | tuple[Any, ...], right)
            return len(a) == len(b) and all(
                _equal_values(x, y, path) for x, y in zip(a, b, strict=True)
            )
        if isinstance(left, dict):
            a_map, b_map = cast(dict[Any, Any], left), cast(dict[Any, Any], right)
            return len(a_map) == len(b_map) and all(
                key in b_map and _equal_values(value, b_map[key], path)
                for key, value in a_map.items()
            )
        return bool(left == right)
    finally:
        path.remove(pair)


@final
class Context(Generic[T_contra]):
    """An immutable snapshot of services that is known to hold the tags in T.

    So a ``Context[Users]`` always holds a Users service, which is what lets ``provide`` take
    Users out of R. Contravariant: one holding more tags stands in for one holding fewer.
    """

    __slots__ = ("_services",)

    def __init__(
        self, services: dict[str, Any] | MappingProxyType[str, Any], token: _Token
    ) -> None:
        if token is not _TOKEN:
            raise TypeError("build a Context with Tag.context or TagBinding.context")
        self._services = (
            services if isinstance(services, MappingProxyType) else MappingProxyType(services)
        )

    @property
    def services(self) -> Mapping[str, Any]:
        """Services by key string, in insertion order."""
        return self._services

    @staticmethod
    def empty() -> Context[Never]:
        """The context with no services: one shared, immutable instance (Context.ts:744-745)."""
        return _EMPTY

    def copy[T](self: Context[T], /, *, copy_services: bool = False) -> Context[T]:
        """Return a fresh wrapper, optionally copying the immutable service map.

        Service values and the context's statically known membership stay the same.
        """
        services = dict(self._services) if copy_services else self._services
        return Context(services, _TOKEN)

    def __or__[T, T2](self: Context[T], other: Context[T2]) -> Context[T | T2]:
        # An empty side returns the other itself (Context.ts:1192-1193). An empty
        # context carries no membership, so its T is Never.
        if not self.services:
            return cast(Context[T | T2], other)
        if not other.services:
            return cast(Context[T | T2], self)
        return Context({**self.services, **other.services}, _TOKEN)

    def merge[T, T2](self: Context[T], other: Context[T2], /) -> Context[T | T2]:
        """Merge contexts, with the right side winning on a shared key."""
        return self | other

    def __eq__(self, other: object) -> bool:
        """Same keys, equal values, in any order; only another Context (Context.ts:637-645).
        Values use identity, NaN and recursive container equality, then Python object equality."""
        if not isinstance(other, Context):
            return False
        mine, theirs = self.services, other.services
        return len(mine) == len(theirs) and all(
            k in theirs and _equal_values(v, theirs[k], set()) for k, v in mine.items()
        )

    def __hash__(self) -> int:
        return len(self.services)  # the size, as upstream (Context.ts:646-648)


_EMPTY: Context[Never] = Context({}, _TOKEN)


_binding_keys: WeakKeyDictionary[object, str] = WeakKeyDictionary()


class _TagBindingMeta(type):
    def __new__(
        mcls, name: str, bases: tuple[type[object], ...], namespace: dict[str, Any]
    ) -> _TagBindingMeta:
        if bases == (Generic,):
            return super().__new__(mcls, name, bases, namespace)
        declared = namespace.get("__orig_bases__", ())
        if bases != (TagBinding,) or len(declared) != 1 or namespace.get("__type_params__"):
            raise TypeError("TagBinding requires one direct specialization")
        specialization = declared[0]
        args = get_args(specialization)
        if (
            get_origin(specialization) is not TagBinding
            or len(args) != 2
            or not _is_closed_annotation(specialization)
        ):
            raise TypeError("TagBinding requires closed concrete type arguments")
        service_type, identity = args
        tag = _unalias(identity)
        if not isinstance(tag, type):
            raise TypeError("TagBinding requires one concrete tag class")
        declaration = _tag_declarations.get(tag)
        if declaration is None:
            raise TypeError("TagBinding requires a registered tag declaration")
        declared_service, key = declaration
        if declared_service != _unalias(service_type):
            raise TypeError("TagBinding service type must match the tag declaration")
        binding = super().__new__(mcls, name, bases, namespace)
        _binding_keys[binding] = key
        return binding


class TagBinding(Generic[_Service, _Identity], metaclass=_TagBindingMeta):
    """Bind one resolved service type to one declared tag for typed provisioning.

    Define ``class UsersBinding(TagBinding[UserRepo, Users]): ...`` next to the tag,
    using the same service type. ``UsersBinding.context(repo)`` returns ``Context[Users]``.
    """

    __slots__ = ()

    @classmethod
    def __class_getitem__(cls, arguments: tuple[object, object], /) -> GenericAlias:
        if cls is not TagBinding:
            raise TypeError("a concrete TagBinding cannot be specialized")
        # Generic's cached alias would retain the concrete tag passed as its second argument.
        return GenericAlias(cls, arguments)

    @classmethod
    def context(cls, service: _Service, /) -> Context[_Identity]:
        if type(cls) is not _TagBindingMeta:
            raise TypeError("TagBinding requires its registration metaclass")
        key = _binding_keys.get(cls)
        if key is None:
            raise TypeError("TagBinding has no registered declaration")
        return Context({key: service}, _TOKEN)


def context() -> Effect[Context[Never], Never, Never]:
    """Capture running services without asserting that any particular tag is present."""
    return context_with(succeed)


def context_with[A, E, R](f: Callable[[Context[Never]], Effect[A, E, R]], /) -> Effect[A, E, R]:
    """Run a callback with a snapshot.

    The snapshot claims no static service membership. Use ``get_option`` or
    ``get_unsafe`` for value lookups; ``Tag.capture_context`` additionally checks
    that the selected tag has a stored entry, without strengthening this type.
    """
    return WithFiber(lambda fiber: f(Context(dict(fiber.context), _TOKEN)))


def _is_reference[S](tag: type[Tag[S]]) -> TypeIs[type[Reference[S]]]:
    return Reference in tag.__mro__


# A Reference's default, built on first use: per declaration, not per key (Context.ts:1105-1110).
# Weak keys let a discarded declaration go; a raising default stores nothing.
def _lookup[S](tag: type[Tag[S]], services: Mapping[str, Any]) -> Option[S]:
    """The one lookup behind ``Tag.use`` and the getters: a default is built only when absent."""
    if tag.key in services:
        return Some(services[tag.key])
    if not _is_reference(tag):
        return None
    return Some(tag.get_default_value())


@overload
def merge[T, U](left: Context[T], right: Context[U], /) -> Context[T | U]: ...
@overload
def merge[T, U](right: Context[U], /) -> Callable[[Context[T]], Context[T | U]]: ...
def merge(
    first: Context[Never], right: Context[Never] | None = None, /
) -> Context[Never] | Callable[..., Context[Never]]:
    """Combine two contexts, giving the right side precedence."""
    if right is not None:
        return first.merge(right)

    def apply(left: Context[Never], /) -> Context[Never]:
        return left.merge(first)

    return apply


@overload
def get_option[S](context: Context[Any], tag: type[Tag[S]], /) -> Option[S]: ...
@overload
def get_option[S](tag: type[Tag[S]], /) -> Callable[[Context[Any]], Option[S]]: ...
def get_option[S](
    first: Context[Any] | type[Tag[S]], tag: type[Tag[S]] | None = None, /
) -> Option[S] | Callable[[Context[Any]], Option[S]]:
    """Read a stored service or Reference default, preserving stored None."""
    if isinstance(first, Context):
        assert tag is not None
        return _lookup(tag, first.services)

    def read(source: Context[Any], /) -> Option[S]:
        return _lookup(first, source.services)

    return read


@overload
def get_or_else[S, B](
    context: Context[Any], tag: type[Tag[S]], or_else: Callable[[], B], /
) -> S | B: ...
@overload
def get_or_else[S, B](
    tag: type[Tag[S]], or_else: Callable[[], B], /
) -> Callable[[Context[Any]], S | B]: ...
def get_or_else(first: Any, second: Any, or_else: Any = None, /) -> Any:
    """Read the service, evaluating the fallback only when it's absent."""
    if or_else is not None:
        found = get_option(first, second)
        return or_else() if found is None else found.value

    def read(source: Context[Any], /) -> Any:
        return get_or_else(source, first, second)

    return read


@overload
def get_unsafe[S](context: Context[Any], tag: type[Tag[S]], /) -> S: ...
@overload
def get_unsafe[S](tag: type[Tag[S]], /) -> Callable[[Context[Any]], S]: ...
def get_unsafe[S](
    first: Context[Any] | type[Tag[S]], tag: type[Tag[S]] | None = None, /
) -> S | Callable[[Context[Any]], S]:
    """Read the service, raising MissingService for an absent ordinary tag."""
    if isinstance(first, Context):
        assert tag is not None
        found = _lookup(tag, first.services)
        if found is None:
            raise MissingService(tag)
        return found.value

    def read(source: Context[Any], /) -> S:
        return get_unsafe(source, first)

    return read


@final
class provide[T]:
    """``provide(ctx)(program)``: run program with ctx's services added to the current ones.

    Removes ctx's tags from R. Python has no ``Exclude``, so two overloads cover it: R is
    covered by T (result R is Never), or R is a union that names T's tags (the rest stays).
    Anything else, such as a bare type variable, keeps its requirement.
    """

    __slots__ = ("_ctx",)

    def __init__(self, ctx: Context[T]) -> None:
        self._ctx = ctx

    @property
    def ctx(self) -> Context[T]:
        return self._ctx

    # exact match first: matching `T | R` against plain `T` would leave R unsolved
    @overload
    def __call__[A, E](self, eff: Effect[A, E, T]) -> Effect[A, E, Never]: ...
    @overload
    def __call__[A, E, R](self, eff: Effect[A, E, T | R]) -> Effect[A, E, R]: ...
    def __call__(self, eff: Effect[Any, Any, Any]) -> Effect[Any, Any, Any]:
        services = self.ctx.services
        return update_context(eff, lambda old: {**old, **services})


@final
class run_fork_with[R]:
    """Start roots with requirements supplied by this Context (effect.ts:5773-5777).

    R is fixed by construction, so calling the runner cannot infer away a missing service.
    The raw-map runner stays in the kernel; callers use this typed boundary.
    """

    __slots__ = ("_ctx",)

    def __init__(self, ctx: Context[R]) -> None:
        self._ctx = ctx

    def __call__[A, E](
        self,
        eff: Effect[A, E, R],
        *,
        scheduler: SchedulerService | None = None,
        uninterruptible: bool = False,
        on_fiber_start: Callable[[Fiber[Any, Any]], object] | None = None,
    ) -> Fiber[A, E]:
        return RootRunner(self._ctx.services)(
            eff,
            scheduler=scheduler,
            uninterruptible=uninterruptible,
            on_fiber_start=on_fiber_start,
        )
