"""Context C1 at Effect v4 pin 289a53f7 (PARITY_PLAN P02): getOption, getUnsafe, getOrElse and
get, with Reference defaults (Context.ts:958-1144).

Upstream: src/Context.ts; the scenarios below run against examples/parity/context_reference.ts on
the pinned vendor and compare the rendered result (or thrown message) and the callback calls.
JS `undefined` is Python `None`; a getOption result renders as {"some": ...} / "none".

Python mapping (adaptation-proposed, partial): `getOption`, `getUnsafe` and `getOrElse` are the
module functions `get_option(context, tag)`, `get_unsafe(context, tag)` and
`get_or_else(context, tag, or_else)`. Upstream's typed `Context.get(context, tag)` is the
classmethod `Tag.get(context)`: a module `get` can't make pyright reject `Context.empty()`
(it solves the service as Never), a `Context[Self]` parameter can. `Reference.get` accepts any
context, since a Reference is never missing.

Not ported here: pick, omit, mergeAll, add/addOrOmit, makeUnsafe, getOrUndefined, the guards,
toJSON, `Service#use(f)` and fiberCached/hasSameCache.
"""

import gc
import json
import shutil
import subprocess
import weakref
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from peffect import Context, MissingService, Reference, Tag, TagBinding, provide, run
from peffect.context import get_option, get_or_else, get_unsafe
from peffect.option import Option, Some

ROOT = Path(__file__).resolve().parents[1]
PARITY = ROOT / "examples/parity"

type Calls = list[str]
type Scenario = Callable[[Calls], object]


def show(value: object) -> object:
    return "undefined" if value is None else value


def show_option(found: Option[object]) -> object:
    return "none" if found is None else {"some": show(found.value)}


def counted[B](calls: Calls, label: str, f: Callable[[], B]) -> Callable[[], B]:
    def call() -> B:
        calls.append(label)
        return f()

    return call


class A(Tag[int | None], key="CtxRef/A"): ...


class ABinding(TagBinding[int | None, A]): ...


class A2(Tag[int | None], key="CtxRef/A"): ...  # a second declaration of A's key


class A2Binding(TagBinding[int | None, A2]): ...


class B(Tag[int], key="CtxRef/B"): ...


class BBinding(TagBinding[int, B]): ...


class Blank(Tag[int], key=""): ...


CONTEXTS: dict[str, Callable[[], Context[Any]]] = {
    "empty": Context.empty,
    "a1": lambda: ABinding.context(1),
    "a_undefined": lambda: ABinding.context(None),
    "a1_b2": lambda: ABinding.context(1) | BBinding.context(2),
}
TAGS: dict[str, type[Tag[Any]]] = {"A": A, "B": B}


def grid() -> dict[str, Scenario]:
    out: dict[str, Scenario] = {}
    for cn, ctx in CONTEXTS.items():
        for tn, tag in TAGS.items():
            out[f"get_option_{cn}_{tn}"] = lambda _c, ctx=ctx, tag=tag: show_option(
                get_option(ctx(), tag)
            )
            out[f"get_unsafe_{cn}_{tn}"] = lambda _c, ctx=ctx, tag=tag: show(get_unsafe(ctx(), tag))
            out[f"get_or_else_{cn}_{tn}"] = lambda c, ctx=ctx, tag=tag: show(
                get_or_else(ctx(), tag, counted(c, "orElse", lambda: -1))
            )
    return out


def ref[S](calls: Calls, label: str, f: Callable[[], S]) -> type[Reference[S]]:
    """A fresh Reference declaration keyed "CtxRef/R" whose default is counted."""
    build = counted(calls, label, f)

    class R(Reference[Any], key="CtxRef/R"):
        @classmethod
        def default(cls) -> Any:
            return build()

    return R


def lazy_and_cached(c: Calls) -> object:
    R = ref(c, "default", object)
    empty = Context.empty()
    c.append("start")
    first = R.get(empty)
    option = get_option(empty, R)
    return [get_unsafe(empty, R) is first, option is not None and option.value is first]


def provided_never_builds_default(c: Calls) -> object:
    R = ref(c, "default", lambda: "d")
    ctx = R.context("p")
    return [get_unsafe(ctx, R), show_option(get_option(ctx, R)), R.get(ctx)]


def provided_none_is_some(c: Calls) -> object:
    def default() -> str | None:
        return "d"

    R = ref(c, "default", default)
    return show_option(get_option(R.context(None), R))


def same_key_declarations_cache_apart(c: Calls) -> object:
    R, R2 = ref(c, "default:R", object), ref(c, "default:R2", object)
    empty = Context.empty()
    r, r2 = R.get(empty), R2.get(empty)
    return [r is r2, R.get(empty) is r, R2.get(empty) is r2]


def raising_default_retries(c: Calls) -> object:
    failures = [1]

    def default() -> str:
        if failures[0] > 0:
            failures[0] -= 1
            raise RuntimeError("boom")
        return "ok"

    R = ref(c, "default", default)
    outcomes: list[str] = []
    for _ in range(3):
        try:
            outcomes.append(get_unsafe(Context.empty(), R))
        except RuntimeError as e:
            outcomes.append(f"threw:{e}")
    return outcomes


SCENARIOS: dict[str, Scenario] = {
    **grid(),
    "get_present": lambda _c: B.get(BBinding.context(2)),
    "same_key_reads_other_declaration": lambda _c: show(get_unsafe(ABinding.context(1), A2)),
    "same_key_option_other_declaration": lambda _c: show_option(get_option(A2.context(5), A)),
    "blank_key_missing_message": lambda _c: get_unsafe(Context.empty(), Blank),
    "ref_default_is_lazy_and_cached": lazy_and_cached,
    "ref_or_else_never_called": lambda c: get_or_else(
        Context.empty(), ref(c, "default", lambda: "d"), counted(c, "orElse", lambda: "else")
    ),
    "ref_provided_never_builds_default": provided_never_builds_default,
    "ref_provided_undefined_is_some": provided_none_is_some,
    "ref_default_undefined_is_some": lambda c: show_option(
        get_option(Context.empty(), ref(c, "default", lambda: None))
    ),
    "ref_same_key_declarations_cache_apart": same_key_declarations_cache_apart,
    "ref_same_key_reads_provided": lambda c: ref(c, "default:R2", lambda: "d2").get(
        ref(c, "default:R", lambda: "d").context("p")
    ),
    "ref_raising_default_retries": raising_default_retries,
}


def observe(scenario: Scenario) -> dict[str, object]:
    calls: Calls = []
    try:
        return {"result": scenario(calls), "calls": calls}
    except Exception as e:
        return {"threw": str(e), "calls": calls}


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True)


@pytest.fixture(scope="module")
def vendor() -> dict[str, dict[str, object]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the Context reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "context_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    parsed: dict[str, dict[str, object]] = json.loads(done.stdout)
    return parsed


def test_reference_and_python_cover_the_same_scenarios(vendor: dict[str, dict[str, object]]):
    assert list(vendor) == list(SCENARIOS)


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_context_getters_match_the_pinned_vendor(vendor: dict[str, dict[str, object]], name: str):
    assert canonical(observe(SCENARIOS[name])) == canonical(vendor[name])


# == Python mapping rules ========================================================================


class Users(Tag[str], key="C1/Users"): ...


class UsersBinding(TagBinding[str, Users]): ...


class Log(Tag[str], key="C1/Log"): ...


class LogBinding(TagBinding[str, Log]): ...


def test_tag_get_reads_a_union_context_and_raises_missing_service_when_absent():
    assert Users.get(UsersBinding.context("u") | LogBinding.context("l")) == "u"
    assert Users.get(LogBinding.context("l") | UsersBinding.context("u")) == "u"
    with pytest.raises(MissingService, match=r"^Service not found: C1/Users$") as raised:
        get_unsafe(LogBinding.context("l"), Users)
    assert raised.value.tag is Users


async def test_effect_lookup_and_getters_share_one_lazy_default():
    calls: Calls = []
    R = ref(calls, "default", object)

    assert get_option(R.context(1), R) == Some(1)
    assert await run(provide(R.context(2))(R().use())) == 2
    assert calls == []
    first = await run(R().use())
    assert calls == ["default"]
    assert R.get(Context.empty()) is first
    assert get_unsafe(Context.empty(), R) is first
    assert calls == ["default"]


def test_a_discarded_declaration_releases_its_cached_default():
    calls: Calls = []
    R = ref(calls, "default", object)
    value = R.get(Context.empty())
    gone = weakref.ref(R)
    del R
    gc.collect()
    assert gone() is None
    assert calls == ["default"] and value is not None


@pytest.mark.parametrize("nested", [False, True])
def test_default_back_reference_does_not_retain_declaration(nested: bool):
    class Local(Reference[object], key="test/context/self-default"):
        @classmethod
        def default(cls) -> object:
            return {"owner": cls} if nested else cls

    Local.get(Context.empty())
    gone = weakref.ref(Local)
    del Local
    gc.collect()
    assert gone() is None
