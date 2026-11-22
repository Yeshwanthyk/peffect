"""Behavior and import boundaries for Cause and Exit metadata."""

from __future__ import annotations

import json
import pickle
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from peffect import Context, Reference
from peffect import cause as cause_value
from peffect import exit as exit_value
from peffect.cause import Cause, Die, Fail, Interrupt, Reason

ROOT = Path(__file__).resolve().parents[1]


class Request(Reference[str], key="metadata/Request"):
    @classmethod
    def default(cls) -> str:
        return ""


class Attempt(Reference[int], key="metadata/Attempt"):
    @classmethod
    def default(cls) -> int:
        return 0


def test_context_annotation_precedence_and_identity() -> None:
    cause = Cause((Fail("bad"), Interrupt(7)))
    empty = Context.empty()
    assert cause.annotate(empty) is cause
    assert cause_value.reason_annotations(cause.reasons[0]) is not empty
    assert cause_value.reason_annotations(cause.reasons[0]).services is empty.services
    assert cause.reasons[0].annotations is cause.reasons[1].annotations

    request = Request.context("original")
    annotated = cause.annotate(request)
    assert annotated is not cause
    assert annotated.reasons[0].annotations is not annotated.reasons[1].annotations
    assert annotated.reasons[1].annotations is not request.services

    collision = Request.context("new")
    no_op = annotated.annotate(collision)
    assert no_op is not annotated
    assert no_op.reasons[1] is annotated.reasons[1]
    assert no_op.reasons[1].annotate(empty, overwrite=True) is no_op.reasons[1]

    incoming = collision | Attempt.context(2)
    merged = annotated.annotate(incoming)
    assert list(merged.reasons[0].annotations) == [Request.key, Attempt.key]
    assert dict(merged.reasons[0].annotations) == {Request.key: "original", Attempt.key: 2}
    replaced = merged.annotate(incoming, overwrite=True)
    assert dict(replaced.reasons[0].annotations) == {Request.key: "new", Attempt.key: 2}
    assert replaced.reasons[1].annotations is not merged.reasons[1].annotations
    same_value = replaced.annotate(incoming, overwrite=True)
    assert same_value.reasons[1].annotations is not replaced.reasons[1].annotations

    aggregate = Cause((merged.reasons[0], replaced.reasons[1]))
    assert Request.get(cause_value.annotations(aggregate)) == "new"
    assert Request.get(cause_value.reason_annotations(aggregate.reasons[0])) == "original"


@pytest.mark.parametrize(
    ("reason", "payload"), [(Fail("bad"), "bad"), (Die("defect"), "defect"), (Interrupt(7), 7)]
)
def test_unannotated_reason_pickle_compatibility(reason: Reason[object], payload: object) -> None:
    class LegacyState:
        def __reduce__(self) -> tuple[Callable[..., object], tuple[type[object]], list[object]]:
            return object.__new__, (type(reason),), [payload]

    old: object = pickle.loads(pickle.dumps(LegacyState()))
    assert cause_value.is_reason(old)
    assert old == reason
    assert old.annotations is Context.empty().services
    assert pickle.loads(pickle.dumps(reason)) == reason


def test_metadata_preserved_by_cause_and_exit_transforms() -> None:
    meta = Request.context("request")
    typed = Fail("bad").annotate(meta)
    interrupted = Interrupt(7).annotate(meta)
    defect = Die("defect").annotate(meta)
    mixed = Cause((typed, interrupted, typed, defect))
    mapped = mixed.map(str.upper)
    assert mapped.reasons[0].annotations is typed.annotations
    assert mapped.reasons[2].annotations is typed.annotations
    assert mapped.reasons[1] is interrupted
    assert mapped.reasons[3] is defect
    assert mixed.elect_defects().reasons[0].annotations is typed.annotations
    assert mixed.elect_defects().reasons[2].annotations is typed.annotations

    alt_interrupt = interrupted.annotate(meta, overwrite=True)
    assert alt_interrupt.annotations == interrupted.annotations
    assert alt_interrupt != interrupted
    assert Interrupt(7) == Interrupt(7)
    assert typed == Fail("bad").annotate(meta)
    assert defect == Die("defect").annotate(meta)
    assert typed != Fail("bad").annotate(Request.context("other"))
    assert (mixed + Cause((typed, interrupted, alt_interrupt))).reasons == (
        typed,
        interrupted,
        defect,
        alt_interrupt,
    )

    bad = exit_value.fail_cause(mixed)
    for transformed in (
        exit_value.map_error(bad, str.upper),
        exit_value.map_both(bad, on_failure=str.upper, on_success=str),
        exit_value.as_void_all([bad, bad]),
    ):
        assert exit_value.is_failure(transformed)
        assert transformed.cause.reasons[0].annotations is typed.annotations
        assert transformed.cause.reasons[1] is interrupted
    assert exit_value.map(bad, str) is bad
    assert exit_value.as_void(bad) is bad


@pytest.mark.parametrize("bare", [False, True])
@pytest.mark.parametrize("first", ["cause", "core", "fiber", "context", "exit"])
def test_metadata_import_orders(bare: bool, first: str) -> None:
    script = """
import builtins
import importlib
import importlib.abc
import importlib.machinery
import sys
import types

bare, first, source = sys.argv[1:]
if bare == "1":
    package = types.ModuleType("peffect")
    package.__path__ = [source]
    sys.modules["peffect"] = package

original_import = builtins.__import__

def guard_context(name, globals=None, locals=None, fromlist=(), level=0):
    if name in {"context", "peffect.context"} and (
        (globals or {}).get("__name__") == "peffect.cause"
    ):
        ctx = sys.modules.get("peffect.context")
        assert ctx is not None and hasattr(ctx, "Context"), "early Context import"
    return original_import(name, globals, locals, fromlist, level)

class Loader:
    def __init__(self, loader):
        self.loader = loader

    def create_module(self, spec):
        return self.loader.create_module(spec)

    def exec_module(self, module):
        self.loader.exec_module(module)
        if module.__name__ == "peffect.cause":
            before = sys.modules.get("peffect.context")
            module.Cause.fail("import")
            module.Cause.die(RuntimeError("import"))
            module.Cause.interrupt(7)
            assert sys.modules.get("peffect.context") is before
        else:
            from peffect.cause import Cause
            before = sys.modules.get("peffect.context")
            module.Failure(Cause.fail("import"))
            module.Failure(Cause.interrupt(7))
            assert sys.modules.get("peffect.context") is before

class Finder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname in {"peffect.cause", "peffect.core", "peffect.fiber"}:
            spec = importlib.machinery.PathFinder.find_spec(fullname, path)
            spec.loader = Loader(spec.loader)
            return spec
        return None

sys.meta_path.insert(0, Finder())
builtins.__import__ = guard_context
importlib.import_module(f"peffect.{first}")
builtins.__import__ = original_import
from peffect.cause import Cause, reason_annotations
from peffect.context import Context
assert reason_annotations(Cause.interrupt(7).reasons[0]).services is Context.empty().services
"""
    completed = subprocess.run(
        [sys.executable, "-c", script, str(int(bare)), first, str(ROOT / "src" / "peffect")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def vendor_observations() -> dict[str, object]:
    bun = shutil.which("bun")
    assert bun is not None
    completed = subprocess.run(
        [bun, str(ROOT / "examples" / "parity" / "cause_exit_metadata_reference.ts")],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    data: dict[str, object] = json.loads(completed.stdout)
    return data


@pytest.fixture(scope="module")
def vendor() -> dict[str, object]:
    return vendor_observations()


def test_annotation_observations_match_pinned_vendor(vendor: dict[str, object]) -> None:
    original = Cause((Fail("bad"), Interrupt(7)))
    request = Request.context("original")
    collision = Request.context("new")
    incoming = collision | Attempt.context(2)
    annotated = original.annotate(request)
    plain = annotated.annotate(collision)
    merged = annotated.annotate(incoming)
    overwritten = merged.annotate(incoming, overwrite=True)
    typed, interrupted = annotated.reasons
    another = original.annotate(request)
    bad = exit_value.fail_cause(annotated)
    mapped = annotated.map(str.upper)
    mapped_error = exit_value.map_error(bad, str.upper)
    mapped_both = exit_value.map_both(bad, on_failure=str.upper, on_success=str)
    voided = exit_value.as_void_all([bad])
    assert exit_value.is_failure(mapped_error)
    assert exit_value.is_failure(mapped_both)
    assert exit_value.is_failure(voided)
    observed = [
        original.annotate(Context.empty()) is original,
        typed.annotations is not interrupted.annotations,
        typed.annotations is not request.services,
        plain is not annotated,
        plain.reasons[1] is interrupted,
        [list(item) for item in merged.reasons[0].annotations.items()],
        [list(item) for item in overwritten.reasons[0].annotations.items()],
        Request.get(cause_value.annotations(Cause((merged.reasons[0], overwritten.reasons[1])))),
        Request.get(cause_value.reason_annotations(typed)),
        typed == another.reasons[0],
        interrupted == another.reasons[1],
        len((Cause((interrupted,)) + Cause((plain.reasons[1],))).reasons),
        len((Cause((interrupted,)) + Cause((overwritten.reasons[1],))).reasons),
        mapped.reasons[0].annotations is typed.annotations,
        mapped.reasons[1] is interrupted,
        mapped_error.cause.reasons[0].annotations is typed.annotations,
        mapped_both.cause.reasons[1] is interrupted,
        voided.cause.reasons[0] is typed,
    ]
    assert observed == vendor["metadata"]


def test_marker_presence_and_native_guards_match_their_contracts(
    vendor: dict[str, object],
) -> None:
    class Marked:
        pass

    setattr(Marked, cause_value.CAUSE_TYPE_ID, False)
    setattr(Marked, cause_value.REASON_TYPE_ID, 0)
    setattr(Marked, exit_value.EXIT_TYPE_ID, None)

    class Inherited(Marked):
        _tag = "Fail"

    child = Inherited()
    observed = [
        cause_value.has_cause_brand(child),
        cause_value.has_reason_brand(child),
        exit_value.has_exit_brand(child),
        cause_value.has_cause_brand({"reasons": []}),
        cause_value.has_reason_brand({"_tag": "Fail"}),
        exit_value.has_exit_brand({"_tag": "Success"}),
        cause_value.has_cause_brand(Cause.fail("bad")),
        cause_value.has_reason_brand(Fail("bad")),
    ]
    assert isinstance(reference := vendor["markers"], list)
    assert observed == reference[:8]
    assert not cause_value.is_cause(child)
    assert not cause_value.is_reason(child)
    assert not exit_value.is_exit(child)
    assert vendor["upstreamVariantTags"] == [True, True, True, True, True]


@pytest.mark.parametrize(
    ("native", "guard"),
    [
        (Cause, cause_value.is_cause),
        (Fail, cause_value.is_reason),
        (Fail, cause_value.is_fail_reason),
        (Die, cause_value.is_die_reason),
        (Interrupt, cause_value.is_interrupt_reason),
        (exit_value.Success, exit_value.is_exit),
        (exit_value.Success, exit_value.is_success),
        (exit_value.Failure, exit_value.is_failure),
    ],
)
def test_native_guard_rejects_class_spoof(native: type[object], guard: Callable[..., bool]) -> None:
    def spoof_class(_value: object) -> type[object]:
        return native

    Spoof = type("Spoof", (), {"__class__": property(spoof_class)})
    assert isinstance(Spoof(), native)
    assert not guard(Spoof())


def test_dual_forms_match_pinned_vendor(vendor: dict[str, object]) -> None:
    original = Cause((Fail("bad"), Interrupt(7)))
    request = Request.context("original")
    annotated = original.annotate(request)
    bad = exit_value.fail_cause(annotated)
    ok = exit_value.succeed(3)
    calls: list[str] = []

    def uppercase(value: str) -> str:
        calls.append(value)
        return value.upper()

    def double(value: int) -> int:
        return value * 2

    def count_reasons(cause: Cause[str]) -> int:
        return len(cause.reasons)

    map_cause = cause_value.map(uppercase)
    map_error = exit_value.map_error(uppercase)
    map_both = exit_value.map_both(on_failure=uppercase, on_success=double)
    map_exit = exit_value.map(double)
    match_exit = exit_value.match(on_success=int, on_failure=count_reasons)
    before = len(calls)
    mapped = map_cause(annotated)
    mapped_failure = map_error(bad)
    mapped_both = map_both(bad)
    mapped_ok = map_exit(ok)
    matched_ok = match_exit(ok)
    matched_bad = match_exit(bad)
    observed = [
        before,
        list(calls),
        cause_value.map(annotated, uppercase) == mapped,
        exit_value.get_cause(exit_value.map_error(bad, uppercase))
        == exit_value.get_cause(mapped_failure),
        exit_value.get_cause(exit_value.map_both(bad, on_failure=uppercase, on_success=double))
        == exit_value.get_cause(mapped_both),
        exit_value.get_success(exit_value.map(ok, double)) == exit_value.get_success(mapped_ok),
        exit_value.match(ok, on_success=int, on_failure=count_reasons) == matched_ok,
        matched_bad,
        cause_value.combine(Cause())(original) is original,
        cause_value.combine(Cause(), original) is original,
        Request.get(cause_value.annotations(cause_value.annotate(request)(original))),
        map_exit(bad) is bad,
        map_error(ok) is ok,
        exit_value.as_void(bad) is bad,
    ]
    assert observed == vendor["calls"]
    overwrite = cause_value.annotate(Request.context("new"), overwrite=True)
    assert Request.get(cause_value.annotations(overwrite(annotated))) == "new"
    assert cause_value.annotate(annotated, Context.empty()) is annotated


def test_data_last_callbacks_only_run_when_their_case_is_selected() -> None:
    def fail_callback(_value: object) -> str:
        raise RuntimeError("called")

    def fail_match(cause: Cause[str]) -> str:
        return fail_callback(cause)

    bad = exit_value.fail("bad")
    defect = exit_value.die("defect")
    good = exit_value.succeed(3)
    run_map = exit_value.map(fail_callback)
    run_map_error = exit_value.map_error(fail_callback)
    run_map_both = exit_value.map_both(on_failure=fail_callback, on_success=str)
    run_match = exit_value.match(on_failure=fail_match, on_success=str)
    run_cause_map = cause_value.map(fail_callback)
    assert run_map(bad) is bad
    assert run_map_error(good) is good
    mapped_defect = run_map_error(defect)
    assert exit_value.is_failure(mapped_defect)
    assert mapped_defect is not defect
    assert mapped_defect.cause is defect.cause
    mapped_good = run_map_both(good)
    assert exit_value.is_success(mapped_good) and mapped_good.value == "3"
    assert run_match(good) == "3"
    assert run_cause_map(defect.cause) is defect.cause
    for evaluate in (
        lambda: run_map(good),
        lambda: run_map_error(bad),
        lambda: run_map_both(bad),
        lambda: run_match(bad),
        lambda: run_cause_map(bad.cause),
    ):
        with pytest.raises(RuntimeError, match="called"):
            evaluate()


def test_metadata_call_types_reject_wrong_channels_and_marker_narrowing(tmp_path: Path) -> None:
    fixture = tmp_path / "reject_metadata.py"
    fixture.write_text(
        """from peffect import Cause, cause, exit
from peffect.context import Context

def stringify(value: int) -> str:
    return str(value)

def test(value: object) -> None:
    cause.map(stringify)(Cause.fail("bad"))  # reject
    exit.map(stringify)(exit.succeed("bad"))  # reject
    exit.map_error(stringify)(exit.fail("bad"))  # reject
    exit.map_both(on_success=stringify, on_failure=stringify)(exit.fail("bad"))  # reject
    cause.annotate({})(Cause.fail("bad"))  # reject
    cause.annotate(Context.empty())(exit.fail("bad"))  # reject
    if cause.has_cause_brand(value):
        value.reasons  # reject
    if cause.has_reason_brand(value):
        value.annotations  # reject
    if exit.has_exit_brand(value):
        value.value  # reject
"""
    )
    completed = subprocess.run(
        [Path(sys.executable).with_name("pyright"), "--outputjson", fixture],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 1, completed.stderr
    observed = {
        diagnostic["range"]["start"]["line"]
        for diagnostic in json.loads(completed.stdout)["generalDiagnostics"]
        if diagnostic["severity"] == "error"
    }
    expected = {
        index for index, line in enumerate(fixture.read_text().splitlines()) if "# reject" in line
    }
    assert observed == expected, completed.stdout


@pytest.mark.parametrize("pretend", [Cause, exit_value.Success, exit_value.Failure])
def test_data_last_callable_class_spoof(pretend: type[object]) -> None:
    class Callback:
        def __getattribute__(self, name: str) -> object:
            if name == "__class__":
                return pretend
            return object.__getattribute__(self, name)

        def __call__(self, value: int) -> int:
            return value + 1

    callback = Callback()
    assert cause_value.map(callback)(Cause.fail(1)) == Cause.fail(2)
    success = exit_value.map(callback)(exit_value.succeed(1))
    assert exit_value.is_success(success) and success.value == 2
    failure = exit_value.map_error(callback)(exit_value.fail(1))
    assert exit_value.is_failure(failure) and failure.cause == Cause.fail(2)


def test_interrupt_equality_rejects_class_spoof() -> None:
    class Fake:
        def __getattribute__(self, name: str) -> object:
            if name == "__class__":
                return Interrupt
            return object.__getattribute__(self, name)

    fake = Fake()
    assert Interrupt(7) != fake


def test_annotation_reads_have_independent_wrappers() -> None:
    for original in (Cause.fail("e"), Cause.fail("e").annotate(Request.context("r"))):
        reason = original.reasons[0]
        left = cause_value.reason_annotations(reason)
        right = cause_value.reason_annotations(reason)
        assert left is not right
        assert left.services is right.services
        aggregate = cause_value.annotations(original)
        another = cause_value.annotations(original)
        assert aggregate is not another
        assert aggregate.services is not left.services
        assert aggregate.services is not another.services
        assert aggregate.services == left.services


def test_native_exits_expose_the_shared_marker() -> None:
    assert exit_value.has_exit_brand(exit_value.succeed(1))
    assert exit_value.has_exit_brand(exit_value.fail("e"))


def test_annotation_reader_identity_matches_vendor(vendor: dict[str, object]) -> None:
    original = Cause((Fail("bad"), Interrupt(7)))
    annotated = original.annotate(Request.context("original"))
    observations: list[list[bool]] = []
    for cause in (original, annotated):
        reason = cause.reasons[0]
        r1 = cause_value.reason_annotations(reason)
        r2 = cause_value.reason_annotations(reason)
        a1 = cause_value.annotations(cause)
        a2 = cause_value.annotations(cause)
        observations.append(
            [
                r1 is not r2,
                r1.services is reason.annotations,
                a1 is not a2,
                a1.services is not a2.services,
                a1.services is not reason.annotations,
            ]
        )
    assert observations == vendor["readerIdentity"]


def test_explicit_empty_metadata_equals_omitted_metadata(vendor: dict[str, object]) -> None:
    observed: list[bool] = []
    for constructor in (Fail[str], Die):
        plain = constructor("same")
        explicit = constructor("same", annotation_snapshot=Context.empty().copy(copy_services=True))
        observed.append(explicit == plain)
        assert explicit == plain
        assert hash(explicit) == hash(plain)
        assert explicit.annotations is not plain.annotations
    assert observed == vendor["emptyMetadataEquality"]


def test_interrupt_equality_uses_backing_map_identity(vendor: dict[str, object]) -> None:
    snapshot = Request.context("same")
    first = Interrupt(7, annotation_snapshot=snapshot)
    rewrapped = Interrupt(7, annotation_snapshot=snapshot.copy())
    copied = Interrupt(7, annotation_snapshot=snapshot.copy(copy_services=True))
    assert first == rewrapped
    assert len((Cause[str]((first,)) + Cause[str]((rewrapped,))).reasons) == 1
    assert first != copied
    assert len((Cause[str]((first,)) + Cause[str]((copied,))).reasons) == 2
    assert [
        first == rewrapped,
        len((Cause[str]((first,)) + Cause[str]((rewrapped,))).reasons),
        first == copied,
        len((Cause[str]((first,)) + Cause[str]((copied,))).reasons),
    ] == vendor["interruptMapIdentity"]
