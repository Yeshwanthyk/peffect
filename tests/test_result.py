"""Result at Effect v4 pin 289a53f7: the constructors, guards, getters and fromOption (P02 R1).

Upstream: test/Result.test.ts; implementation src/Result.ts and internal/result.ts. The functions
in peffect.result are compared below against examples/parity/result_reference.ts, which runs
the same scenarios on the pinned vendor. `Equal.equals` is `==`; the gaps that leaves are pinned.
"""

import json
import math
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Never, assert_type, cast

import pytest

import peffect
from peffect import Effect, option, result
from peffect.option import Option, Some
from peffect.result import Failure, Result, Success

ROOT = Path(__file__).resolve().parents[1]
PARITY = ROOT / "examples/parity"


# == upstream: Result.test.ts ==================================================================


def test_constructors_guards_and_getters_follow_result_test_ts():
    """Result.test.ts:63, 119-157."""
    assert result.from_option(None, lambda: "none") == result.fail("none")
    assert result.from_option(Some(1), lambda: "none") == result.succeed(1)
    assert result.succeed(1) == result.succeed(1)
    assert result.fail("e") == result.fail("e")
    assert result.succeed(1) != result.fail("e")
    assert result.is_result(result.succeed(1)) and result.is_result(result.fail("e"))
    assert not result.is_result(Some(1))
    assert result.get_success(result.succeed(1)) == Some(1)
    assert result.get_failure(result.fail("e")) == Some("e")


# == the pinned vendor =========================================================================
# Python None carries no layer tag, so `show` takes the number of Option layers the scenario's
# static type names at that position; a depth-0 None renders like JS null.


def show(v: Any, depth: int = 0) -> object:
    if depth > 0:
        return "none" if v is None else {"some": show(v.value, depth - 1)}
    if isinstance(v, Success):
        return {"success": show(cast(Success[object], v).success)}
    if isinstance(v, Failure):
        return {"failure": show(cast(Failure[object], v).failure)}
    if v is None:
        return "null"
    if isinstance(v, float) and math.isnan(v):
        return "NaN"
    return v


def show_result(r: Result[Any, Any], depth: int) -> object:
    """A Result whose payload is an Option `depth` layers deep."""
    if result.is_success(r):
        return {"success": show(r.success, depth)}
    return {"failure": show(r.failure, depth)}


def counted[**P, B](calls: list[str], label: str, f: Callable[P, B]) -> Callable[P, B]:
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> B:
        calls.append(label)
        return f(*args, **kwargs)

    return wrapped


def boom(*_: object) -> Never:
    raise Exception("boom")


def none_text() -> str:
    return "none"


type Scenario = Callable[[list[str]], object]

ONE: Option[int] = Some(1)
ABSENT: Option[int] = None

SCENARIOS: dict[str, Scenario] = {
    "succeed_shapes": lambda c: [
        show(result.succeed(1)),
        show(result.succeed(None)),
        show_result(result.succeed(option.none()), 1),
    ],
    "fail_shapes": lambda c: [
        show(result.fail("e")),
        show(result.fail(None)),
        show(result.fail(result.succeed(1))),
    ],
    "is_result_success": lambda c: result.is_result(result.succeed(1)),
    "is_result_failure": lambda c: result.is_result(result.fail("e")),
    "is_result_some": lambda c: result.is_result(Some(1)),
    "is_result_null": lambda c: result.is_result(None),
    "is_result_look_alike": lambda c: result.is_result(SimpleNamespace(_tag="Success", success=1)),
    "is_success_success": lambda c: result.is_success(result.succeed(1)),
    "is_success_failure": lambda c: result.is_success(result.fail(1)),
    "is_failure_success": lambda c: result.is_failure(result.succeed(1)),
    "is_failure_failure": lambda c: result.is_failure(result.fail(1)),
    "get_success_success": lambda c: show(result.get_success(result.succeed(1)), 1),
    "get_success_null": lambda c: show(result.get_success(result.succeed(None)), 1),
    "get_success_failure": lambda c: show(result.get_success(result.fail("a")), 1),
    "get_failure_failure": lambda c: show(result.get_failure(result.fail("e")), 1),
    "get_failure_null": lambda c: show(result.get_failure(result.fail(None)), 1),
    "get_failure_success": lambda c: show(result.get_failure(result.succeed(1)), 1),
    "from_option_none": lambda c: show(result.from_option(ABSENT, counted(c, "onNone", none_text))),
    "from_option_some": lambda c: show(result.from_option(ONE, counted(c, "onNone", none_text))),
    "from_option_some_null": lambda c: show(
        result.from_option(Some(None), counted(c, "onNone", none_text))
    ),
    "from_option_on_none_throws": lambda c: result.from_option(ABSENT, counted(c, "onNone", boom)),
    "equal_same_success": lambda c: result.succeed(1) == result.succeed(1),
    "equal_same_failure": lambda c: result.fail("e") == result.fail("e"),
    "equal_across_tags": lambda c: result.succeed(1) == result.fail(1),
    "equal_nested": lambda c: result.succeed(result.fail(1)) == result.succeed(result.fail(1)),
    "equal_different_payload": lambda c: result.succeed(1) == result.succeed(2),
    "gap_equal_nan": lambda c: result.succeed(math.nan) == result.succeed(math.nan),
    "gap_equal_bool_number": lambda c: result.succeed(True) == result.succeed(1),
}

# Open equality gaps, pinned as (vendor result, Python result): payload equality is Python's ==.
GAPS: dict[str, tuple[object, object]] = {
    "gap_equal_nan": (True, False),
    "gap_equal_bool_number": (False, True),
}


def observe(scenario: Scenario) -> dict[str, object]:
    calls: list[str] = []
    try:
        return {"result": scenario(calls), "calls": calls}
    except Exception as e:  # the vendor side records any throw the same way
        return {"threw": str(e), "calls": calls}


def canonical(value: object) -> str:
    # json keeps False and 0 apart, which == on dicts would not.
    return json.dumps(value, sort_keys=True)


@pytest.fixture(scope="module")
def vendor() -> dict[str, dict[str, object]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the Result reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "result_reference.ts"],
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


@pytest.mark.parametrize("name", [n for n in SCENARIOS if n not in GAPS])
def test_result_matches_the_pinned_vendor(vendor: dict[str, dict[str, object]], name: str):
    assert canonical(observe(SCENARIOS[name])) == canonical(vendor[name])


@pytest.mark.parametrize("name", list(GAPS))
def test_open_gap_differs_from_the_vendor_as_recorded(
    vendor: dict[str, dict[str, object]], name: str
):
    upstream, python = GAPS[name]
    assert canonical(vendor[name]) == canonical({"result": upstream, "calls": []})
    assert canonical(observe(SCENARIOS[name])) == canonical({"result": python, "calls": []})


# == Python representation =====================================================================


def test_results_are_plain_values_distinct_from_exit():
    """Result.Success is not Exit's Success: neither is the other, and a Result is no Effect."""
    ok, bad = result.succeed(1), result.fail("e")
    assert not isinstance(ok, Effect) and not isinstance(bad, Effect)
    assert ok != peffect.Success(1) and peffect.Success(1) != ok
    assert not result.is_result(peffect.Success(1))
    assert not hasattr(peffect, "Result")
    assert peffect.Success is not result.Success and peffect.Failure is not result.Failure


@pytest.mark.parametrize("value", [result.succeed(1), result.fail("e")])
def test_a_result_is_immutable_and_slotted(value: Result[int, str]):
    name = "success" if isinstance(value, Success) else "failure"
    with pytest.raises(AttributeError, match="immutable"):
        setattr(value, name, 2)
    extra = "extra"
    with pytest.raises(AttributeError, match="immutable"):
        setattr(value, extra, 2)
    with pytest.raises(AttributeError, match="immutable"):
        delattr(value, name)
    assert not hasattr(value, "__dict__")


def test_a_result_is_matchable_by_case_and_hashes_by_tag_and_payload():
    def describe(r: Result[int, str]) -> str:
        match r:
            case Success(n):
                return f"ok {n}"
            case Failure(e):
                return f"bad {e}"

    assert describe(result.succeed(1)) == "ok 1"
    assert describe(result.fail("e")) == "bad e"
    assert hash(result.succeed(1)) == hash(result.succeed(1))
    assert len({result.succeed(1), result.succeed(1), result.fail(1)}) == 2
    assert repr(result.succeed(None)) == "Success(None)"
    with pytest.raises(TypeError):  # Python payload hashing; upstream hashes any value
        hash(result.succeed([1]))


def test_results_widen_covariantly():
    def widen(value: Result[int, str]) -> Result[object, object]:
        return value

    def widen_success(value: Success[bool]) -> Success[int]:
        return value

    ok = result.succeed(True)
    assert widen(ok) is ok
    assert widen_success(Success(True)) == Success(True)


def test_guards_narrow_only_the_wrapper_cases():
    def failed() -> Result[int, str]:
        return result.fail("e")

    r = failed()
    if result.is_success(r):
        assert_type(r, Success[int])
    else:
        assert_type(r, Failure[str])
        assert r.failure == "e"
    look_alike: object = SimpleNamespace(success=1, failure=None)
    assert not result.is_result(look_alike)


def test_inferred_types():
    """Positive inference; the full set lives in typetests/result.py."""
    assert_type(result.succeed(1), Result[int, Never])
    assert_type(result.from_option(ONE, none_text), Result[int, str])
    assert_type(option.get_success(result.succeed("a")), Option[str])


# == import cycle ==============================================================================
# peffect.option and peffect.result import each other. The package __init__ imports option, so
# a normal import always loads option first; the scripts below also load the package without its
# __init__ so result can come first, and check the cross-module functions in each order.
# sys.modules lists a module when it finishes loading, so the one imported first comes last.

CHECK = """
from peffect import option, result
assert result.get_success(result.succeed(1)) == option.Some(1)
assert option.partition_map(option.Some(1), result.fail) == (None, option.Some(1))
assert option.or_else_result(option.Some(1), lambda: None) == option.Some(result.fail(1))
"""

BARE_PACKAGE = """
import sys, types
package = types.ModuleType("peffect")
package.__path__ = [{src!r}]
sys.modules["peffect"] = package
import peffect.{first}
assert list(m for m in sys.modules if m.startswith("peffect.")) == {order!r}, sys.modules
"""


@pytest.mark.parametrize(
    "script",
    [
        "import peffect.result\n" + CHECK,
        "import peffect.option\n" + CHECK,
        BARE_PACKAGE.format(
            src=str(Path(peffect.__file__).parent),
            first="result",
            order=["peffect.option", "peffect.result"],
        )
        + CHECK,
        BARE_PACKAGE.format(
            src=str(Path(peffect.__file__).parent),
            first="option",
            order=["peffect.result", "peffect.option"],
        )
        + CHECK,
    ],
    ids=["product-result-first", "product-option-first", "bare-result-first", "bare-option-first"],
)
def test_either_module_can_be_imported_first_in_a_fresh_process(script: str):
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr
