"""Duration U1-U7 at Effect v4 pin 289a53f7 (PARITY_PLAN P02): isDuration, isPositive, abs,
negate, micros, days, weeks, the to* conversions, toHrTime, toNanos, fromInput (U1), the
tuple, DurationObject and bigint inputs (U2), divide, divideUnsafe and times (U3), and
matchPair, Order, Equivalence, the four comparisons, min, max, clamp and between (U4).

Upstream: test/Duration.test.ts; implementation src/Duration.ts. The scenarios below run against
examples/parity/duration_reference.ts on the pinned vendor. Numbers compare as IEEE-754 bit
patterns, so a -0 where upstream has +0 (or the reverse) fails. The older suites
(test_duration_upstream.py, test_duration_format_upstream.py, test_clock_duration_upstream.py)
still cover the constructors, parser and format; scenarios here rerun some of them because
peffect.duration now defines its own `abs`.

U2 adds the remaining Input forms: a `(seconds, nanos)` tuple or two-element list, a
DurationObject dict, and `Nanos` for upstream's bigint. Its open adaptations (a bool or string
field, a non-dict mapping, float text in a message) are pinned in GAPS, not claimed as parity.

U4 maps upstream's dual, options-object API to data-first calls with keyword-only callbacks
and bounds (`match_pair(a, b, on_millis=...)`, `clamp(x, minimum=..., maximum=...)`).

U5 adds parts, formatIso and fromIso; `parts` returns a TypedDict where upstream returns a plain
object, and ISO results are Options. `format` now renders through `parts`, as upstream does.

U6 adds toString as `str(d)` and toJSON as the module's `to_json(d)`, a fresh `DurationJson` dict
for `json.dumps(..., allow_nan=False)`; Equal and Hash are `==` and `hash`. JSON compares as decoded
values (Python's float text is not JS's), and only equal values are required to hash alike.

U7 adds the `Unit` alias and vendor differentials for existing functions that had only port
tests: isFinite, isZero, match, sum, subtract and the constructors. `match` is data-first with
keyword-only callbacks; the data-last forms stay open.

Not ported here (open in docs/parity/ledger.toml): inspect, pipe and TypeId, and
ReducerSum/CombinerMax/CombinerMin.
"""

import json
import math
import shutil
import struct
import subprocess
import sys
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, Never, cast, get_args

import pytest

import peffect.duration as D
from peffect import (
    Cache,
    Failure,
    Fiber,
    Success,
    fork,
    gen,
    never,
    provide_layer,
    run,
    scoped,
    sleep,
    sync,
    timeout,
)
from peffect.duration import Duration, Input
from peffect.option import Option, Some
from peffect.retry import repeat
from peffect.schedule import spaced, up_to
from peffect.testing import TestClock

ROOT = Path(__file__).resolve().parents[1]
PARITY = ROOT / "examples/parity"


# == upstream: Duration.test.ts =================================================================


def test_constructors_and_guards_follow_duration_test_ts():
    """Duration.test.ts:640-653, 699-786 (the assertions on U1 functions)."""
    assert D.is_duration(D.millis(100)) and not D.is_duration(100)
    assert D.sum(D.seconds(1), D.zero) == D.seconds(1)
    assert D.equals(D.weeks(1), D.days(7)) and not D.equals(D.weeks(1), D.days(1))
    assert D.is_positive(D.seconds(5)) and D.is_positive(D.infinity)
    assert not D.is_positive(D.zero) and not D.is_positive(D.seconds(-5))
    assert not D.is_positive(D.negative_infinity)
    assert D.abs(D.seconds(-5)) == D.seconds(5) and D.abs(D.zero) == D.zero
    assert D.abs(D.negative_infinity) == D.infinity and D.abs(D.infinity) == D.infinity
    assert D.negate(D.seconds(5)) == D.seconds(-5) and D.negate(D.seconds(-5)) == D.seconds(5)
    assert D.negate(D.zero) == D.zero
    assert D.negate(D.infinity) == D.negative_infinity
    assert D.negate(D.negative_infinity) == D.infinity
    assert D.to_seconds(D.negative_infinity) == -math.inf
    assert D.to_hr_time(D.negative_infinity) == (-math.inf, 0)


def test_conversions_follow_duration_test_ts():
    """Duration.test.ts:654-698, 814-837."""
    assert (D.to_micros(D.millis(1)), D.to_micros(D.nanos(1))) == (1000, 0.001)
    assert (D.to_seconds(D.millis(1)), D.to_seconds(D.nanos(1))) == (0.001, 1e-9)
    assert D.to_nanos(D.nanos(1)) == Some(1) and D.to_nanos(D.millis(1.0005)) == Some(1_000_500)
    assert D.to_nanos(D.infinity) is None and D.to_nanos(D.negative_infinity) is None
    assert D.to_hr_time(D.millis(1)) == (0, 1_000_000)
    assert D.to_hr_time(D.nanos(1_000_000_001)) == (1, 1)
    assert D.to_hr_time(D.millis(1001)) == (1, 1_000_000)
    assert D.to_hr_time(D.infinity) == (math.inf, 0)
    for to, millis_per, nanos_per in [
        (D.to_minutes, 60_000, 60_000_000_000),
        (D.to_hours, 3_600_000, 3_600_000_000_000),
        (D.to_days, 86_400_000, 86_400_000_000_000),
        (D.to_weeks, 604_800_000, 604_800_000_000_000),
    ]:
        assert (to(D.millis(millis_per)), to(D.nanos(nanos_per)), to(D.infinity)) == (
            1,
            1,
            math.inf,
        )
    for to in (D.to_micros, D.to_millis, D.to_seconds):
        assert to(D.infinity) == math.inf


def test_from_input_follows_duration_test_ts():
    """Duration.test.ts:151-191; the bigint and tuple inputs are in the U2 tests below."""
    hundred = D.millis(100)
    assert D.from_input(hundred) == Some(hundred) and D.from_input(100) == Some(hundred)
    assert D.from_input("1 nano") == Some(D.nanos(1))
    assert D.from_input("1 micro") == Some(D.micros(1))
    assert D.from_input("10 micros") == Some(D.micros(10))
    assert D.from_input("1 day") == Some(D.days(1))
    assert D.from_input("10 weeks") == Some(D.weeks(10))
    assert D.from_input("-1.5 seconds") == Some(D.seconds(-1.5))
    assert D.from_input("-Infinity") == Some(D.negative_infinity)
    assert D.from_input("invalid") is None


# == the pinned vendor ==========================================================================


def f64(x: float) -> dict[str, str]:
    return {"f64": struct.pack(">d", x).hex()}


def decimal(n: int) -> str:
    """`str(n)` past Python's 4300-digit int/str limit, without changing the process setting."""
    return f"{Decimal(n):f}"


def show(v: object) -> object:
    """The vendor's rendering. A Python float is a JS number and an int a bigint, so returning the
    wrong one of the two fails the comparison. Option-typed results go through `show_option`."""
    match v:
        case Duration():
            return D.match(
                v,
                on_millis=lambda m: {"millis": f64(m)},
                on_nanos=lambda n: {"nanos": decimal(n)},
                on_infinity=lambda: "Infinity",
                on_negative_infinity=lambda: "-Infinity",
            )
        case bool() | str():
            return v
        case float():
            return f64(v)
        case int():
            return {"bigint": str(v)}
        case tuple():
            return [show(x) for x in cast(tuple[object, ...], v)]
        case _:
            raise AssertionError(f"no rendering for {v!r}")


def show_option(v: Option[object]) -> object:
    return "none" if v is None else {"some": show(v.value)}


def attempt(f: Callable[[], object]) -> object:
    try:
        return f()
    except Exception as e:  # the vendor side records any throw the same way
        return {"threw": str(e)}


def each[A](xs: Iterable[A], f: Callable[[A], object], render: Callable[[Any], object] = show):
    return [attempt(lambda x=x: render(f(x))) for x in xs]


def unchecked(x: object) -> Any:
    """An input outside the declared types, as upstream's `as any`."""
    return x


SAMPLE: list[Duration] = [
    D.millis(1),
    D.millis(-1),
    D.millis(1.5),
    D.millis(-1.5),
    D.zero,
    D.nanos(1),
    D.nanos(-1),
    D.nanos(10**400),
    D.nanos(-(10**400)),
    D.millis(2.0**1023),
    D.millis(-(2.0**1023)),
    D.infinity,
    D.negative_infinity,
    D.millis(-0.0000004),
    D.nanos(-1_500_000_001),
    D.nanos(-1_000_000_000),
    D.millis(1_760_450_000_123),
]
INPUTS: list[Input] = [
    *SAMPLE,
    100,
    -0.5,
    -0.0,
    math.nan,
    math.inf,
    "1 second",
    "-1.5 nanos",
    "1.5 micros",
    "Infinity",
    "-Infinity",
    "9007199254740993.1 nanos",
    "-0.0000004 millis",
]
LOOK_ALIKE = SimpleNamespace(value=SimpleNamespace(_tag="Millis", millis=1))
CONVERSIONS: list[Callable[[Input], object]] = [
    D.to_micros,
    D.to_seconds,
    D.to_minutes,
    D.to_hours,
    D.to_days,
    D.to_weeks,
    D.to_hr_time,
]


# U3 arithmetic: the reference's ARITH and FACTORS. Factors written as Python ints arrive as JS
# numbers, so 2**53 + 1 must act as 2**53 and 10**400 as Infinity.
ARITH: list[Duration] = [
    *SAMPLE,
    D.millis(1e-9),
    D.nanos(3),
    D.nanos(5),
    D.nanos(-5),
    D.nanos(9007199254740993),
    D.nanos(-9007199254740993),
    D.nanos(9007199254740991),
    D.nanos(3002399751580334),
    D.nanos(2**60 + 1),
    D.nanos(5_000_000),
    D.millis(5),
]
FACTORS: list[float] = [
    2, -2, 3, -3, 1, 0.5, -0.5, 1.5, -1.5, 0.1, 1 / 3, 0.0, -0.0, math.nan, math.inf, -math.inf,
    1e-300, 5e-324, 1e300, -1e300, 2**53, 2**53 + 1, 10**400, -(10**400), 0.0000003,
]  # fmt: skip


def grid(f: Callable[[Duration, float], object], render: Callable[[Any], object] = show):
    return [each(FACTORS, lambda x, d=d: f(d, x), render) for d in ARITH]


def arith_identity(d: Duration) -> list[bool]:
    return [
        D.times(d, 1) is d,
        D.divide_unsafe(d, 1) is d,
        D.divide_unsafe(d, math.nan) is D.zero,
        D.times(d, math.nan) is D.zero,
        D.times(d, 2) is D.infinity,
    ]


def from_input_value(d: Duration) -> Duration:
    found = D.from_input(d)
    assert found is not None
    return found.value


# U2 arrays, mirroring ARRAYS in the reference. Python ints stand where JS has number literals;
# 9007199254740993 is a Python int that `_number` must round as the JS literal does.
ARRAYS: list[tuple[object, ...]] = [
    (500, 123456789),
    (-500, 123456789),
    (0, 1.5),
    (0, -1.5),
    (0.0000000005, 0.5),
    (1, 2),
    (True, 1),
    (1, 2, 3),
    (1,),
    (),
    ("1", 2),
    (None, 1),
    (-0.0, -0.0),
    (-0.0, -0.4),
    (math.nan, math.inf),
    (math.inf, math.nan),
    (-math.inf, math.nan),
    (math.inf, -math.inf),
    (-math.inf, math.inf),
    (1e300, 1),
    (1e300, -1e300),
    (-1e300, 1),
    (1.5, 0),
    (2**53, 1),
    (9007199254740993, 0),
    (10_368_000, 123_456_789),
    (-1, 999_999_999.5),
]

# U2 objects, mirroring OBJECTS in the reference; JS undefined and null are both None here.
OBJECTS: list[dict[str, object]] = [
    {},
    {"hours": 2},
    {"weeks": 1},
    {"hours": -1},
    {"seconds": 1, "nanoseconds": 500},
    {"microseconds": 100},
    {"microseconds": -1.5},
    {"nanoseconds": 1.5},
    {"nanoseconds": -1.5},
    {"milliseconds": 0.0000005, "nanoseconds": 0.5},
    {"days": 1, "hours": 2, "minutes": 30, "seconds": 15},
    {"days": 200, "nanoseconds": 1},
    {"days": 200_000_000, "milliseconds": 1, "nanoseconds": 1},
    {"days": 200_000_000, "milliseconds": 1},
    {"seconds": -math.inf, "nanoseconds": 1},
    {"foo": 1},
    {"seconds": math.nan},
    {"seconds": None},
    {"seconds": None},
    {"seconds": math.inf, "milliseconds": -math.inf},
    {"weeks": 1e300, "days": -1e300},
    {"weeks": 1e308, "days": -1e308},
    {"seconds": 1e300, "nanoseconds": 1},
    {"milliseconds": -0.0},
    {"nanoseconds": -0.4},
    {"nanoseconds": -0.0},
    {"seconds": 1.5},
    {"seconds": 0.1, "milliseconds": 0.2},
    {"milliseconds": 0.1, "nanoseconds": 1},
    {"days": 2**53},
    {"seconds": math.inf, "nanoseconds": math.nan},
    {"microseconds": math.inf, "nanoseconds": -math.inf},
    {"seconds": 1, "microseconds": 0},
    {"nanoseconds": math.nan},
    {"microseconds": math.nan, "nanoseconds": 1},
    {"seconds": math.nan, "nanoseconds": 1},
    {"microseconds": None, "nanoseconds": 1},
    {"seconds": 1, "microseconds": math.nan, "nanoseconds": 5},
    {"microseconds": 1, "nanoseconds": math.nan},
    {"seconds": 1e20, "nanoseconds": 1},
    {"weeks": 2**53, "nanoseconds": 1},
    {"seconds": 9007199254740993},
    {
        "weeks": 135.3,
        "days": 551.2,
        "hours": 104.3,
        "minutes": 39.1,
        "seconds": 73.2,
        "milliseconds": 866.2,
    },
    {
        "weeks": 1,
        "days": 1,
        "hours": 1,
        "minutes": 1,
        "seconds": 1,
        "milliseconds": 1,
        "microseconds": 1,
        "nanoseconds": 1,
    },
]


def input_conversions() -> list[object]:
    return [
        show(D.to_millis((1, 500_000_000))),
        show(D.to_millis({"seconds": 1})),
        show(D.to_nanos_unsafe(D.Nanos(5))),
        show(D.to_hr_time({"seconds": 1.5, "nanoseconds": 1})),
        show(D.to_seconds([2, 0])),
        show_option(D.to_nanos({"weeks": 1})),
    ]


# U4: the reference's BOUNDS, ties in both representations. `which` reports the result and
# whether it is each argument object, so a tie shows which object came back.
BOUNDS: list[Duration] = [
    D.millis(1), D.nanos(1_000_000), D.millis(5), D.nanos(5_000_000),
    D.zero, D.nanos(-1), D.infinity, D.negative_infinity,
]  # fmt: skip


def pairs(f: Callable[[Duration, Duration], object], render: Callable[[Any], object] = show):
    return [[attempt(lambda a=a, b=b: render(f(a, b))) for b in ARITH] for a in ARITH]


def bounded(f: Callable[[Duration, Duration, Duration], object]):
    return [
        [[attempt(lambda x=x, lo=lo, hi=hi: f(x, lo, hi)) for hi in BOUNDS] for lo in BOUNDS]
        for x in ARITH
    ]


def js_number(x: int) -> object:
    return f64(float(x))


def which(r: Duration, a: Duration, b: Duration) -> list[object]:
    return [show(r), r is a, r is b]


def match_pair_trace(a: Duration, b: Duration) -> object:
    return show(
        D.match_pair(
            a,
            b,
            on_millis=lambda s, t: ("millis", s, t),
            on_nanos=lambda s, t: ("nanos", s, t),
            on_infinity=lambda s, t: ("infinity", s is a, t is b),
        )
    )


def clamp_trace(x: Duration, lo: Duration, hi: Duration) -> list[object]:
    r = D.clamp(x, minimum=lo, maximum=hi)
    return [show(r), r is x, r is lo, r is hi]


# U5: the reference's ISO durations and ISO_TEXT inputs.
ISO: list[Duration] = [
    *ARITH,
    D.nanos(10**5000),
    D.nanos(-(10**5000)),
    D.nanos((7 * 10**4800 + 12345) * 86_400_000_000_000),
    D.nanos(9007199254740993000000),
    D.weeks(1),
    D.hours(26),
    D.minutes(90),
    D.millis(1500),
    D.millis(86_400_001),
    D.millis(-93_784_500),
    D.millis(-0.0),
    D.minutes(5.325),
    D.minutes(3.11125),
    D.days(400),
    D.millis(0.5),
    D.nanos(123_456_789_012_345_678),
]
ISO_TEXT: list[str] = [
    "PT0S", "P0D", "-PT0S", "+P1D", "-P1D", "P1W2D", "PT1.5H", "PT1H0.5M", "PT1,5S",
    "PT1.123456789S", "-P1DT2H3M4.5S", "P400D", "PT1.5S", "PT0.000000001S", "PT9007199254740.993S",
    "", "P", "PT", "-P", "P1DT", "P1.5D", "P1.5W", "PT1.5H1M", "PT.5S", "PT1.S", "PT1.1234567891S",
    "P1D1W", "PT1S1M", "P-1D", " P1D", "pt1s", "P1Y", "P1M", "P1MT1H", "-P1M",
    "PT01S", "P00D", "PT1H1.5S", "+PT0S", "PT1.5M1S", "PT1.5H1S", "PT1.5M", "PT0.5H0.5M",
    "P1D\n", "PT1S\n", "\nP1D", "P1D\r", "P\n", "PT\n", "P1D ", "P\u0661D", "PT\uff11S",
    "PT1.\u0665S", "PT\u0661H", "PT\u0661M", "P\u0661W", "+-P1D", "--P1D", "P1D1D", "PT1H1H",
    "PT1,S", "PT1.5,5S", "PT1.0000000000S",
    "PT9007199254740.991S", "PT9007199254740.992S", "-PT9007199254740.991S",
    "-PT9007199254740.993S", "PT9007199254740.991001S", "P" + "9" * 400 + "D",
    "P" + "9" * 5000 + "D", "PT" + "1" * 30 + ".000000001S",
]  # fmt: skip


def parts_of(d: Duration) -> tuple[float, ...]:
    p = D.parts(d)
    return (p["days"], p["hours"], p["minutes"], p["seconds"], p["millis"], p["nanos"])


def parts_fresh() -> list[object]:
    a, b = D.parts(D.millis(1)), D.parts(D.millis(1))
    a["millis"] = 7
    return [a is b, f64(D.parts(D.millis(1))["millis"])]


def iso_round_trip(d: Duration) -> object:
    text = D.format_iso(d)
    return "none" if text is None else show_option(D.from_iso(text.value))


# U6: the reference's PROTOCOL, ISO plus whole millis at the JS number-text thresholds.
PROTOCOL: list[Duration] = [
    *ISO,
    *map(D.millis, [
        1e15, 1e16, 2**53, 2**53 + 2, 1e20, 123456789012345680000.0, 999999999999999900000.0,
        1e21, -1e21, 1.5e21, 2.0**70, 1e22, sys.float_info.max, -sys.float_info.max,
    ]),
]  # fmt: skip
JSON_LOOK_ALIKE = {"_id": "Duration", "_tag": "Millis", "millis": 1}
FOREIGN: list[object] = [1, "1 millis", None, LOOK_ALIKE, JSON_LOOK_ALIKE]


def json_shape(j: Mapping[str, object]) -> object:
    """`show` keeps the millis number a float: an int would render as a bigint and fail."""
    return {**j, "millis": show(j["millis"])} if "millis" in j else dict(j)


def json_wire(d: Duration) -> object:
    return json_shape(json.loads(json.dumps(D.to_json(d), allow_nan=False)))


def to_json_fresh() -> list[object]:
    d = D.millis(1)
    a = D.to_json(d)
    assert a["_tag"] == "Millis"
    a["millis"] = 7
    return [a is D.to_json(d), json_shape(D.to_json(d))]


# U7: the reference's UNITS (Duration.Unit in declaration order) and CONSTRUCTED.
UNITS: tuple[D.Unit, ...] = get_args(D.Unit.__value__)
CONSTRUCTED: list[float] = [
    1, 1.5, -0.5, math.nan, -0.0, 1e300, -1e300, 1e-12, 2**53, 2**53 + 1, 10**400
]  # fmt: skip


def match_both(d: Duration) -> tuple[object, object]:
    return (
        D.match(
            d,
            on_millis=lambda m: ("millis", m),
            on_nanos=lambda n: ("nanos", n),
            on_infinity=lambda: "infinity",
        ),
        D.match(
            d,
            on_millis=lambda m: ("millis", m),
            on_nanos=lambda n: ("nanos", n),
            on_infinity=lambda: "infinity",
            on_negative_infinity=lambda: "-infinity",
        ),
    )


def shared_constants(a: Duration, b: Duration) -> tuple[bool, bool, bool, bool]:
    s, t = D.sum(a, b), D.subtract(a, b)
    return (s is D.zero, t is D.zero, s is D.infinity, t is D.negative_infinity)


SCENARIOS: dict[str, Callable[[], object]] = {
    "micros": lambda: each([1, -1, 0, 10**30], D.micros),
    "days": lambda: each(
        [1, 1.5, -0.5, math.nan, -0.0, 1e300, -1e300, 1e-12, 2**53, 2**53 + 1, 10**400], D.days
    ),
    "weeks": lambda: each([1, -2, 1 / 7, 1e300, math.nan, -0.0, -(10**400)], D.weeks),
    "weeks_equal_days": lambda: [
        D.equals(D.weeks(1), D.days(7)),
        D.equals(D.weeks(1), D.days(1)),
    ],
    "old_constructors": lambda: [
        show(d)
        for d in [
            D.nanos(5),
            D.millis(1.5),
            D.millis(-1.5),
            D.seconds(-0.0),
            D.minutes(1e300),
            D.hours(math.nan),
            D.seconds(1.5),
        ]
    ],
    "format": lambda: each(SAMPLE, D.format),
    "is_duration": lambda: [
        D.is_duration(x) for x in [D.millis(1), D.infinity, 100, "1 second", None, LOOK_ALIKE]
    ],
    "is_positive": lambda: each(SAMPLE, D.is_positive),
    "is_negative": lambda: each(SAMPLE, D.is_negative),
    "abs": lambda: each(SAMPLE, D.abs),
    "negate": lambda: each(SAMPLE, D.negate),
    "negate_negate": lambda: each(SAMPLE, lambda d: D.negate(D.negate(d))),
    "abs_identity": lambda: [D.abs(d) is d for d in SAMPLE],
    "negate_identity": lambda: [D.negate(d) is d for d in SAMPLE],
    "to_micros": lambda: each(INPUTS, D.to_micros),
    "to_millis": lambda: each(INPUTS, D.to_millis),
    "to_seconds": lambda: each(INPUTS, D.to_seconds),
    "to_minutes": lambda: each(INPUTS, D.to_minutes),
    "to_hours": lambda: each(INPUTS, D.to_hours),
    "to_days": lambda: each(INPUTS, D.to_days),
    "to_weeks": lambda: each(INPUTS, D.to_weeks),
    "to_hr_time": lambda: each(INPUTS, D.to_hr_time),
    "to_nanos_unsafe": lambda: each(INPUTS, D.to_nanos_unsafe),
    "to_nanos": lambda: each(INPUTS, D.to_nanos, show_option),
    "invalid_input_throws": lambda: [attempt(lambda f=f: show(f("abc"))) for f in CONVERSIONS],
    "to_nanos_invalid": lambda: show_option(D.to_nanos("1 fortnight")),
    "from_input": lambda: each(INPUTS, D.from_input, show_option),
    "from_input_invalid": lambda: [
        show_option(D.from_input(unchecked(x)))
        for x in ["abc", "1 fortnight", "1second", "", True, None]
    ],
    "from_input_identity": lambda: [from_input_value(d) is d for d in SAMPLE],
    "times": lambda: grid(D.times),
    "divide": lambda: grid(D.divide, show_option),
    "divide_unsafe": lambda: grid(D.divide_unsafe),
    "gap_arith_identity": lambda: [arith_identity(d) for d in ARITH],
    "from_input_tuple": lambda: show_option(D.from_input((500, 123456789))),
    "from_input_object": lambda: show_option(D.from_input({"seconds": 1})),
    "from_input_array": lambda: each(ARRAYS, lambda a: D.from_input_unsafe(unchecked(a))),
    "from_input_list": lambda: each(ARRAYS, lambda a: D.from_input_unsafe(unchecked(list(a)))),
    "from_input_duration_object": lambda: each(
        OBJECTS, lambda o: D.from_input_unsafe(unchecked(o))
    ),
    "from_input_bigint": lambda: each(
        [D.Nanos(10), D.Nanos(0), D.Nanos(-0), D.Nanos(-5), D.Nanos(10**400)], D.from_input_unsafe
    ),
    "input_conversions": input_conversions,
    "gap_object_bool_field": lambda: show_option(D.from_input(unchecked({"seconds": True}))),
    "gap_object_string_field": lambda: show_option(D.from_input(unchecked({"seconds": "1"}))),
    "gap_object_non_dict": lambda: show_option(
        D.from_input(unchecked(MappingProxyType({"seconds": 1})))
    ),
    "gap_array_message_float": lambda: attempt(lambda: D.from_input_unsafe(unchecked([1.0, 2, 3]))),
    "match_pair": lambda: pairs(match_pair_trace, lambda r: r),
    "order": lambda: pairs(D.order, js_number),
    "equals_grid": lambda: pairs(D.equals),
    "is_less_than": lambda: pairs(D.is_less_than),
    "is_less_than_or_equal_to": lambda: pairs(D.is_less_than_or_equal_to),
    "is_greater_than": lambda: pairs(D.is_greater_than),
    "is_greater_than_or_equal_to": lambda: pairs(D.is_greater_than_or_equal_to),
    "min": lambda: pairs(lambda a, b: which(D.min(a, b), a, b), lambda r: r),
    "max": lambda: pairs(lambda a, b: which(D.max(a, b), a, b), lambda r: r),
    "clamp": lambda: bounded(clamp_trace),
    "between": lambda: bounded(lambda x, lo, hi: D.between(x, minimum=lo, maximum=hi)),
    "parts": lambda: each(ISO, parts_of),
    "parts_fresh": parts_fresh,
    "format_parts": lambda: each(ISO, D.format),
    "format_iso": lambda: each(ISO, D.format_iso, show_option),
    "from_iso": lambda: each(ISO_TEXT, D.from_iso, show_option),
    "iso_round_trip": lambda: each(ISO, iso_round_trip, lambda r: r),
    "to_string": lambda: each(PROTOCOL, lambda d: [str(d), f"{d}"], lambda r: r),
    "to_json": lambda: each(PROTOCOL, lambda d: json_shape(D.to_json(d)), lambda r: r),
    "json_wire": lambda: each(PROTOCOL, json_wire, lambda r: r),
    "to_json_fresh": to_json_fresh,
    "equal_grid": lambda: [[a == b for b in PROTOCOL] for a in PROTOCOL],
    "equal_foreign": lambda: [[D.millis(1) == x, x == D.millis(1)] for x in FOREIGN],
    "is_finite": lambda: each(ARITH, D.is_finite),
    "is_zero": lambda: each(ARITH, D.is_zero),
    "match": lambda: each(ARITH, match_both),
    "sum": lambda: pairs(D.sum),
    "subtract": lambda: pairs(D.subtract),
    "gap_sum_subtract_identity": lambda: pairs(shared_constants),
    "constructors": lambda: [
        each(CONSTRUCTED, f) for f in (D.millis, D.seconds, D.minutes, D.hours)
    ],
    "nanos": lambda: each([1, -1, 0, -0, 10**400, -(10**400)], D.nanos),
    "unit_strings": lambda: [
        [show_option(D.from_input(f"1 {u}")), show_option(D.from_input(f"-1.5 {u}"))] for u in UNITS
    ],
}

# Open adaptations, pinned as (vendor result, Python result). Upstream coerces a boolean or
# numeric-string field and reads any object's fields; peffect rejects them. A Python float
# renders as "1.0" in an invalid-input message where JS prints "1".
GAPS: dict[str, tuple[object, object]] = {
    "gap_object_bool_field": ({"some": {"millis": f64(1000.0)}}, "none"),
    "gap_object_string_field": ({"some": {"millis": f64(1000.0)}}, "none"),
    "gap_object_non_dict": ({"some": {"millis": f64(0.0)}}, "none"),
    "gap_array_message_float": (
        {"threw": "Invalid Input: 1,2,3"},
        {"threw": "Invalid Input: 1.0,2,3"},
    ),
}


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True)


@pytest.fixture(scope="module")
def vendor() -> dict[str, dict[str, object]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the Duration reference needs bun (examples/parity/README.md, Pinned source)")
    done = subprocess.run(
        [bun, "run", "duration_reference.ts"],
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


@pytest.mark.parametrize("name", [n for n in SCENARIOS if not n.startswith("gap_")])
def test_duration_matches_the_pinned_vendor(vendor: dict[str, dict[str, object]], name: str):
    assert canonical({"result": SCENARIOS[name]()}) == canonical(vendor[name])


def test_every_gap_scenario_is_pinned():
    named = {n for n in SCENARIOS if n.startswith("gap_")}
    assert named == {*GAPS, "gap_arith_identity", "gap_sum_subtract_identity"}


# Where upstream's make builds a fresh zero or infinity, peffect returns its shared constant: the
# whole NaN-factor column (except the infinities, where upstream also returns the constant), times
# and divide_unsafe by 1 of `zero`, and 2**1023 millis doubled to infinity.
SHARED_CONSTANT_CELLS = {(i, 3) for i in range(len(ARITH)) if i not in (11, 12)} | {
    (4, 0),
    (4, 1),
    (9, 4),
}


def test_arith_identity_differs_only_where_peffect_shares_a_constant(
    vendor: dict[str, dict[str, Any]],
):
    upstream: list[list[bool]] = vendor["gap_arith_identity"]["result"]
    python = [arith_identity(d) for d in ARITH]
    differs = {
        (i, j) for i, row in enumerate(python) for j, b in enumerate(row) if b != upstream[i][j]
    }
    assert differs == SHARED_CONSTANT_CELLS
    assert all(python[i][j] for i, j in differs)


def test_sum_subtract_identity_differs_only_on_finite_pairs_where_peffect_shares_a_constant(
    vendor: dict[str, dict[str, Any]],
):
    """Both runtimes return the module constants from the infinity rules. For two finite operands
    upstream's make builds a fresh zero or infinity; peffect returns its shared constant."""
    upstream: list[list[list[object]]] = vendor["gap_sum_subtract_identity"]["result"]
    python = [[list(shared_constants(a, b)) for b in ARITH] for a in ARITH]
    differs = {
        (i, j, k)
        for i, row in enumerate(python)
        for j, cell in enumerate(row)
        for k, b in enumerate(cell)
        if b != upstream[i][j][k]
    }
    assert differs and all(python[i][j][k] for i, j, k in differs)
    assert all(D.is_finite(ARITH[i]) and D.is_finite(ARITH[j]) for i, j, _ in differs)


@pytest.mark.parametrize("name", list(GAPS))
def test_open_gap_differs_from_the_vendor_as_recorded(
    vendor: dict[str, dict[str, object]], name: str
):
    upstream, python = GAPS[name]
    assert canonical(vendor[name]) == canonical({"result": upstream})
    assert canonical({"result": SCENARIOS[name]()}) == canonical({"result": python})


# == Python representation ======================================================================


def is_positive_zero(x: float) -> bool:
    return x == 0 and math.copysign(1.0, x) == 1.0


@pytest.mark.parametrize(
    "input",
    [D.millis(-1), D.nanos(-1), D.millis(-0.0000004), D.nanos(-1_000_000_000), -0.0, "-1 nano"],
)
def test_hr_time_zero_parts_are_positive_zero(input: Input):
    """JS bigints have no -0, so `Number(sign * 0n)` is +0: a zero part of a negative total is
    +0.0, not -0.0, even though -0.0 == 0.0 would hide the difference."""
    parts = D.to_hr_time(input)
    assert any(p == 0 for p in parts)
    assert all(is_positive_zero(p) for p in parts if p == 0)


def test_unit_conversions_of_a_zero_are_positive_zero():
    zeros = [D.zero, D.millis(-0.0000004), -0.0, "-0 millis", "-0.0000004 millis"]
    for to in (D.to_micros, D.to_millis, D.to_seconds, D.to_weeks):
        assert all(is_positive_zero(to(z)) for z in zeros)


def test_hr_time_of_huge_nanos_is_js_number_conversion():
    """Number(bigint): the nearest double, Infinity past the range; never an OverflowError."""
    assert D.to_hr_time(D.nanos(-(10**400) - 7)) == (-math.inf, -7.0)
    assert D.to_hr_time(D.nanos(2**80 * 10**9 + 1)) == (float(2**80), 1.0)


class Interrupt(BaseException):
    pass


def raising(error: BaseException) -> Callable[[object], Never]:
    def raise_(_: object) -> Never:
        raise error

    return raise_


@pytest.mark.parametrize("safe", [D.from_input, D.to_nanos])
def test_safe_functions_absorb_only_exceptions(safe: Callable[[Input], object], monkeypatch: Any):
    """lift_throwable's recorded adaptation: an Exception is absent; a BaseException
    (KeyboardInterrupt, CancelledError, SystemExit) propagates."""
    monkeypatch.setattr(D, "from_input_unsafe", raising(LookupError("x")))
    assert safe(1) is None
    for error in (Interrupt(), KeyboardInterrupt()):
        monkeypatch.setattr(D, "from_input_unsafe", raising(error))
        with pytest.raises(type(error)):
            safe(1)


def rep(d: Duration) -> tuple[str, object]:
    return D.match(
        d,
        on_millis=lambda m: ("Millis", m),
        on_nanos=lambda n: ("Nanos", n),
        on_infinity=lambda: ("Infinity", None),
        on_negative_infinity=lambda: ("NegativeInfinity", None),
    )


def test_module_abs_is_the_duration_function_and_numeric_helpers_are_unaffected():
    """peffect.duration defines `abs`; the numeric helpers call builtins.abs."""
    assert D.abs(D.millis(-2)) == D.millis(2)
    assert rep(D.millis(-1.5)) == ("Nanos", -1_500_000)  # ties away from zero
    assert rep(D.from_input_unsafe("-1.5 nanos")) == ("Nanos", -2)  # divide ties away
    assert D.to_millis(D.nanos(-(10**400))) == -math.inf  # truncating divmod
    # the js integer string: digits below 1e21, exponent form above
    assert D.format(D.millis(90_061_001)) == "1d 1h 1m 1s 1ms"
    assert D.format(D.millis(2.0**1023)) == "1.0403316752675439e+300d 4h 27m 48s 608ms"


def test_guard_narrows_to_duration():
    value: object = D.seconds(1)
    if D.is_duration(value):
        assert D.to_seconds(value) == 1.0
    assert not D.is_duration(LOOK_ALIKE)


# == U3: divide, divide_unsafe, times ===========================================================
# Upstream Duration.test.ts:301-397, then the cases where Python arithmetic differs from JS.

DIVIDE = [  # (self, by, divide, divide_unsafe); None from divide only where the vendor test says
    (D.minutes(1), 2, D.seconds(30), D.seconds(30)),
    (D.seconds(1), 3, D.nanos(333333333), D.nanos(333333333)),
    (D.zero, 2, D.zero, D.zero),
    (D.minutes(1), 0.5, D.minutes(2), D.minutes(2)),
    (D.minutes(1), 1.5, D.seconds(40), D.seconds(40)),
    (D.nanos(2), 2, D.nanos(1), D.nanos(1)),
    (D.nanos(1), 3, D.zero, D.zero),
    (D.nanos(1), 0.5, None, D.zero),
    (D.nanos(1), 1.5, None, D.zero),
    (D.infinity, 2, D.infinity, D.infinity),
    (D.infinity, -2, D.negative_infinity, D.negative_infinity),
    (D.negative_infinity, -2, D.infinity, D.infinity),
    (D.minutes(1), 0, None, D.infinity),
    (D.minutes(1), -0.0, None, D.negative_infinity),
    (D.nanos(1), 0, None, D.infinity),
    (D.nanos(1), -0.0, None, D.negative_infinity),
    (D.nanos(-1), 0, None, D.negative_infinity),
    (D.nanos(-1), -0.0, None, D.infinity),
    (D.zero, 0, None, D.zero),
    (D.zero, -0.0, None, D.zero),
    *[(d, by, None, D.zero) for by in (math.nan, math.inf, -math.inf)
      for d in (D.minutes(1), D.nanos(1), D.infinity)],
]  # fmt: skip


@pytest.mark.parametrize(("d", "by", "safe", "unsafe"), DIVIDE)
def test_divide_follows_duration_test_ts(
    d: Duration, by: float, safe: Duration | None, unsafe: Duration
):
    found = D.divide(d, by)
    assert (found if found is None else found.value) == safe
    assert D.divide_unsafe(d, by) == unsafe


def test_times_follows_duration_test_ts():
    assert D.times(D.seconds(1), 60) == D.minutes(1)
    assert D.times(D.nanos(2), 10) == D.nanos(20)
    assert D.times(D.nanos(3), 1.5) == D.nanos(5)
    assert D.times(D.nanos(5_000_000), 0.0000003) == D.times(D.millis(5), 0.0000003)
    assert D.times(D.nanos(3), -0.5) == D.nanos(-2)
    assert D.times(D.nanos(9007199254740993), 0.5) == D.nanos(4503599627370497)
    assert D.times(D.nanos(9007199254740991), 1.5) == D.nanos(13510798882111487)
    assert D.times(D.nanos(3002399751580334), 1.5) == D.nanos(4503599627370501)
    assert D.times(D.nanos(10**400), 0.5) == D.nanos(10**400 // 2)
    assert D.times(D.nanos(1), math.inf) == D.infinity
    assert D.times(D.nanos(1), math.nan) == D.zero
    assert D.times(D.infinity, 60) == D.infinity


def test_safe_divide_agrees_with_unsafe_wherever_it_is_defined():
    for d in ARITH:
        for by in FACTORS:
            found, unsafe = D.divide(d, by), D.divide_unsafe(d, by)
            if found is None:
                assert unsafe in (D.zero, D.infinity, D.negative_infinity), (d, by)
            else:
                assert show(found.value) == show(unsafe), (d, by)


def test_bigint_quotients_truncate_toward_zero_not_floor():
    # Python // floors: -7 // 2 == -4 and 7 // -2 == -4; a JS bigint quotient is -3 in both.
    assert D.divide_unsafe(D.nanos(-7), 2) == D.nanos(-3)
    assert D.divide_unsafe(D.nanos(7), -2) == D.nanos(-3)
    assert D.divide_unsafe(D.nanos(-7), -2) == D.nanos(3)
    huge = -(10**400) - 1
    assert D.divide_unsafe(D.nanos(huge), 3) == D.nanos(-((10**400 + 1) // 3))


def test_fractional_ties_round_away_from_zero_not_to_even():
    # Python round() gives the even neighbour; upstream rounds every tie away from zero.
    assert D.times(D.nanos(5), 0.5) == D.nanos(3)
    assert D.times(D.nanos(-5), 0.5) == D.nanos(-3)
    odd = 2**60 + 1  # past MAX_SAFE_INTEGER: the exact as_integer_ratio path
    assert D.times(D.nanos(odd), 0.5) == D.nanos(2**59 + 1)
    assert D.times(D.nanos(-odd), 0.5) == D.nanos(-(2**59 + 1))
    assert D.times(D.nanos(odd), -0.5) == D.nanos(-(2**59 + 1))


def test_integral_factors_keep_bigint_payloads_exact():
    n = 10**400 + 1
    assert D.to_nanos_unsafe(D.times(D.nanos(n), 3)) == 3 * n
    assert D.to_nanos_unsafe(D.times(D.nanos(n), -1.0)) == -n
    assert D.times(D.nanos(n), -0.0) is D.zero


def test_python_int_factors_are_js_numbers():
    # 2**53 + 1 rounds to 2**53 as Number(bigint) does; past the double range it is +-Infinity.
    assert D.times(D.nanos(3), 2**53 + 1) == D.nanos(3 * 2**53)
    assert D.times(D.millis(1), 10**400) == D.infinity
    assert D.times(D.nanos(1), -(10**400)) == D.negative_infinity
    assert D.divide(D.nanos(10**30), 10**400) is None
    assert D.divide_unsafe(D.nanos(10**30), 2**53 + 1) == D.nanos(10**30 // 2**53)


def test_zero_times_infinity_and_nanos_zero_divide_are_zero():
    for d, factor in [(D.zero, math.inf), (D.infinity, 0), (D.negative_infinity, -0.0)]:
        assert D.times(d, factor) is D.zero
    assert D.divide_unsafe(D.millis(1e-9), 0) is D.zero  # Nanos(0) from fractional millis
    assert D.divide_unsafe(D.nanos(10**400), -0.0) == D.negative_infinity


# == U2: tuple, list, DurationObject and Nanos inputs ============================================


def test_from_input_unsafe_follows_duration_test_ts():
    """Duration.test.ts:20, 58-108, 134-148; the bigint input is `Nanos`, a tuple is the pair."""
    unsafe = D.from_input_unsafe
    assert unsafe(D.Nanos(10)) == D.nanos(10)
    assert unsafe((500, 123456789)) == D.nanos(500123456789)
    assert unsafe((-500, 123456789)) == D.nanos(-500000000000 + 123456789)
    assert unsafe((0, 1.5)) == D.nanos(2) and unsafe((0, -1.5)) == D.nanos(-2)
    assert unsafe((0.0000000005, 0.5)) == D.nanos(1)
    assert unsafe((math.inf, 0)) == D.infinity and unsafe((0, math.inf)) == D.infinity
    assert unsafe((-math.inf, 0)) == D.negative_infinity
    assert unsafe((0, -math.inf)) == D.negative_infinity
    assert unsafe((math.nan, 0)) == D.zero and unsafe((0, math.nan)) == D.zero
    assert unsafe({}) == D.zero
    assert unsafe({"hours": 2}) == D.hours(2) and unsafe({"weeks": 1}) == D.weeks(1)
    assert unsafe({"days": 3}) == D.days(3) and unsafe({"minutes": 45}) == D.minutes(45)
    assert unsafe({"seconds": 30}) == D.seconds(30)
    assert unsafe({"milliseconds": 500}) == D.millis(500)
    assert unsafe({"hours": 1, "minutes": 30}) == D.sum(D.hours(1), D.minutes(30))
    assert unsafe({"hours": -1}) == D.hours(-1)
    assert unsafe({"seconds": 1, "nanoseconds": 500}) == D.nanos(1_000_000_500)
    assert unsafe({"microseconds": 100}) == D.micros(100)
    assert unsafe({"microseconds": -1.5}) == D.nanos(-1500)
    assert unsafe({"nanoseconds": 1.5}) == D.nanos(2)
    assert unsafe({"nanoseconds": -1.5}) == D.nanos(-2)
    assert unsafe({"milliseconds": 0.0000005, "nanoseconds": 0.5}) == D.nanos(1)
    assert unsafe({"days": 1, "hours": 2, "minutes": 30, "seconds": 15}) == D.sum(
        D.sum(D.days(1), D.hours(2)), D.sum(D.minutes(30), D.seconds(15))
    )
    assert unsafe((10_368_000, 123_456_789)) == D.nanos(10_368_000_123_456_789)
    assert unsafe({"days": 200, "nanoseconds": 1}) == D.nanos(17_280_000_000_000_001)
    big: D.DurationObject = {"days": 200_000_000, "milliseconds": 1, "nanoseconds": 1}
    assert unsafe(big) == D.nanos(17_280_000_000_000_001_000_001)
    assert unsafe({"days": 200_000_000, "milliseconds": 1}) == D.nanos(
        17_280_000_000_000_001_000_000
    )
    assert unsafe((1e300, 1)) == D.infinity
    assert unsafe({"seconds": -math.inf, "nanoseconds": 1}) == D.negative_infinity
    assert D.from_input(D.Nanos(10)) == Some(D.nanos(10))  # Duration.test.ts:157


def test_a_list_pair_decodes_like_the_tuple_and_other_lengths_are_rejected_at_runtime():
    # list[float] can't carry its length in the type, so the decoder checks it.
    assert D.from_input_unsafe([500, 123456789]) == D.from_input_unsafe((500, 123456789))
    for bad in [[], [1], [1, 2, 3], (1, 2, 3)]:
        with pytest.raises(ValueError, match="Invalid Input"):
            D.from_input_unsafe(unchecked(bad))
        assert D.from_input(unchecked(bad)) is None


def test_python_values_upstream_has_no_form_for_are_invalid():
    # A Nanos carrier holds a non-bool int; a field holds None or a non-bool number.
    for bad in [D.Nanos(unchecked(1.5)), D.Nanos(unchecked(True)), D.Nanos(unchecked("1"))]:
        assert D.from_input(bad) is None
    for obj in [{"seconds": True}, {"nanoseconds": "1"}, {"days": [1]}]:
        with pytest.raises(ValueError, match=r"^Invalid Input: \[object Object\]$"):
            D.from_input_unsafe(unchecked(obj))
    assert D.from_input(unchecked(MappingProxyType[str, int]({}))) is None
    assert D.from_input_unsafe(unchecked({"secs": 1})) is D.zero  # unknown keys are ignored


def test_missing_and_none_fields_are_unset_but_a_nan_micro_field_poisons_the_total():
    # Truthiness skips None, 0 and NaN alike in the millis sum; `??` keeps NaN in the nanos total.
    assert D.from_input_unsafe({"seconds": math.nan, "nanoseconds": 1}) == D.nanos(1)
    assert D.from_input_unsafe({"microseconds": None, "nanoseconds": 1}) == D.nanos(1)
    assert D.from_input_unsafe({"microseconds": math.nan, "nanoseconds": 1}) is D.zero


def test_python_ints_past_the_double_range_are_js_infinities():
    # A Python int is a JS number here, so one too large for a double is +-Infinity.
    assert D.from_input_unsafe((10**400, 0)) == D.infinity
    assert D.from_input_unsafe([0, -(10**400)]) == D.negative_infinity
    assert D.from_input_unsafe({"seconds": -(10**400)}) == D.negative_infinity


# == U2: product callers decode the new forms ===================================================


async def test_sleep_and_test_clock_adjust_take_every_new_input_form():
    @gen
    def body():
        fibers: list[Fiber[None, Never]] = []
        inputs: list[Input] = [(1, 0), [1, 0], {"seconds": 1}, D.Nanos(1_000_000_000)]
        for d in inputs:
            fibers.append((yield from fork(sleep(d))))
        yield from TestClock.adjust((0, 999_999_999))
        early = [f.exit for f in fibers]
        yield from TestClock.adjust(D.Nanos(1))
        return early, [f.exit for f in fibers]

    early, late = await run(provide_layer(TestClock.layer())(scoped(body())))
    assert early == [None] * 4
    assert all(isinstance(ex, Success) for ex in late)


async def test_timeout_decodes_a_duration_object():
    @gen
    def body():
        fiber = yield from fork(timeout(never, {"seconds": 2}))
        yield from TestClock.adjust([1, 999_999_999])
        early = fiber.exit
        yield from TestClock.adjust({"nanoseconds": 1})
        return early, fiber.exit

    early, late = await run(provide_layer(TestClock.layer())(scoped(body())))
    assert early is None
    assert isinstance(late, Failure) and "Operation timed out after '2s'" in repr(late.cause)


async def test_schedule_spaced_and_up_to_decode_pairs_and_objects():
    runs: list[int] = []

    @gen
    def body():
        schedule = up_to(spaced((1, 0)), duration={"seconds": 2, "milliseconds": 500})
        fiber = yield from fork(repeat(sync(lambda: runs.append(len(runs))), schedule))
        yield from TestClock.adjust({"seconds": 1})
        after_one = len(runs)
        yield from TestClock.adjust([5, 0])
        return after_one, fiber.exit

    after_one, ex = await run(provide_layer(TestClock.layer())(scoped(body())))
    assert after_one == 2
    assert runs == [0, 1, 2, 3] and isinstance(ex, Success)


async def test_cache_time_to_live_decodes_a_nanos_carrier():
    calls: list[str] = []

    @gen
    def body():
        cache = yield from Cache[str, int].make(
            lookup=lambda key: sync(lambda: calls.append(key) or len(calls)),
            capacity=10,
            time_to_live=D.Nanos(1_000_000_000),
        )
        first = yield from cache.get("k")
        yield from TestClock.adjust((0, 999_999_999))
        cached = yield from cache.get("k")
        yield from TestClock.adjust((0, 1))
        return first, cached, (yield from cache.get("k"))

    assert await run(provide_layer(TestClock.layer())(scoped(body()))) == (1, 1, 2)


# == U4: match_pair, order, equals, comparisons, min, max, clamp, between ======================
# Upstream Duration.test.ts:193-300 and 440-495 (Order is ported in test_duration_upstream.py),
# then the tie, laziness and callback cases the grid cannot show.


def test_equivalence_follows_duration_test_ts():
    assert D.equals(D.millis(1), D.millis(1))
    assert D.equals(D.millis(1), D.nanos(1_000_000))
    assert not D.equals(D.millis(1), D.millis(2))
    assert D.equals(D.nanos(1), D.nanos(1))
    assert D.equals(D.nanos(1_000_000), D.millis(1))
    assert not D.equals(D.nanos(1), D.nanos(2))
    assert D.equals(D.infinity, D.infinity)
    assert not D.equals(D.infinity, D.millis(1))
    assert not D.equals(D.infinity, D.nanos(1))
    assert not D.equals(D.millis(1), D.infinity)
    assert not D.equals(D.nanos(1), D.infinity)
    assert D.equals(D.hours(1), D.minutes(60))


def test_min_max_clamp_between_follow_duration_test_ts():
    assert D.max(D.millis(1), D.millis(2)) == D.millis(2)
    assert D.max(D.minutes(1), D.millis(2)) == D.minutes(1)
    assert D.min(D.millis(1), D.millis(2)) == D.millis(1)
    assert D.min(D.minutes(1), D.millis(2)) == D.millis(2)
    assert D.clamp(D.millis(1), minimum=D.millis(2), maximum=D.millis(3)) == D.millis(2)
    assert D.clamp(D.minutes(1.5), minimum=D.minutes(1), maximum=D.minutes(2)) == D.minutes(1.5)
    assert D.between(D.hours(1), minimum=D.minutes(59), maximum=D.minutes(61))
    assert D.between(D.minutes(1), minimum=D.seconds(59), maximum=D.seconds(61))


def test_comparisons_follow_duration_test_ts():
    s, n = D.seconds, D.nanos
    assert D.is_greater_than(s(30), s(20)) and not D.is_greater_than(s(30), s(30))
    assert not D.is_greater_than(s(30), s(60))
    assert D.is_greater_than(n(30), n(20)) and not D.is_greater_than(n(30), n(30))
    assert not D.is_greater_than(n(30), n(60))
    assert D.is_greater_than(D.millis(1), n(1))
    assert D.is_greater_than(D.infinity, s(20))
    assert not D.is_greater_than(s(-math.inf), D.infinity)
    assert not D.is_greater_than(n(1), D.infinity)
    assert D.is_greater_than_or_equal_to(s(30), s(20)) and D.is_greater_than_or_equal_to(
        s(30), s(30)
    )
    assert not D.is_greater_than_or_equal_to(s(30), s(60))
    assert D.is_greater_than_or_equal_to(n(30), n(20)) and D.is_greater_than_or_equal_to(
        n(30), n(30)
    )
    assert not D.is_greater_than_or_equal_to(n(30), n(60))
    assert D.is_less_than(s(20), s(30)) and not D.is_less_than(s(30), s(30))
    assert not D.is_less_than(s(60), s(30))
    assert D.is_less_than(n(20), n(30)) and not D.is_less_than(n(30), n(30))
    assert not D.is_less_than(n(60), n(30))
    assert D.is_less_than(n(1), D.millis(1))
    assert D.is_less_than_or_equal_to(s(20), s(30)) and D.is_less_than_or_equal_to(s(30), s(30))
    assert not D.is_less_than_or_equal_to(s(60), s(30))
    assert D.is_less_than_or_equal_to(n(20), n(30)) and D.is_less_than_or_equal_to(n(30), n(30))
    assert not D.is_less_than_or_equal_to(n(60), n(30))


def test_a_tie_returns_the_first_object_in_its_own_representation():
    ms, ns = D.millis(1), D.nanos(1_000_000)
    assert D.min(ms, ns) is ms and D.min(ns, ms) is ns
    assert D.max(ms, ns) is ms and D.max(ns, ms) is ns
    assert isinstance(D.min(ns, ms).value, D.Nanos)


def test_clamp_ties_return_the_bound_and_inverted_bounds_return_maximum():
    x, lo, hi = D.millis(1), D.nanos(1_000_000), D.millis(5)
    assert D.clamp(x, minimum=lo, maximum=hi) is lo  # tie with minimum: max(minimum, self)
    assert D.clamp(D.millis(5), minimum=x, maximum=D.nanos(5_000_000)).value == D.Nanos(5_000_000)
    inverted = {"minimum": D.millis(5), "maximum": D.millis(1)}
    for value in (D.zero, D.millis(3), D.seconds(1), D.infinity, D.negative_infinity):
        assert D.clamp(value, **inverted) is inverted["maximum"]
        assert not D.between(value, **inverted)
    assert D.between(lo, minimum=x, maximum=x)  # inclusive across representations


def test_match_pair_runs_exactly_one_callback_with_the_argument_objects():
    calls: list[str] = []

    def record[T](name: str, out: T) -> Callable[[object, object], T]:
        return lambda s, t: calls.append(name) or out

    a, b = D.millis(1), D.infinity
    seen: list[tuple[Duration, Duration]] = []
    result = D.match_pair(
        a,
        b,
        on_millis=record("millis", 1),
        on_nanos=record("nanos", 2),
        on_infinity=lambda s, t: seen.append((s, t)) or "inf",
    )
    assert result == "inf" and calls == [] and seen[0][0] is a and seen[0][1] is b
    assert D.match_pair(
        D.millis(2),
        D.nanos(3),
        on_millis=record("millis", 1),
        on_nanos=lambda s, t: (s, t),
        on_infinity=record("inf", 3),
    ) == (2_000_000, 3)
    assert D.match_pair(
        D.nanos(3),
        D.millis(2),
        on_millis=record("millis", 1),
        on_nanos=lambda s, t: (s, t),
        on_infinity=record("inf", 3),
    ) == (3, 2_000_000)
    assert calls == []


def test_a_raising_callback_propagates_unchanged():
    boom = ValueError("boom")

    def fail(_s: object, _t: object) -> Never:
        raise boom

    cases = [(D.millis(1), D.millis(2)), (D.nanos(1), D.millis(2)), (D.zero, D.infinity)]
    for a, b in cases:
        with pytest.raises(ValueError) as info:
            D.match_pair(a, b, on_millis=fail, on_nanos=fail, on_infinity=fail)
        assert info.value is boom


def test_ordering_takes_durations_only():
    with pytest.raises(AttributeError):
        D.order(unchecked(1), D.millis(1))
    with pytest.raises(AttributeError):
        D.min(D.millis(1), unchecked("1 second"))


# == U5: parts, formatIso, fromIso ==============================================================


def test_format_iso_follows_duration_test_ts():
    """Duration.test.ts:497-523."""
    cases = [
        (D.zero, "PT0S"),
        (D.millis(-0.0), "PT0S"),
        (D.weeks(1), "P7D"),
        (D.hours(26), "P1DT2H"),
        (D.minutes(90), "PT1H30M"),
        (D.millis(1500), "PT1.5S"),
        (D.millis(86_400_001), "P1DT0.001S"),
        (D.nanos(1), "PT0.000000001S"),
        (D.millis(-93_784_500), "-P1DT2H3M4.5S"),
    ]
    for d, text in cases:
        assert D.format_iso(d) == Some(text)
    assert D.format_iso(D.infinity) is None and D.format_iso(D.negative_infinity) is None


def test_from_iso_follows_duration_test_ts():
    """Duration.test.ts:525-585: equal values, then the exact representation upstream asserts."""
    valid = {
        "PT0S": D.zero, "P0D": D.zero, "-PT0S": D.zero, "+P1D": D.days(1), "-P1D": D.days(-1),
        "P1W2D": D.days(9), "PT1.5H": D.minutes(90), "PT1H0.5M": D.seconds(3630),
        "PT1,5S": D.millis(1500), "PT1.123456789S": D.nanos(1_123_456_789),
        "-P1DT2H3M4.5S": D.millis(-93_784_500), "P400D": D.days(400),
    }  # fmt: skip
    for text, d in valid.items():
        parsed = D.from_iso(text)
        assert parsed is not None and D.equals(parsed.value, d), text
    invalid = [
        "", "P", "PT", "-P", "P1DT", "P1.5D", "P1.5W", "PT1.5H1M", "PT.5S", "PT1.S",
        "PT1.1234567891S", "P1D1W", "PT1S1M", "P-1D", " P1D", "pt1s", "P1Y", "P1M", "P1MT1H",
        "-P1M",
    ]  # fmt: skip
    assert [D.from_iso(text) for text in invalid] == [None] * len(invalid)
    assert D.from_iso("PT1.5S") == Some(D.millis(1500))
    assert D.from_iso("PT0.000000001S") == Some(D.nanos(1))
    assert D.from_iso("PT9007199254740.993S") == Some(D.nanos(9_007_199_254_740_993_000_000))


def test_iso_round_trip_follows_duration_test_ts():
    """Duration.test.ts:587-599."""
    for d in [
        D.nanos(1),
        D.millis(0.5),
        D.minutes(90),
        D.days(400),
        D.millis(-1500),
        D.nanos(123_456_789_012_345_678),
    ]:
        text = D.format_iso(d)
        assert text is not None
        parsed = D.from_iso(text.value)
        assert parsed is not None and D.equals(parsed.value, d)


def test_parts_follows_duration_test_ts():
    """Duration.test.ts:600-618, plus the infinity case above it."""
    assert D.parts(D.infinity) == dict.fromkeys(
        ("days", "hours", "minutes", "seconds", "millis", "nanos"), math.inf
    )
    assert D.parts(D.minutes(5.325)) == {
        "days": 0, "hours": 0, "minutes": 5, "seconds": 19, "millis": 500, "nanos": 0
    }  # fmt: skip
    assert D.parts(D.minutes(3.11125)) == {
        "days": 0, "hours": 0, "minutes": 3, "seconds": 6, "millis": 675, "nanos": 0
    }  # fmt: skip


def test_parts_fields_are_signed_js_numbers():
    """Zero fields of a negative value are -0, the infinities fill every field, and a day count
    past the double range is Infinity, all as exact bit patterns."""
    assert [f64(x) for x in parts_of(D.millis(-1500))] == [
        f64(-0.0), f64(-0.0), f64(-0.0), f64(-1.0), f64(-500.0), f64(-0.0)
    ]  # fmt: skip
    assert [f64(x) for x in parts_of(D.zero)] == [f64(0.0)] * 6
    assert [f64(x) for x in parts_of(D.millis(-0.0))] == [f64(0.0)] * 6
    assert [f64(x) for x in parts_of(D.negative_infinity)] == [f64(-math.inf)] * 6
    huge = D.parts(D.nanos(-(10**5000)))
    assert f64(huge["days"]) == f64(-math.inf)
    assert all(type(x) is float for x in parts_of(D.nanos(-(10**5000))))


def test_each_parts_call_returns_a_fresh_object():
    for d in (D.millis(1), D.infinity, D.negative_infinity):
        first = D.parts(d)
        first["days"] = 7.0
        assert D.parts(d) is not first and D.parts(d)["days"] != 7.0


def test_iso_rejects_what_js_regexp_rejects():
    """JS `$` never matches before a final newline and JS `\\d` is ASCII; Python's are not."""
    for text in ["P1D\n", "PT1S\n", "P\n", "PT\n", "P\u0661D", "PT\uff11S", "PT1.\u0665S"]:
        assert D.from_iso(text) is None, repr(text)


def test_iso_handles_counts_past_the_int_str_digit_limit():
    days = 10**5000 // 86_400_000_000_000
    text = D.format_iso(D.nanos(10**5000))
    assert text is not None and text.value.startswith("P" + decimal(days) + "DT")
    nines_days = (10**5000 - 1) * 86_400_000_000_000
    assert D.from_iso("P" + "9" * 5000 + "D") == Some(D.nanos(nines_days))


def test_from_iso_picks_millis_only_for_whole_safe_millis():
    max_safe = 2**53 - 1
    assert D.from_iso("PT9007199254740.991S") == Some(D.millis(max_safe))
    assert D.from_iso("-PT9007199254740.991S") == Some(D.millis(-max_safe))
    assert D.from_iso("PT9007199254740.992S") == Some(D.nanos((max_safe + 1) * 1_000_000))
    assert D.from_iso("PT0.0015S") == Some(D.nanos(1_500_000))


# == U6 toString, toJSON, Equal and Hash ========================================================


def test_to_string_and_to_json_follow_duration_test_ts():
    """Duration.test.ts:488-494, 621-626, 779-780."""
    assert str(D.infinity) == "Infinity" and str(D.negative_infinity) == "-Infinity"
    assert (str(D.nanos(10)), str(D.millis(2)), str(D.millis(2.125))) == (
        "10 nanos",
        "2 millis",
        "2125000 nanos",
    )
    assert (str(D.seconds(2)), str(D.seconds(2.5))) == ("2000 millis", "2500 millis")
    assert D.to_json(D.seconds(2)) == {"_id": "Duration", "_tag": "Millis", "millis": 2000}
    assert D.to_json(D.nanos(5)) == {"_id": "Duration", "_tag": "Nanos", "nanos": "5"}
    assert D.to_json(D.millis(1.5)) == {"_id": "Duration", "_tag": "Nanos", "nanos": "1500000"}
    assert D.to_json(D.infinity) == {"_id": "Duration", "_tag": "Infinity"}


def test_hash_follows_duration_test_ts():
    """Duration.test.ts:266-285: equal across representations, usable as a set member."""
    assert D.seconds(5) == D.nanos(5_000_000_000)
    assert hash(D.seconds(5)) == hash(D.nanos(5_000_000_000))
    assert hash(D.millis(-5000)) == hash(D.nanos(-5_000_000_000))
    assert D.nanos(5_000_000_000) in {D.seconds(5)}
    assert D.infinity != D.negative_infinity
    assert D.millis(2.0**1023) == D.nanos(1_000_000 << 1023)
    assert D.millis(1e303) in {D.millis(1e303)}


def test_equal_values_hash_alike():
    """The only hash promise: `a == b` implies `hash(a) == hash(b)`. Unequal values may collide
    (the two infinities may or may not), and no hash number is compared with the vendor's."""
    equal = [(a, b) for a in PROTOCOL for b in PROTOCOL if a == b]
    assert len(equal) > len(PROTOCOL)  # some pairs are equal across Millis and Nanos
    assert all(hash(a) == hash(b) for a, b in equal)
    assert all((a != b) is not (a == b) for a in PROTOCOL for b in PROTOCOL)


def test_lookalikes_and_other_types_are_never_equal():
    """Equal.symbol is `isDuration(that) && equals(this, that)`, so a lookalike of the value or of
    the JSON, a number or the string form is unequal in both directions."""
    for x in FOREIGN:
        assert D.millis(1) != x and x != D.millis(1)
    assert D.to_json(D.millis(1)) == JSON_LOOK_ALIKE


class EqualsAnything:
    def __eq__(self, that: object) -> bool:
        return True


def test_a_duration_on_the_left_decides_equality_itself():
    """Equal.symbol answers for any `that`: it never defers to the other operand, so an object
    claiming equality with everything is still unequal when the Duration is on the left."""
    assert (D.millis(1) == EqualsAnything()) is False
    assert (D.millis(1) != EqualsAnything()) is True


def test_json_dumps_strictly_and_round_trips_nanos_text_exactly():
    """`allow_nan=False` never fires (no infinite Millis payload), and Nanos is the exact decimal
    string even past Python's 4300-digit int/str limit."""
    for d in PROTOCOL:
        decoded = json.loads(json.dumps(D.to_json(d), allow_nan=False))
        match D.to_json(d):
            case {"_tag": "Nanos", "nanos": text}:
                assert decoded["nanos"] == text == decimal(cast(D.Nanos, d.value).nanos)
            case {"_tag": "Millis", "millis": m}:
                assert decoded["millis"] == m and math.isfinite(m)
            case other:
                assert decoded == other and set(other) == {"_id", "_tag"}
    huge = D.nanos((7 * 10**4800 + 12345) * 86_400_000_000_000)
    assert str(huge) == decimal(cast(D.Nanos, huge.value).nanos) + " nanos"
    assert len(str(huge)) == 4821 and str(huge).endswith("000001066608000000000000 nanos")


def test_repr_is_unchanged_and_names_the_case():
    assert repr(D.millis(1)) == "Duration(Millis(millis=1.0))"
    assert repr(D.nanos(5)) == "Duration(Nanos(nanos=5))"
    assert repr(D.infinity) == "Duration(Infinity())"


# == U7 Unit ====================================================================================


def test_unit_is_exactly_the_set_the_parser_accepts():
    """Duration.ts:159: sixteen names, singular and plural; any other unit word is invalid."""
    assert len(UNITS) == 16 and len(set(UNITS)) == 16
    assert all(D.from_input(f"2 {u}") is not None for u in UNITS)
    assert all(
        D.from_input(f"2 {w}") is None for w in ("ms", "sec", "fortnight", "nanoss", "Nanos")
    )
