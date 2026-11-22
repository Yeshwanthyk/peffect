"""Duration: a span of time, exact to the nanosecond. A port of the subset of Effect v4's
packages/effect/src/Duration.ts (vendor/effect-v4, commit 289a53f) that Clock and TestClock use.

A Duration holds one of four cases (Duration.ts:139 `DurationValue`): `Millis` (a JS number, here
a `float`), `Nanos` (a JS bigint, here an unbounded `int`), `Infinity` and `NegativeInfinity`.
Exact nanoseconds are only ever `int`, so they never lose precision through a float.

A Python `int` passed where upstream takes a JS number (`millis`, `seconds`, an `Input`) becomes
one the way JS `Number(bigint)` does: rounded to the nearest double, +-Infinity past its range.
Mapping, adaptations and the boundary cases: tests/test_duration_upstream.py.
"""

import builtins
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Final, Literal, Never, ReadOnly, TypedDict, TypeIs, final, overload

import peffect.option as _option


@final
@dataclass(frozen=True, slots=True)
class Millis:
    millis: float


@final
@dataclass(frozen=True, slots=True)
class Nanos:
    nanos: int


@final
@dataclass(frozen=True, slots=True)
class Infinity:
    pass


@final
@dataclass(frozen=True, slots=True)
class NegativeInfinity:
    pass


type DurationValue = Millis | Nanos | Infinity | NegativeInfinity

type Unit = Literal[
    "nano", "nanos", "micro", "micros", "milli", "millis", "second", "seconds",
    "minute", "minutes", "hour", "hours", "day", "days", "week", "weeks",
]  # fmt: skip
"""Duration.ts:159: the unit names a duration string accepts. `Input` stays `str`: Python can't
type upstream's `${number} ${Unit}` template literal."""

_TOKEN: Final = object()


@final
class Duration:
    """Built only by the constructors below, which normalize like upstream's private `make`."""

    __slots__ = ("_value",)
    _value: DurationValue

    def __init__(self, value: DurationValue, token: object) -> None:
        if token is not _TOKEN:
            raise TypeError("build a Duration with millis, nanos or from_input_unsafe")
        object.__setattr__(self, "_value", value)

    @property
    def value(self) -> DurationValue:
        return self._value

    def __setattr__(self, name: str, value: object) -> Never:
        raise AttributeError("Duration is immutable")

    def __delattr__(self, name: str) -> Never:
        raise AttributeError("Duration is immutable")

    def __eq__(self, that: object) -> bool:  # Duration.ts:425, Equal.symbol
        return isinstance(that, Duration) and equals(self, that)

    def __hash__(self) -> int:  # Duration.ts:415-424: canonical nanoseconds for finite values
        match self._value:
            case Millis(m):
                return hash(_round_millis_to_nanos(m))
            case Nanos(n):
                return hash(n)
            case v:  # equal values must hash alike; unequal values may collide
                return hash(type(v).__name__)

    def __repr__(self) -> str:
        return f"Duration({self._value!r})"

    def __str__(self) -> str:  # Duration.ts:430 toString
        match self._value:
            case Millis(m):
                return f"{_js_number_string(m)} millis"
            case Nanos(n):
                return f"{_decimal_string(n)} nanos"
            case Infinity():
                return "Infinity"
            case NegativeInfinity():
                return "-Infinity"


class DurationObject(TypedDict, total=False):
    """Duration.ts:157. Every field is optional; a missing or None field counts as unset."""

    weeks: ReadOnly[float | None]
    days: ReadOnly[float | None]
    hours: ReadOnly[float | None]
    minutes: ReadOnly[float | None]
    seconds: ReadOnly[float | None]
    milliseconds: ReadOnly[float | None]
    microseconds: ReadOnly[float | None]
    nanoseconds: ReadOnly[float | None]


type Input = (
    Duration | int | float | str | Nanos | tuple[float, float] | list[float] | DurationObject
)
"""Duration.ts:203. A bare number is millis. `Nanos(n)` stands in for upstream's bigint
nanoseconds; `(seconds, nanos)` as a tuple or a two-element list is upstream's hrtime pair.
A list's length can't be checked statically, so `from_input_unsafe` checks it at runtime.

Adaptations from upstream's JS coercions: a DurationObject must be a `dict` (upstream reads
any object, so a `Map` is zero), and its fields must be None or a non-bool number (upstream
coerces `true` and numeric strings)."""


# --- JS number arithmetic -------------------------------------------------------------------


def _number(x: float) -> float:
    """JS `Number(x)`: an int too large for a double is +-Infinity, not an OverflowError."""
    if isinstance(x, float):
        return x
    try:
        return float(x)
    except OverflowError:
        return math.inf if x > 0 else -math.inf


def _round_ties_away_from_zero(x: float) -> int:  # Duration.ts:43
    a = builtins.abs(x)
    whole = math.floor(a)
    rounded = whole + 1 if a - whole >= 0.5 else whole
    return -rounded if x < 0 else rounded


def _round_millis_to_nanos(millis: float) -> int:  # Duration.ts:45
    if millis.is_integer():
        return int(millis) * 1_000_000
    return _round_ties_away_from_zero(millis * 1_000_000)


def _trunc_divmod(n: int, d: int) -> tuple[int, int]:
    """JS bigint `/` and `%`: the quotient truncates toward zero, the remainder takes n's sign."""
    q = builtins.abs(n) // builtins.abs(d)
    q = -q if (n < 0) != (d < 0) else q
    return q, n - q * d


def _nanos_to_unit(nanos: int, divisor: int) -> float:  # Duration.ts:50
    value = _number(nanos)
    if math.isfinite(value):
        return value / divisor
    q, r = _trunc_divmod(nanos, divisor)
    return _number(q) + _number(r) / divisor


# --- make (Duration.ts:462) -----------------------------------------------------------------


def _make(value: DurationValue) -> Duration:
    return Duration(value, _TOKEN)


def _from_number(x: float) -> Duration:
    if math.isnan(x) or x == 0:
        return zero
    if math.isinf(x):
        return infinity if x > 0 else negative_infinity
    if not x.is_integer():
        return _make(Nanos(_round_millis_to_nanos(x)))
    return _make(Millis(x))


def _from_bigint(n: int) -> Duration:
    return zero if n == 0 else _make(Nanos(n))


zero: Final[Duration] = _make(Millis(0.0))
infinity: Final[Duration] = _make(Infinity())
negative_infinity: Final[Duration] = _make(NegativeInfinity())


def nanos(nanos: int) -> Duration:
    return _from_bigint(nanos)


def millis(millis: float) -> Duration:
    return _from_number(_number(millis))


def seconds(seconds: float) -> Duration:
    return _from_number(_number(seconds) * 1000)


def minutes(minutes: float) -> Duration:
    return _from_number(_number(minutes) * 60_000)


def hours(hours: float) -> Duration:
    return _from_number(_number(hours) * 3_600_000)


def micros(micros: int) -> Duration:
    """Duration.ts:747: a bigint count, carried as a Python `int` like `nanos`."""
    return _from_bigint(micros * 1_000)


def days(days: float) -> Duration:  # Duration.ts:832
    return _from_number(_number(days) * 86_400_000)


def weeks(weeks: float) -> Duration:  # Duration.ts:849
    return _from_number(_number(weeks) * 604_800_000)


def is_duration(u: object) -> TypeIs[Duration]:
    """Duration.ts:498 `isDuration`: only a Duration built here. Upstream checks a TypeId
    property, so a look-alike carrying the id would pass there; nothing here can carry it."""
    return isinstance(u, Duration)


# --- from_input_unsafe (Duration.ts:246-330) ------------------------------------------------

# JS `\s` (WhiteSpace and LineTerminator) and ASCII-only `\d`; used with fullmatch, as JS `^...$`.
_JS_SPACE = "\t\n\v\f\r \u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
_DURATION_REGEXP: Final = re.compile(
    rf"(-?[0-9]+(?:\.[0-9]+)?)[{_JS_SPACE}]+"
    r"(nanos?|micros?|millis?|seconds?|minutes?|hours?|days?|weeks?)"
)
_NANOS_PER_UNIT: Final = {"nano": 1, "micro": 1_000}
_MILLIS_PER_UNIT: Final = {
    "milli": 1,
    "second": 1_000,
    "minute": 60_000,
    "hour": 3_600_000,
    "day": 86_400_000,
    "week": 604_800_000,
}


def _divide_ties_away_from_zero(numerator: int, denominator: int) -> int:  # Duration.ts:71
    a = builtins.abs(numerator)
    rounded = a // denominator + (1 if a % denominator * 2 >= denominator else 0)
    return -rounded if numerator < 0 else rounded


def _decimal_integer(text: str) -> int:
    """Parse validated ASCII digits without Python's process-wide decimal limit."""
    negative = text.startswith("-")
    digits = text[1:] if negative else text
    value = 0
    for start in range(0, len(digits), 600):
        chunk = digits[start : start + 600]
        value = value * 10 ** len(chunk) + int(chunk)
    return -value if negative else value


def _parse_nanos(text: str, scale: int) -> int:  # Duration.ts:58
    if "." not in text:
        return _decimal_integer(text) * scale
    negative = text[0] == "-"
    whole, fractional = text[1 if negative else 0 :].split(".")
    fractional_scale = 10 ** len(fractional)
    scaled = (_decimal_integer(whole) * fractional_scale + _decimal_integer(fractional)) * scale
    return _divide_ties_away_from_zero(-scaled if negative else scaled, fractional_scale)


def _from_millis_string(text: str, scale: int) -> Duration:  # Duration.ts:77
    millis = float(text) * scale
    if not math.isfinite(millis):
        return _from_number(millis)
    nanos = _parse_nanos(text, scale * 1_000_000)
    # Keep the millisecond representation only when it preserves the exact value.
    if millis.is_integer() and int(millis) * 1_000_000 == nanos:
        return _from_number(millis)
    return _from_bigint(nanos)


def _from_string(text: str) -> Duration:
    if text in ("Infinity", "-Infinity"):
        return infinity if text == "Infinity" else negative_infinity
    found = _DURATION_REGEXP.fullmatch(text)
    if found is None:
        return _invalid(text)
    amount, unit = found.group(1), found.group(2).removesuffix("s")
    if unit in _NANOS_PER_UNIT:
        return nanos(_parse_nanos(amount, _NANOS_PER_UNIT[unit]))
    return _from_millis_string(amount, _MILLIS_PER_UNIT[unit])


def _is_bigint(value: object) -> TypeIs[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_js_number(value: object) -> TypeIs[int | float]:
    """`typeof value === "number"`; Python's bool is an int but JS's boolean is not a number."""
    return isinstance(value, int | float) and not isinstance(value, bool)


def _pair_numbers(pair: Sequence[object]) -> tuple[float, float]:
    """Exactly two JS numbers, as doubles; any other array is invalid (Duration.ts:323)."""
    match pair:
        case (first, second) if _is_js_number(first) and _is_js_number(second):
            return _number(first), _number(second)
        case _:
            return _invalid_array(pair)


def _from_pair(pair: Sequence[object]) -> Duration:  # Duration.ts:322
    seconds, nanos_ = both = _pair_numbers(pair)
    if math.isnan(seconds) or math.isnan(nanos_):  # NaN, then -Infinity, then Infinity
        return zero
    if -math.inf in both:
        return negative_infinity
    if math.inf in both:
        return infinity
    total = seconds * 1_000_000_000 + nanos_
    if math.isfinite(total) and seconds.is_integer() and nanos_.is_integer():
        return _from_bigint(int(seconds) * 1_000_000_000 + int(nanos_))
    return _from_nanos_number(total)


# DurationObject fields in upstream's addition order, with their millisecond and nanosecond
# scales; microseconds and nanoseconds never enter the millisecond sum (Duration.ts:342).
_OBJECT_FIELDS: Final = (
    ("weeks", 604_800_000, 604_800_000_000_000),
    ("days", 86_400_000, 86_400_000_000_000),
    ("hours", 3_600_000, 3_600_000_000_000),
    ("minutes", 60_000, 60_000_000_000),
    ("seconds", 1_000, 1_000_000_000),
    ("milliseconds", 1, 1_000_000),
    ("microseconds", None, 1_000),
    ("nanoseconds", None, 1),
)


def _object_values(obj: Mapping[str, object]) -> list[float | None]:
    """Each field as a JS number, or None when missing or None; any other value is invalid."""
    if not isinstance(obj, dict):  # a Mapping that is not a dict is not a DurationObject
        return _invalid(obj)
    values: list[float | None] = []
    for key, _, _ in _OBJECT_FIELDS:
        value = obj.get(key)
        if value is not None and not _is_js_number(value):
            return _invalid(obj)
        values.append(None if value is None else _number(value))
    return values


def _truthy(value: float | None) -> float | None:
    """The field when JS would read it as true; None, +-0 and NaN are all unset."""
    return value if value is not None and value != 0 and not math.isnan(value) else None


def _sum_object_nanos(fields: list[float | None]) -> int | None:  # Duration.ts:366
    if any(v is not None and not v.is_integer() for v in fields):
        return None
    scales = (scale for _, _, scale in _OBJECT_FIELDS)
    pairs = zip(fields, scales, strict=True)
    return builtins.sum(int(v) * scale for v, scale in pairs if v is not None)


def _nullish_zero(value: float | None) -> float:
    """JS `value ?? 0`: only a missing field is 0; NaN and -0 are kept."""
    return 0.0 if value is None else value


def _object_millis(fields: list[float | None]) -> float:
    """Duration.ts:342-347: the set week..millisecond fields, added in upstream's order."""
    millis = 0.0
    for value, (_, scale, _) in zip(fields, _OBJECT_FIELDS, strict=True):
        if value is not None and scale is not None:
            millis += value * scale
    return millis


def _from_whole_millis(millis: float, fields: list[float | None]) -> Duration:  # :348-353
    if not math.isfinite(millis):
        return _from_number(millis)
    exact = _sum_object_nanos(fields)
    if exact is None or int(millis) * 1_000_000 == exact:
        return _from_number(millis)
    return _from_bigint(exact)


def _from_object(obj: Mapping[str, object]) -> Duration:  # Duration.ts:340
    values = _object_values(obj)
    fields = [_truthy(v) for v in values]
    millis = _object_millis(fields)
    if fields[6] is None and fields[7] is None:  # no microseconds or nanoseconds set
        return _from_whole_millis(millis, fields)
    # `??` replaces only a missing field, so a NaN micro or nano field reaches this total
    # even though the truthiness checks skip it.
    total = millis * 1_000_000 + _nullish_zero(values[6]) * 1_000 + _nullish_zero(values[7])
    exact = _sum_object_nanos(fields) if math.isfinite(total) else None
    return _from_nanos_number(total) if exact is None else _from_bigint(exact)


def _js_string(value: object) -> str:
    match value:
        case None:
            return "null"
        case bool():
            return "true" if value else "false"
        case dict():
            return "[object Object]"
        case _:
            return str(value)


def _invalid(value: object) -> Never:  # Duration.ts:384
    raise ValueError(f"Invalid Input: {_js_string(value)}")


def _invalid_array(items: Sequence[object]) -> Never:
    """`String(array)` is Array.prototype.join: null and undefined elements become ""."""
    text = ",".join("" if x is None else _js_string(x) for x in items)
    raise ValueError(f"Invalid Input: {text}")


def from_input_unsafe(input: Input) -> Duration:
    match input:
        case Duration():
            return input
        case bool():  # JS rejects booleans (typeof "boolean"); Python bool is an int
            return _invalid(input)
        case int() | float():
            return millis(input)
        case Nanos(nanos=n):  # upstream's bigint
            return nanos(n) if _is_bigint(n) else _invalid(input)
        case tuple() | list():
            return _from_pair(input)
        case str():
            return _from_string(input)
        case {}:
            return _from_object(input)
        case _:  # the Input union is closed, but an untyped caller can pass anything
            return _invalid(input)


def from_input(input: Input) -> _option.Option[Duration]:
    """Duration.ts:405 `Option.liftThrowable(fromInputUnsafe)`: an invalid input is absent.
    Keeps lift_throwable's adaptation: only an Exception becomes absent; a BaseException such as
    KeyboardInterrupt or CancelledError propagates."""
    return _option.lift_throwable(from_input_unsafe)(input)


# --- getters (Duration.ts:891, 1051) --------------------------------------------------------


def to_millis(input: Input) -> float:
    match from_input_unsafe(input).value:
        case Millis(m):
            return m
        case Nanos(n):
            return _nanos_to_unit(n, 1_000_000)
        case Infinity():
            return math.inf
        case NegativeInfinity():
            return -math.inf


def to_nanos_unsafe(input: Input) -> int:
    match from_input_unsafe(input).value:
        case Millis(m):
            return _round_millis_to_nanos(m)
        case Nanos(n):
            return n
        case Infinity() | NegativeInfinity():
            raise ValueError("Cannot convert infinite duration to nanos")


def _to_unit(input: Input, on_millis: Callable[[float], float], nanos_per_unit: int) -> float:
    """Duration.ts:867-1011: millis scaled as a JS number, nanos through `nanosToUnit`."""
    match from_input_unsafe(input).value:
        case Millis(m):
            return on_millis(m)
        case Nanos(n):
            return _nanos_to_unit(n, nanos_per_unit)
        case Infinity():
            return math.inf
        case NegativeInfinity():
            return -math.inf


def to_micros(input: Input) -> float:  # Duration.ts:867: millis * 1_000
    return _to_unit(input, lambda m: m * 1_000, 1_000)


def to_seconds(input: Input) -> float:  # Duration.ts:915
    return _to_unit(input, lambda m: m / 1_000, 1_000_000_000)


def to_minutes(input: Input) -> float:  # Duration.ts:939
    return _to_unit(input, lambda m: m / 60_000, 60_000_000_000)


def to_hours(input: Input) -> float:  # Duration.ts:963
    return _to_unit(input, lambda m: m / 3_600_000, 3_600_000_000_000)


def to_days(input: Input) -> float:  # Duration.ts:987
    return _to_unit(input, lambda m: m / 86_400_000, 86_400_000_000_000)


def to_weeks(input: Input) -> float:  # Duration.ts:1011
    return _to_unit(input, lambda m: m / 604_800_000, 604_800_000_000_000)


def to_nanos(input: Input) -> _option.Option[int]:
    """Duration.ts:1084 `Option.liftThrowable(toNanosUnsafe)`: an infinite or invalid input is
    absent. Keeps lift_throwable's adaptation: only an Exception becomes absent; a
    BaseException such as KeyboardInterrupt or CancelledError propagates."""
    return _option.lift_throwable(to_nanos_unsafe)(input)


def to_hr_time(input: Input) -> tuple[float, float]:
    """Duration.ts:1101 and nanosToHrTime (85): seconds and nanoseconds, each signed like the
    total, from bigint quotient and remainder; JS bigints have no -0, so a zero part is +0."""
    match from_input_unsafe(input).value:
        case Infinity():
            return (math.inf, 0.0)
        case NegativeInfinity():
            return (-math.inf, 0.0)
        case Millis(m):
            total = _round_millis_to_nanos(m)
        case Nanos(n):
            total = n
    sign = -1 if total < 0 else 1
    whole, part = divmod(builtins.abs(total), 1_000_000_000)
    return (_number(sign * whole), _number(sign * part))


# --- pattern matching (Duration.ts:1140, 1198) ----------------------------------------------


@overload
def match[A, B, C](
    self: Duration,
    *,
    on_millis: Callable[[float], A],
    on_nanos: Callable[[int], B],
    on_infinity: Callable[[], C],
) -> A | B | C: ...
@overload
def match[A, B, C, D](
    self: Duration,
    *,
    on_millis: Callable[[float], A],
    on_nanos: Callable[[int], B],
    on_infinity: Callable[[], C],
    on_negative_infinity: Callable[[], D],
) -> A | B | C | D: ...
def match[A, B, C, D](
    self: Duration,
    *,
    on_millis: Callable[[float], A],
    on_nanos: Callable[[int], B],
    on_infinity: Callable[[], C],
    on_negative_infinity: Callable[[], D] | None = None,
) -> A | B | C | D:
    match self.value:
        case Millis(m):
            return on_millis(m)
        case Nanos(n):
            return on_nanos(n)
        case Infinity():
            return on_infinity()
        case NegativeInfinity():
            return on_infinity() if on_negative_infinity is None else on_negative_infinity()


def match_pair[A, B, C](
    self: Duration,
    that: Duration,
    *,
    on_millis: Callable[[float, float], A],
    on_nanos: Callable[[int, int], B],
    on_infinity: Callable[[Duration, Duration], C],
) -> A | B | C:
    """Duration.ts:1198: `on_infinity(self, that)` when either side is infinite, `on_millis` when
    both are Millis, else `on_nanos` with the Millis side converted. Only one callback runs."""
    s, t = self.value, that.value
    if isinstance(s, Infinity | NegativeInfinity) or isinstance(t, Infinity | NegativeInfinity):
        return on_infinity(self, that)
    if isinstance(s, Millis) and isinstance(t, Millis):
        return on_millis(s.millis, t.millis)
    return on_nanos(to_nanos_unsafe(self), to_nanos_unsafe(that))


# --- predicates (Duration.ts:516-594) -------------------------------------------------------


def is_finite(self: Duration) -> bool:
    return isinstance(self.value, Millis | Nanos)


def is_zero(self: Duration) -> bool:
    match self.value:
        case Millis(m):
            return m == 0
        case Nanos(n):
            return n == 0
        case _:
            return False


def is_negative(self: Duration) -> bool:
    match self.value:
        case Millis(m):
            return m < 0
        case Nanos(n):
            return n < 0
        case Infinity():
            return False
        case NegativeInfinity():
            return True


def is_positive(self: Duration) -> bool:  # Duration.ts:594
    match self.value:
        case Millis(m):
            return m > 0
        case Nanos(n):
            return n > 0
        case Infinity():
            return True
        case NegativeInfinity():
            return False


def abs(self: Duration) -> Duration:
    """Duration.ts:623: both infinities become `infinity`; a non-negative value is returned
    unchanged (the same object)."""
    match self.value:
        case Infinity() | NegativeInfinity():
            return infinity
        case Millis(m):
            return _from_number(-m) if m < 0 else self
        case Nanos(n):
            return _from_bigint(-n) if n < 0 else self


def negate(self: Duration) -> Duration:
    """Duration.ts:651: a zero value is returned unchanged (the same object)."""
    match self.value:
        case Infinity():
            return negative_infinity
        case NegativeInfinity():
            return infinity
        case Millis(m):
            return self if m == 0 else _from_number(-m)
        case Nanos(n):
            return self if n == 0 else _from_bigint(-n)


# --- comparison and arithmetic (Duration.ts:1262-1645) --------------------------------------


def _compare(a: float, b: float) -> Literal[-1, 0, 1]:
    return -1 if a < b else 1 if a > b else 0


def _compare_infinities(self: Duration, that: Duration) -> Literal[-1, 0, 1]:
    s, t = self.value, that.value
    if type(s) is type(t):
        return 0
    if isinstance(s, Infinity):
        return 1
    if isinstance(s, NegativeInfinity):
        return -1
    return -1 if isinstance(t, Infinity) else 1


def order(self: Duration, that: Duration) -> Literal[-1, 0, 1]:
    """Duration.ts:1262 `Order`."""
    return match_pair(
        self, that, on_millis=_compare, on_nanos=_compare, on_infinity=_compare_infinities
    )


def equals(self: Duration, that: Duration) -> bool:
    """Duration.ts:1334 `Equivalence`."""
    return match_pair(
        self,
        that,
        on_millis=lambda s, t: s == t,
        on_nanos=lambda s, t: s == t,
        on_infinity=lambda s, t: type(s.value) is type(t.value),
    )


# Order.ts:685-791 and 827-953 over `order`. Duration-only like upstream: no Input conversion,
# and a tie returns the first argument itself (an equal Millis/Nanos pair keeps its form).


def is_less_than(self: Duration, that: Duration) -> bool:  # Duration.ts:1666
    return order(self, that) == -1


def is_less_than_or_equal_to(self: Duration, that: Duration) -> bool:  # Duration.ts:1689
    return order(self, that) != 1


def is_greater_than(self: Duration, that: Duration) -> bool:  # Duration.ts:1709
    return order(self, that) == 1


def is_greater_than_or_equal_to(self: Duration, that: Duration) -> bool:  # Duration.ts:1732
    return order(self, that) != -1


def min(self: Duration, that: Duration) -> Duration:  # Duration.ts:1356
    return self if self is that or order(self, that) < 1 else that


def max(self: Duration, that: Duration) -> Duration:  # Duration.ts:1376
    return self if self is that or order(self, that) > -1 else that


def clamp(self: Duration, *, minimum: Duration, maximum: Duration) -> Duration:  # :1399
    """`min(maximum, max(minimum, self))`: a tie with a bound returns the bound, and inverted
    bounds return `maximum`."""
    return min(maximum, max(minimum, self))


def between(self: Duration, *, minimum: Duration, maximum: Duration) -> bool:  # :1314
    """Inclusive; inverted bounds are never satisfied."""
    return not is_less_than(self, minimum) and not is_greater_than(self, maximum)


def _sum_infinities(self: Duration, that: Duration) -> Duration:
    s, t = self.value, that.value
    if isinstance(s, Infinity) and isinstance(t, NegativeInfinity):
        return zero
    if isinstance(s, NegativeInfinity) and isinstance(t, Infinity):
        return zero
    if isinstance(s, Infinity) or isinstance(t, Infinity):
        return infinity
    return negative_infinity


def sum(self: Duration, that: Duration) -> Duration:
    return match_pair(
        self,
        that,
        on_millis=lambda s, t: _from_number(s + t),
        on_nanos=lambda s, t: _from_bigint(s + t),
        on_infinity=_sum_infinities,
    )


def _subtract_infinities(self: Duration, that: Duration) -> Duration:
    s, t = self.value, that.value
    if isinstance(s, Infinity):
        return zero if isinstance(t, Infinity) else infinity
    if isinstance(s, NegativeInfinity):
        return zero if isinstance(t, NegativeInfinity) else negative_infinity
    return negative_infinity if isinstance(t, Infinity) else infinity


def subtract(self: Duration, that: Duration) -> Duration:
    return match_pair(
        self,
        that,
        on_millis=lambda s, t: _from_number(s - t),
        on_nanos=lambda s, t: _from_bigint(s - t),
        on_infinity=_subtract_infinities,
    )


# --- divide and times (Duration.ts:1426-1559) -----------------------------------------------
# The factor is a JS number: a Python int becomes one through `_number` (Number(bigint)), so
# 2**53 + 1 acts as 2**53 and 10**400 as Infinity. Nanos stay exact: an integral factor is
# applied as a bigint, and BigInt(by) of a fractional divisor throws (here: is not integral).

_MAX_SAFE_INTEGER: Final = 2**53 - 1  # Number.MAX_SAFE_INTEGER


def _infinity_by_sign(positive: bool, factor: float) -> Duration:
    """`by > 0 ? infinity : by < 0 ? negativeInfinity : zero`, mirrored for -Infinity."""
    if factor > 0:
        return infinity if positive else negative_infinity
    if factor < 0:
        return negative_infinity if positive else infinity
    return zero  # zero, -0 and NaN


def _js_divide(a: float, b: float) -> float:
    """JS `a / b`; Python raises on a zero divisor where IEEE 754 gives NaN or signed Infinity."""
    if b != 0:
        return a / b
    if a == 0 or math.isnan(a):
        return math.nan
    return math.copysign(math.inf, math.copysign(1.0, a) * math.copysign(1.0, b))


def _from_nanos_number(x: float) -> Duration:  # Duration.ts:48 fromNanosNumber
    return _from_bigint(_round_ties_away_from_zero(x)) if math.isfinite(x) else _from_number(x)


def divide(self: Duration, by: float) -> _option.Option[Duration]:  # Duration.ts:1426
    """None for a zero, -0 or non-finite divisor, and for a fractional divisor of Nanos."""
    by = _number(by)
    if not math.isfinite(by) or by == 0:
        return None
    match self.value:
        case Millis(m):
            return _option.some(_from_number(m / by))
        case Nanos(n) if by.is_integer():
            return _option.some(_from_bigint(_trunc_divmod(n, int(by))[0]))
        case Nanos():  # BigInt(by) throws for a fractional divisor
            return None
        case Infinity() | NegativeInfinity():
            return _option.some(_infinity_by_sign(isinstance(self.value, Infinity), by))


def divide_unsafe(self: Duration, by: float) -> Duration:  # Duration.ts:1479
    """`zero` for a non-finite divisor or a fractional divisor of Nanos; IEEE 754 signs on +-0."""
    by = _number(by)
    if not math.isfinite(by):
        return zero
    match self.value:
        case Millis(m):
            return _from_number(_js_divide(m, by))
        case Nanos(n) if by == 0:
            return _from_number(_js_divide(_number(n), by))  # only n's sign and zeroness matter
        case Nanos(n) if by.is_integer():
            return _from_bigint(_trunc_divmod(n, int(by))[0])
        case Nanos():
            return zero
        case Infinity() | NegativeInfinity():
            return _infinity_by_sign(isinstance(self.value, Infinity), by)


def _times_nanos(n: int, factor: float) -> Duration:  # Duration.ts:1538-1555
    if factor.is_integer():  # Number.isInteger: finite and whole, -0 included
        return _from_bigint(n * int(factor))
    nanos_number = _number(n)
    scaled = nanos_number * factor
    safe = builtins.abs(nanos_number) <= _MAX_SAFE_INTEGER
    if not math.isfinite(factor) or (safe and builtins.abs(scaled) <= _MAX_SAFE_INTEGER):
        return _from_nanos_number(scaled)
    numerator, denominator = factor.as_integer_ratio()  # the vendor's doubling loop, exactly
    return _from_bigint(_divide_ties_away_from_zero(n * numerator, denominator))


def times(self: Duration, times: float) -> Duration:  # Duration.ts:1530
    factor = _number(times)
    match self.value:
        case Millis(m):
            return _from_number(m * factor)
        case Nanos(n):
            return _times_nanos(n, factor)
        case Infinity() | NegativeInfinity():
            return _infinity_by_sign(isinstance(self.value, Infinity), factor)


# --- parts and format (Duration.ts:1789-1895) -----------------------------------------------


class Parts(TypedDict):
    """Duration.ts:1789 `parts`: a fresh object of JS numbers, each `sign * Number(count)`, so a
    huge count rounds to a double or becomes +-Infinity, and a zero field of a negative value is
    -0. Exact counts are what `format_iso` prints, not these."""

    days: float
    hours: float
    minutes: float
    seconds: float
    millis: float
    nanos: float


def _parts_of(value: float) -> Parts:
    return Parts(days=value, hours=value, minutes=value, seconds=value, millis=value, nanos=value)


def parts(self: Duration) -> Parts:
    match self.value:
        case Infinity():
            return _parts_of(math.inf)
        case NegativeInfinity():
            return _parts_of(-math.inf)
        case _:
            pass
    n = to_nanos_unsafe(self)
    sign = -1.0 if n < 0 else 1.0
    ms, nanos_part = divmod(builtins.abs(n), 1_000_000)
    sec, ms_part = divmod(ms, 1_000)
    mins, sec_part = divmod(sec, 60)
    hrs, min_part = divmod(mins, 60)
    days, hr_part = divmod(hrs, 24)
    return Parts(
        days=sign * _number(days),
        hours=sign * _number(hr_part),
        minutes=sign * _number(min_part),
        seconds=sign * _number(sec_part),
        millis=sign * _number(ms_part),
        nanos=sign * _number(nanos_part),
    )


def _js_number_string(x: float) -> str:
    """JS `${x}` for a whole number: digits below 1e21, then exponent notation (repr's shortest
    round-trip form, e.g. `1e+21`), and `Infinity`. Not JS number text in general: a fraction
    below 1e-6 or a -0 would differ, and neither reaches here (Millis payloads are whole)."""
    if math.isinf(x):
        return "Infinity" if x > 0 else "-Infinity"
    # Expand the shortest round-trip decimal, not the exact binary integer.
    return f"{Decimal(repr(x)):f}".removesuffix(".0") if builtins.abs(x) < 1e21 else repr(x)


def format(self: Duration) -> str:
    """``2d 6h``, ``1s 500ms``, ``1ms 500000ns``; ``0``, ``Infinity``, ``-Infinity``. The pieces
    are the nonzero `parts`, so a huge day count prints as a JS number (``1e+21d``)."""
    match self.value:
        case Infinity():
            return "Infinity"
        case NegativeInfinity():
            return "-Infinity"
        case _:
            pass
    if is_zero(self):
        return "0"
    if is_negative(self):
        return "-" + format(abs(self))
    p = parts(self)
    pieces = (
        (p["days"], "d"),
        (p["hours"], "h"),
        (p["minutes"], "m"),
        (p["seconds"], "s"),
        (p["millis"], "ms"),
        (p["nanos"], "ns"),
    )
    return " ".join(f"{_js_number_string(value)}{unit}" for value, unit in pieces if value != 0)


# --- ISO 8601 (Duration.ts:1924-2030) -------------------------------------------------------
# Counts are exact ints throughout: days print every digit, like a JS bigint.

_NANOS_PER_SECOND: Final = 1_000_000_000
_NANOS_PER_MINUTE: Final = 60 * _NANOS_PER_SECOND
_NANOS_PER_HOUR: Final = 60 * _NANOS_PER_MINUTE
_NANOS_PER_DAY: Final = 24 * _NANOS_PER_HOUR
_NANOS_PER_WEEK: Final = 7 * _NANOS_PER_DAY
_DECIMAL_CHUNK: Final = 10**600


def _decimal_string(n: int) -> str:
    """`str(n)` without Python's process-wide digit limit, 600 digits at a time."""
    if n < 0:
        return "-" + _decimal_string(-n)
    chunks: list[str] = []
    while n >= _DECIMAL_CHUNK:
        n, low = divmod(n, _DECIMAL_CHUNK)
        chunks.append(f"{low:0600d}")
    return str(n) + "".join(reversed(chunks))


def _iso_time(hours: int, minutes: int, seconds: int, fraction: int) -> str:
    time = f"{hours}H" if hours != 0 else ""
    if minutes != 0:
        time += f"{minutes}M"
    if fraction != 0:
        time += f"{seconds}.{str(fraction).rjust(9, '0').rstrip('0')}S"
    elif seconds != 0:
        time += f"{seconds}S"
    return time


def format_iso(self: Duration) -> _option.Option[str]:
    """``P1DT2H``, ``PT1.5S``, ``-P1DT0.001S``, ``PT0S``; None for an infinite duration."""
    if not is_finite(self):
        return None
    n = to_nanos_unsafe(self)
    days, rest = divmod(builtins.abs(n), _NANOS_PER_DAY)
    hours, rest = divmod(rest, _NANOS_PER_HOUR)
    minutes, rest = divmod(rest, _NANOS_PER_MINUTE)
    seconds, fraction = divmod(rest, _NANOS_PER_SECOND)
    time = _iso_time(hours, minutes, seconds, fraction)
    out = "-P" if n < 0 else "P"
    if days != 0:
        out += f"{_decimal_string(days)}D"
    if time:
        out += f"T{time}"
    return _option.some("PT0S" if out == "P" else out)


# Duration.ts:1951 with JS semantics spelled out: `[0-9]` for JS's ASCII `\d`, and `\Z` plus
# fullmatch for JS's `$`, which (without the m flag) never matches before a trailing newline.
_ISO_PATTERN: Final = re.compile(
    r"([+-])?P(?!\Z)(?:([0-9]+)W)?(?:([0-9]+)D)?"
    r"(?:T(?!\Z)(?:([0-9]+)(?:[.,]([0-9]{1,9}))?H)?"
    r"(?:([0-9]+)(?:[.,]([0-9]{1,9}))?M)?"
    r"(?:([0-9]+)(?:[.,]([0-9]{1,9}))?S)?)?"
)


def _iso_component(whole: str | None, fraction: str | None, scale: int) -> int:  # :1955
    total = 0 if whole is None else _decimal_integer(whole) * scale
    if fraction is None:
        return total
    return total + int(fraction.ljust(9, "0")) * (scale // _NANOS_PER_SECOND)


def _fraction_not_last(hf: str | None, m: str | None, mf: str | None, s: str | None) -> bool:
    """Only the last time component may carry a fraction."""
    return (hf is not None and (m is not None or s is not None)) or (
        mf is not None and s is not None
    )


def _from_iso_nanos(signed: int) -> Duration:
    """Millis when the total is whole milliseconds and a safe integer, else exact Nanos."""
    ms, rest = divmod(signed, 1_000_000)  # rest is 0 exactly when JS's truncating % is 0
    return millis(ms) if rest == 0 and builtins.abs(ms) <= _MAX_SAFE_INTEGER else nanos(signed)


def from_iso(input: str) -> _option.Option[Duration]:
    """Weeks, days, hours, minutes and seconds, an optional sign, a 1-9 digit fraction (`.` or
    `,`) on the last time component; years and months are not accepted."""
    found = _ISO_PATTERN.fullmatch(input)
    if found is None:
        return None
    sign, w, d, h, hf, m, mf, s, sf = found.groups()
    if _fraction_not_last(hf, m, mf, s):
        return None
    total = (
        _iso_component(w, None, _NANOS_PER_WEEK)
        + _iso_component(d, None, _NANOS_PER_DAY)
        + _iso_component(h, hf, _NANOS_PER_HOUR)
        + _iso_component(m, mf, _NANOS_PER_MINUTE)
        + _iso_component(s, sf, _NANOS_PER_SECOND)
    )
    return _option.some(_from_iso_nanos(-total if sign == "-" else total))


# --- JSON (Duration.ts:442 toJSON) -------------------------------------------------------------


class MillisJson(TypedDict):
    _id: Literal["Duration"]
    _tag: Literal["Millis"]
    millis: float


class NanosJson(TypedDict):
    """`nanos` is the exact decimal string: upstream's `String(bigint)`, never a JSON number."""

    _id: Literal["Duration"]
    _tag: Literal["Nanos"]
    nanos: str


class InfinityJson(TypedDict):
    _id: Literal["Duration"]
    _tag: Literal["Infinity"]


class NegativeInfinityJson(TypedDict):
    _id: Literal["Duration"]
    _tag: Literal["NegativeInfinity"]


type DurationJson = MillisJson | NanosJson | InfinityJson | NegativeInfinityJson


def to_json(self: Duration) -> DurationJson:
    """A fresh dict on each call, for `json.dumps(to_json(d), allow_nan=False)`: a Millis payload
    is always finite, so the strict encoder never rejects one. `_tag` narrows the union."""
    match self.value:
        case Millis(m):
            return {"_id": "Duration", "_tag": "Millis", "millis": m}
        case Nanos(n):
            return {"_id": "Duration", "_tag": "Nanos", "nanos": _decimal_string(n)}
        case Infinity():
            return {"_id": "Duration", "_tag": "Infinity"}
        case NegativeInfinity():
            return {"_id": "Duration", "_tag": "NegativeInfinity"}
