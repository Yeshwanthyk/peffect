"""Positive Duration U1-U7 contracts (PARITY_PLAN P02), checked by pyright in strict mode."""

from typing import Literal, assert_type

from peffect import duration as D
from peffect.duration import Duration, Input
from peffect.option import Option


def anything() -> object:
    return 1


def some_input() -> Input:
    return "1 second"


# == constructors: micros takes the bigint carrier (int), days and weeks a JS number ==
assert_type(D.micros(1), Duration)
assert_type(D.days(1), Duration)
assert_type(D.days(1.5), Duration)
assert_type(D.weeks(2), Duration)

# == sign: predicates and Duration -> Duration ==
assert_type(D.is_positive(D.zero), bool)
assert_type(D.abs(D.seconds(-1)), Duration)
assert_type(D.negate(D.seconds(1)), Duration)

# == is_duration narrows an unknown value to Duration only ==
u = anything()
if D.is_duration(u):
    assert_type(u, Duration)

# == conversions accept the whole Input subset and return a JS number (float) ==
for i in (D.seconds(1), 100, 1.5, "1 second", some_input()):
    assert_type(D.to_micros(i), float)
    assert_type(D.to_seconds(i), float)
    assert_type(D.to_minutes(i), float)
    assert_type(D.to_hours(i), float)
    assert_type(D.to_days(i), float)
    assert_type(D.to_weeks(i), float)
    assert_type(D.to_hr_time(i), tuple[float, float])

# == the safe forms return Option: nanos as the bigint carrier, a decoded Duration ==
assert_type(D.to_nanos(some_input()), Option[int])
assert_type(D.from_input(some_input()), Option[Duration])
found = D.from_input("1 second")
if found is not None:
    assert_type(found.value, Duration)

# == U3 arithmetic: a JS-number factor (int or float); only divide is Option-typed ==
assert_type(D.times(D.seconds(1), 2), Duration)
assert_type(D.times(D.nanos(1), 1.5), Duration)
assert_type(D.divide(D.seconds(1), 2), Option[Duration])
assert_type(D.divide_unsafe(D.seconds(1), 0.5), Duration)

# == U2 Input forms: a bare int stays millis; Nanos is the bigint carrier; a pair is a tuple or
# a list (its length is a runtime check); a DurationObject's fields are optional and may be None
pair: tuple[float, float] = (1, 500_000_000)
pair_list: list[float] = [1, 500_000_000]
obj: D.DurationObject = {"seconds": 1, "nanoseconds": None}
empty: D.DurationObject = {}
forms: list[Input] = [100, D.Nanos(10), pair, pair_list, obj, empty, (1, 2), [1.5, 2], {"weeks": 1}]
for form in forms:
    assert_type(D.from_input_unsafe(form), Duration)
    assert_type(D.to_millis(form), float)
assert_type(D.from_input_unsafe({"weeks": 1, "milliseconds": 0.5}), Duration)
assert_type(D.from_input_unsafe([1, 2]), Duration)
assert_type(D.from_input(D.Nanos(1)), Option[Duration])
assert_type(D.to_nanos({"days": 1.5}), Option[int])
assert_type(obj.get("seconds"), float | None)

# == U4 match_pair: each callback keeps its own result type, so the channels form a union ==
ms, ns = D.millis(1), D.nanos(1)
assert_type(
    D.match_pair(
        ms,
        ns,
        on_millis=lambda s, t: s < t,
        on_nanos=lambda s, t: str(s - t),
        on_infinity=lambda s, t: (s, t),
    ),
    bool | str | tuple[Duration, Duration],
)
assert_type(
    D.match_pair(
        ms, ns, on_millis=lambda s, t: s, on_nanos=lambda s, t: s, on_infinity=lambda s, t: s
    ),
    float | int | Duration,
)
assert_type(
    D.match_pair(
        ms, ns, on_millis=lambda s, t: 1, on_nanos=lambda s, t: 2, on_infinity=lambda s, t: 3
    ),
    int,
)
assert_type(D.order(ms, ns), Literal[-1, 0, 1])
assert_type(D.equals(ms, ns), bool)

# == U4 comparisons, min/max/clamp/between: Durations only, keyword-only bounds ==
assert_type(D.is_less_than(ms, ns), bool)
assert_type(D.is_less_than_or_equal_to(ms, ns), bool)
assert_type(D.is_greater_than(ms, ns), bool)
assert_type(D.is_greater_than_or_equal_to(ms, ns), bool)
assert_type(D.min(ms, ns), Duration)
assert_type(D.max(ms, D.infinity), Duration)
assert_type(D.clamp(ms, minimum=D.zero, maximum=D.infinity), Duration)
assert_type(D.between(ms, minimum=D.zero, maximum=D.infinity), bool)

# == U5 parts, format_iso, from_iso: float fields, Option results ==
p = D.parts(ms)
assert_type(p, D.Parts)
assert_type(p["days"], float)
p["nanos"] = 1.5
assert_type(D.format(ms), str)
assert_type(D.format_iso(ms), Option[str])
assert_type(D.from_iso("PT1S"), Option[Duration])

# == U6 str and to_json: a discriminated union narrowed by _tag ==
assert_type(str(ms), str)
j = D.to_json(ms)
assert_type(j, D.DurationJson)
if j["_tag"] == "Millis":
    assert_type(j, D.MillisJson)
    assert_type(j["millis"], float)
elif j["_tag"] == "Nanos":
    assert_type(j["nanos"], str)
else:
    assert_type(j, D.InfinityJson | D.NegativeInfinityJson)

# == U7 match unions by arity; Unit is the vendor's exact literals ==
m3 = D.match(ms, on_millis=lambda m: m, on_nanos=lambda n: str(n), on_infinity=lambda: None)
assert_type(m3, float | str | None)
m4 = D.match(
    ms, on_millis=lambda m: m, on_nanos=lambda n: str(n), on_infinity=lambda: None,
    on_negative_infinity=lambda: b"",
)  # fmt: skip
assert_type(m4, float | str | bytes | None)
unit: D.Unit = "nanos"
assert_type(unit, Literal["nanos"])
