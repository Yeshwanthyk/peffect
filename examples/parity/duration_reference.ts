// Duration reference for PARITY_PLAN P02 Duration U1-U7: runs each scenario against the pinned Effect v4
// and prints one JSON document. tests/test_duration_parity.py runs the same scenarios on
// peffect.duration and compares them. Source-derived, not an upstream test port.
//
// Every JS number is shown as its IEEE-754 bit pattern ({f64: hex}), so -0, +0 and NaN are
// compared exactly rather than through decimal text. A bigint is {bigint: decimal}.
import { Duration, Equal, Hash, Option } from "effect"

const bits = new DataView(new ArrayBuffer(8))
const f64 = (x: number) => {
  bits.setFloat64(0, x)
  return { f64: bits.getBigUint64(0).toString(16).padStart(16, "0") }
}

// A Duration as its case and payload, an Option as {some: ...} / "none", recursively.
function show(v: unknown): unknown {
  if (Duration.isDuration(v)) {
    return Duration.match(v, {
      onMillis: (millis) => ({ millis: f64(millis) }),
      onNanos: (nanos) => ({ nanos: nanos.toString() }),
      onInfinity: () => "Infinity",
      onNegativeInfinity: () => "-Infinity"
    })
  }
  if (Option.isOption(v)) return Option.isSome(v) ? { some: show(v.value) } : "none"
  if (typeof v === "number") return f64(v)
  if (typeof v === "bigint") return { bigint: v.toString() }
  if (Array.isArray(v)) return v.map(show)
  return v
}

// One element of a list, or the message it threw, so one throwing case does not hide the rest.
const attempt = (f: () => unknown): unknown => {
  try {
    return show(f())
  } catch (e) {
    return { threw: e instanceof Error ? e.message : String(e) }
  }
}

// Finite and infinite values in each representation: whole millis, fractional millis (stored as
// nanos), nanos past the double range, a negative zero-nanos value and sub-second negatives.
const SAMPLE: ReadonlyArray<Duration.Duration> = [
  Duration.millis(1),
  Duration.millis(-1),
  Duration.millis(1.5),
  Duration.millis(-1.5),
  Duration.zero,
  Duration.nanos(1n),
  Duration.nanos(-1n),
  Duration.nanos(10n ** 400n),
  Duration.nanos(-(10n ** 400n)),
  Duration.millis(2 ** 1023),
  Duration.millis(-(2 ** 1023)),
  Duration.infinity,
  Duration.negativeInfinity,
  Duration.millis(-0.0000004),
  Duration.nanos(-1_500_000_001n),
  Duration.nanos(-1_000_000_000n),
  Duration.millis(1_760_450_000_123)
]

// The Input subset peffect accepts today: Durations, numbers (millis) and strings.
const INPUTS: ReadonlyArray<Duration.Input> = [
  ...SAMPLE,
  100,
  -0.5,
  -0,
  NaN,
  Infinity,
  "1 second",
  "-1.5 nanos",
  "1.5 micros",
  "Infinity",
  "-Infinity",
  "9007199254740993.1 nanos",
  "-0.0000004 millis"
]

// U3 arithmetic: SAMPLE plus a Nanos(0) from fractional millis, rounding ties, nanos around 2**53
// and past the safe-integer range, and the upstream times() pair (5_000_000n nanos vs 5 millis).
const ARITH: ReadonlyArray<Duration.Duration> = [
  ...SAMPLE,
  Duration.millis(1e-9),
  Duration.nanos(3n),
  Duration.nanos(5n),
  Duration.nanos(-5n),
  Duration.nanos(9007199254740993n),
  Duration.nanos(-9007199254740993n),
  Duration.nanos(9007199254740991n),
  Duration.nanos(3002399751580334n),
  Duration.nanos(2n ** 60n + 1n),
  Duration.nanos(5_000_000n),
  Duration.millis(5)
]

// Factors and divisors as JS numbers; the Python side passes ints where these come from Number(bigint).
const FACTORS: ReadonlyArray<number> = [
  2, -2, 3, -3, 1, 0.5, -0.5, 1.5, -1.5, 0.1, 1 / 3, 0, -0, NaN, Infinity, -Infinity, 1e-300, 5e-324, 1e300,
  -1e300, 2 ** 53, Number(2n ** 53n + 1n), Number(10n ** 400n), Number(-(10n ** 400n)), 0.0000003
]

// U2 arrays: valid pairs, every rejected shape, NaN before -Infinity before Infinity, finite
// totals past the double range, integral pairs kept exact, and a double that rounds an integer.
const ARRAYS: ReadonlyArray<unknown> = [
  [500, 123456789], [-500, 123456789], [0, 1.5], [0, -1.5], [0.0000000005, 0.5], [1, 2],
  [true, 1], [1, 2, 3], [1], [], ["1", 2], [null, 1],
  [-0, -0], [-0, -0.4], [NaN, Infinity], [Infinity, NaN], [-Infinity, NaN], [Infinity, -Infinity],
  [-Infinity, Infinity], [1e300, 1], [1e300, -1e300], [-1e300, 1], [1.5, 0],
  [2 ** 53, 1], [9007199254740993, 0], [10_368_000, 123_456_789], [-1, 999_999_999.5]
]

// U2 objects: upstream's own cases, unset fields (missing, null, 0, -0, NaN), NaN kept in the
// micro/nano total by `??`, overflowing and cancelling sums, fractional and exact paths, and an
// addition order that changes the rounded result.
const OBJECTS: ReadonlyArray<Duration.DurationObject> = [
  {}, { hours: 2 }, { weeks: 1 }, { hours: -1 }, { seconds: 1, nanoseconds: 500 },
  { microseconds: 100 }, { microseconds: -1.5 }, { nanoseconds: 1.5 }, { nanoseconds: -1.5 },
  { milliseconds: 0.0000005, nanoseconds: 0.5 }, { days: 1, hours: 2, minutes: 30, seconds: 15 },
  { days: 200, nanoseconds: 1 }, { days: 200_000_000, milliseconds: 1, nanoseconds: 1 },
  { days: 200_000_000, milliseconds: 1 }, { seconds: -Infinity, nanoseconds: 1 },
  { foo: 1 } as Duration.DurationObject, { seconds: NaN }, { seconds: undefined }, { seconds: null as unknown as number },
  { seconds: Infinity, milliseconds: -Infinity }, { weeks: 1e300, days: -1e300 },
  { weeks: 1e308, days: -1e308 }, { seconds: 1e300, nanoseconds: 1 }, { milliseconds: -0 },
  { nanoseconds: -0.4 }, { nanoseconds: -0 }, { seconds: 1.5 }, { seconds: 0.1, milliseconds: 0.2 },
  { milliseconds: 0.1, nanoseconds: 1 }, { days: 2 ** 53 }, { seconds: Infinity, nanoseconds: NaN },
  { microseconds: Infinity, nanoseconds: -Infinity }, { seconds: 1, microseconds: 0 },
  { nanoseconds: NaN }, { microseconds: NaN, nanoseconds: 1 }, { seconds: NaN, nanoseconds: 1 },
  { microseconds: null as unknown as number, nanoseconds: 1 }, { seconds: 1, microseconds: NaN, nanoseconds: 5 }, { microseconds: 1, nanoseconds: NaN },
  { seconds: 1e20, nanoseconds: 1 }, { weeks: 2 ** 53, nanoseconds: 1 }, { seconds: 9007199254740993 },
  { weeks: 135.3, days: 551.2, hours: 104.3, minutes: 39.1, seconds: 73.2, milliseconds: 866.2 },
  { weeks: 1, days: 1, hours: 1, minutes: 1, seconds: 1, milliseconds: 1, microseconds: 1, nanoseconds: 1 }
]

// U4 bounds: equal values in both representations, so a tie shows which object comes back.
const BOUNDS: ReadonlyArray<Duration.Duration> = [
  Duration.millis(1), Duration.nanos(1_000_000n), Duration.millis(5), Duration.nanos(5_000_000n),
  Duration.zero, Duration.nanos(-1n), Duration.infinity, Duration.negativeInfinity
]

// Every ARITH pair; `which` names the argument object a min/max/clamp result is.
const pairs = (f: (a: Duration.Duration, b: Duration.Duration) => unknown) =>
  ARITH.map((a) => ARITH.map((b) => attempt(() => f(a, b))))
const which = (r: Duration.Duration, a: Duration.Duration, b: Duration.Duration) => [show(r), r === a, r === b]
const bounded = (f: (x: Duration.Duration, lo: Duration.Duration, hi: Duration.Duration) => unknown) =>
  ARITH.map((x) => BOUNDS.map((lo) => BOUNDS.map((hi) => attempt(() => f(x, lo, hi)))))

const each = <A>(xs: ReadonlyArray<A>, f: (x: A) => unknown) => xs.map((x) => attempt(() => f(x)))

// U5 parts, format and ISO 8601. ISO adds nanos past Python's 4300-digit int/str limit, a double
// day count, the safe-integer edge and upstream's formatIso cases to ARITH.
const ISO: ReadonlyArray<Duration.Duration> = [
  ...ARITH,
  Duration.nanos(10n ** 5000n),
  Duration.nanos(-(10n ** 5000n)),
  Duration.nanos((7n * 10n ** 4800n + 12345n) * 86_400_000_000_000n),
  Duration.nanos(9007199254740993000000n),
  Duration.weeks(1),
  Duration.hours(26),
  Duration.minutes(90),
  Duration.millis(1500),
  Duration.millis(86_400_001),
  Duration.millis(-93_784_500),
  Duration.millis(-0),
  Duration.minutes(5.325),
  Duration.minutes(3.11125),
  Duration.days(400),
  Duration.millis(0.5),
  Duration.nanos(123_456_789_012_345_678n)
]

// Parts as an array in field order: JSON would drop -0 and print Infinity as null.
const partsOf = (d: Duration.Duration) => {
  const p = Duration.parts(d)
  return [p.days, p.hours, p.minutes, p.seconds, p.millis, p.nanos]
}

// fromIso inputs: upstream's valid and invalid cases, leading zeros, a fraction on a non-last
// component, JS `$` and `\d` at newlines and non-ASCII digits, repeated or doubled parts, the
// millis/nanos choice at the safe-integer edge, and totals past the double and int/str limits.
const ISO_TEXT: ReadonlyArray<string> = [
  "PT0S", "P0D", "-PT0S", "+P1D", "-P1D", "P1W2D", "PT1.5H", "PT1H0.5M", "PT1,5S",
  "PT1.123456789S", "-P1DT2H3M4.5S", "P400D", "PT1.5S", "PT0.000000001S", "PT9007199254740.993S",
  "", "P", "PT", "-P", "P1DT", "P1.5D", "P1.5W", "PT1.5H1M", "PT.5S", "PT1.S", "PT1.1234567891S",
  "P1D1W", "PT1S1M", "P-1D", " P1D", "pt1s", "P1Y", "P1M", "P1MT1H", "-P1M",
  "PT01S", "P00D", "PT1H1.5S", "+PT0S", "PT1.5M1S", "PT1.5H1S", "PT1.5M", "PT0.5H0.5M",
  "P1D\n", "PT1S\n", "\nP1D", "P1D\r", "P\n", "PT\n", "P1D ", "P\u0661D", "PT\uff11S",
  "PT1.\u0665S", "PT\u0661H", "PT\u0661M", "P\u0661W", "+-P1D", "--P1D", "P1D1D", "PT1H1H", "PT1,S", "PT1.5,5S", "PT1.0000000000S",
  "PT9007199254740.991S", "PT9007199254740.992S", "-PT9007199254740.991S", "-PT9007199254740.993S",
  "PT9007199254740.991001S", "P" + "9".repeat(400) + "D", "P" + "9".repeat(5000) + "D",
  "PT" + "1".repeat(30) + ".000000001S"
]

const isoRoundTrip = (d: Duration.Duration) =>
  Option.match(Duration.formatIso(d), { onNone: () => "none", onSome: (s) => show(Duration.fromIso(s)) })

// U6 protocols over ISO plus whole millis at the JS number-text thresholds: the safe-integer edge,
// 1e21 where exponent notation starts, shortest round-trip digits and the largest doubles.
const PROTOCOL: ReadonlyArray<Duration.Duration> = [
  ...ISO,
  ...[
    1e15, 1e16, 2 ** 53, 2 ** 53 + 2, 1e20, 123456789012345680000, 999999999999999900000, 1e21, -1e21,
    1.5e21, 2 ** 70, 1e22, Number.MAX_VALUE, -Number.MAX_VALUE
  ].map(Duration.millis)
]

// toJSON with its number as a bit pattern; every other field is a string. JSON.stringify calls
// toJSON, so jsonWire is what a JSON consumer decodes.
type Json = Record<string, unknown>
const jsonShape = (j: Json) => ("millis" in j ? { ...j, millis: f64(j.millis as number) } : j)
const toJson = (d: Duration.Duration) => (d as unknown as { toJSON(): Json }).toJSON()
const jsonWire = (d: Duration.Duration) => jsonShape(JSON.parse(JSON.stringify(d)))

// Values Equal.equals must tell apart from millis(1) in both directions: a number, its toString,
// null, a lookalike of its value and a lookalike of its toJSON.
const FOREIGN: ReadonlyArray<unknown> = [
  1, "1 millis", null, { value: { _tag: "Millis", millis: 1 } }, { _id: "Duration", _tag: "Millis", millis: 1 }
]

// U7 existing API. UNITS is Duration.Unit in declaration order; CONSTRUCTED are the `days` inputs.
const UNITS: ReadonlyArray<Duration.Unit> = [
  "nano", "nanos", "micro", "micros", "milli", "millis", "second", "seconds",
  "minute", "minutes", "hour", "hours", "day", "days", "week", "weeks"
]
const CONSTRUCTED: ReadonlyArray<number> = [
  1, 1.5, -0.5, NaN, -0, 1e300, -1e300, 1e-12, 2 ** 53, Number(2n ** 53n + 1n), Number(10n ** 400n)
]
const matchBoth = (d: Duration.Duration) => [
  Duration.match(d, { onMillis: (m) => ["millis", m], onNanos: (n) => ["nanos", n], onInfinity: () => "infinity" }),
  Duration.match(d, {
    onMillis: (m) => ["millis", m],
    onNanos: (n) => ["nanos", n],
    onInfinity: () => "infinity",
    onNegativeInfinity: () => "-infinity"
  })
]
// Whether a sum or difference is the module's zero or infinity object. Gap: make builds a fresh
// one for a finite result where peffect returns its shared constant.
const sharedConstants = (a: Duration.Duration, b: Duration.Duration) => {
  const s = Duration.sum(a, b), t = Duration.subtract(a, b)
  return [s === Duration.zero, t === Duration.zero, s === Duration.infinity, t === Duration.negativeInfinity]
}

export const scenarios: ReadonlyArray<readonly [string, () => unknown]> = [
  // constructors: micros takes a bigint count; days and weeks scale a JS number like millis
  ["micros", () => each([1n, -1n, 0n, 10n ** 30n], Duration.micros)],
  // Python ints past the double range or precision arrive as Number(bigint), as in the Python port
  ["days", () =>
    each(
      [1, 1.5, -0.5, NaN, -0, 1e300, -1e300, 1e-12, 2 ** 53, Number(2n ** 53n + 1n), Number(10n ** 400n)],
      Duration.days
    )],
  ["weeks", () => each([1, -2, 1 / 7, 1e300, NaN, -0, Number(-(10n ** 400n))], Duration.weeks)],
  ["weeks_equal_days", () => [Duration.equals(Duration.weeks(1), Duration.days(7)), Duration.equals(Duration.weeks(1), Duration.days(1))]],
  // existing constructors and format, run again through the module that now defines `abs`
  ["old_constructors", () => [
    Duration.nanos(5n), Duration.millis(1.5), Duration.millis(-1.5), Duration.seconds(-0), Duration.minutes(1e300),
    Duration.hours(NaN), Duration.seconds(1.5)
  ].map(show)],
  ["format", () => each(SAMPLE, Duration.format)],
  // guards and sign
  ["is_duration", () => [Duration.millis(1), Duration.infinity, 100, "1 second", null, { value: { _tag: "Millis", millis: 1 } }].map(Duration.isDuration)],
  ["is_positive", () => each(SAMPLE, Duration.isPositive)],
  ["is_negative", () => each(SAMPLE, Duration.isNegative)],
  ["abs", () => each(SAMPLE, Duration.abs)],
  ["negate", () => each(SAMPLE, Duration.negate)],
  ["negate_negate", () => each(SAMPLE, (d) => Duration.negate(Duration.negate(d)))],
  // abs keeps a non-negative value and negate a zero value as the same object
  ["abs_identity", () => SAMPLE.map((d) => Duration.abs(d) === d)],
  ["negate_identity", () => SAMPLE.map((d) => Duration.negate(d) === d)],
  // conversions over Durations, numbers and strings; an invalid input throws
  ["to_micros", () => each(INPUTS, Duration.toMicros)],
  ["to_millis", () => each(INPUTS, Duration.toMillis)],
  ["to_seconds", () => each(INPUTS, Duration.toSeconds)],
  ["to_minutes", () => each(INPUTS, Duration.toMinutes)],
  ["to_hours", () => each(INPUTS, Duration.toHours)],
  ["to_days", () => each(INPUTS, Duration.toDays)],
  ["to_weeks", () => each(INPUTS, Duration.toWeeks)],
  ["to_hr_time", () => each(INPUTS, Duration.toHrTime)],
  ["to_nanos_unsafe", () => each(INPUTS, Duration.toNanosUnsafe)],
  ["to_nanos", () => each(INPUTS, Duration.toNanos)],
  ["invalid_input_throws", () =>
    [Duration.toMicros, Duration.toSeconds, Duration.toMinutes, Duration.toHours, Duration.toDays, Duration.toWeeks, Duration.toHrTime]
      .map((f) => attempt(() => f("abc" as Duration.Input)))],
  ["to_nanos_invalid", () => show(Duration.toNanos("1 fortnight" as Duration.Input))],
  // fromInput: Some for every accepted input, none for an invalid one; a Duration comes back as is
  ["from_input", () => each(INPUTS, Duration.fromInput)],
  ["from_input_invalid", () =>
    ["abc", "1 fortnight", "1second", "", true, null].map((x) => show(Duration.fromInput(x as Duration.Input)))],
  ["from_input_identity", () => SAMPLE.map((d) => Option.getOrThrow(Duration.fromInput(d)) === d)],
  // U3 arithmetic: every ARITH duration against every factor
  ["times", () => ARITH.map((d) => each(FACTORS, (f) => Duration.times(d, f)))],
  ["divide", () => ARITH.map((d) => each(FACTORS, (f) => Duration.divide(d, f)))],
  ["divide_unsafe", () => ARITH.map((d) => each(FACTORS, (f) => Duration.divideUnsafe(d, f)))],
  // which results are the input object or the module constants. Gap: make builds a fresh zero or
  // infinity where peffect returns its shared constant.
  ["gap_arith_identity", () =>
    ARITH.map((d) => [
      Duration.times(d, 1) === d,
      Duration.divideUnsafe(d, 1) === d,
      Duration.divideUnsafe(d, NaN) === Duration.zero,
      Duration.times(d, NaN) === Duration.zero,
      Duration.times(d, 2) === Duration.infinity
    ])],
  // U2 Input forms. Arrays run twice: Python mirrors them as tuples, then as lists.
  ["from_input_tuple", () => show(Duration.fromInput([500, 123456789]))],
  ["from_input_object", () => show(Duration.fromInput({ seconds: 1 }))],
  ["from_input_array", () => each(ARRAYS, (a) => Duration.fromInputUnsafe(a as Duration.Input))],
  ["from_input_list", () => each(ARRAYS, (a) => Duration.fromInputUnsafe(a as Duration.Input))],
  ["from_input_duration_object", () => each(OBJECTS, Duration.fromInputUnsafe)],
  ["from_input_bigint", () => each([10n, 0n, -0n, -5n, 10n ** 400n], Duration.fromInputUnsafe)],
  ["input_conversions", () => [
    Duration.toMillis([1, 500_000_000]),
    Duration.toMillis({ seconds: 1 }),
    Duration.toNanosUnsafe(5n),
    Duration.toHrTime({ seconds: 1.5, nanoseconds: 1 }),
    Duration.toSeconds([2, 0]),
    Duration.toNanos({ weeks: 1 })
  ].map(show)],
  // Adaptations: upstream coerces these JS values, peffect rejects them.
  ["gap_object_bool_field", () => show(Duration.fromInput({ seconds: true } as unknown as Duration.Input))],
  ["gap_object_string_field", () => show(Duration.fromInput({ seconds: "1" } as unknown as Duration.Input))],
  ["gap_object_non_dict", () => show(Duration.fromInput(new Map([["seconds", 1]]) as unknown as Duration.Input))],
  ["gap_array_message_float", () => attempt(() => Duration.fromInputUnsafe([1.0, 2, 3] as unknown as Duration.Input))],
  // U4 ordering over every ARITH pair. match_pair reports its callback, payloads, and whether
  // on_infinity received the argument objects themselves.
  ["match_pair", () =>
    pairs((a, b) =>
      Duration.matchPair(a, b, {
        onMillis: (s, t) => ["millis", s, t],
        onNanos: (s, t) => ["nanos", s, t],
        onInfinity: (s, t) => ["infinity", s === a, t === b]
      })
    )],
  ["order", () => pairs(Duration.Order)],
  ["equals_grid", () => pairs(Duration.Equivalence)],
  ["is_less_than", () => pairs(Duration.isLessThan)],
  ["is_less_than_or_equal_to", () => pairs(Duration.isLessThanOrEqualTo)],
  ["is_greater_than", () => pairs(Duration.isGreaterThan)],
  ["is_greater_than_or_equal_to", () => pairs(Duration.isGreaterThanOrEqualTo)],
  ["min", () => pairs((a, b) => which(Duration.min(a, b), a, b))],
  ["max", () => pairs((a, b) => which(Duration.max(a, b), a, b))],
  ["clamp", () =>
    bounded((x, lo, hi) => {
      const r = Duration.clamp(x, { minimum: lo, maximum: hi })
      return [show(r), r === x, r === lo, r === hi]
    })],
  ["between", () => bounded((x, lo, hi) => Duration.between(x, { minimum: lo, maximum: hi }))],
  // U5
  ["parts", () => each(ISO, partsOf)],
  ["parts_fresh", () => {
    const a = Duration.parts(Duration.millis(1)), b = Duration.parts(Duration.millis(1))
    a.millis = 7
    return [a === b, show(Duration.parts(Duration.millis(1)).millis)]
  }],
  ["format_parts", () => each(ISO, Duration.format)],
  ["format_iso", () => each(ISO, Duration.formatIso)],
  ["from_iso", () => each(ISO_TEXT, Duration.fromIso)],
  ["iso_round_trip", () => each(ISO, isoRoundTrip)],
  // U6 toString (String and a template string), toJSON, the JSON wire form and Equal.equals
  ["to_string", () => each(PROTOCOL, (d) => [String(d), `${d}`])],
  ["to_json", () => each(PROTOCOL, (d) => jsonShape(toJson(d)))],
  ["json_wire", () => each(PROTOCOL, jsonWire)],
  ["to_json_fresh", () => {
    const d = Duration.millis(1), a = toJson(d)
    a.millis = 7
    return [a === toJson(d), jsonShape(toJson(d))]
  }],
  ["equal_grid", () => PROTOCOL.map((a) => PROTOCOL.map((b) => Equal.equals(a, b)))],
  ["equal_foreign", () => FOREIGN.map((x) => [Equal.equals(Duration.millis(1), x), Equal.equals(x, Duration.millis(1))])],
  // U7 differentials for existing functions: predicates, match with and without the
  // negative-infinity callback, sum and subtract over every ARITH pair, constructors and units
  ["is_finite", () => each(ARITH, Duration.isFinite)],
  ["is_zero", () => each(ARITH, Duration.isZero)],
  ["match", () => each(ARITH, matchBoth)],
  ["sum", () => pairs(Duration.sum)],
  ["subtract", () => pairs(Duration.subtract)],
  ["gap_sum_subtract_identity", () => pairs(sharedConstants)],
  ["constructors", () => [Duration.millis, Duration.seconds, Duration.minutes, Duration.hours].map((f) => each(CONSTRUCTED, f))],
  ["nanos", () => each([1n, -1n, 0n, -0n, 10n ** 400n, -(10n ** 400n)], Duration.nanos)],
  ["unit_strings", () => UNITS.map((u) => [show(Duration.fromInput(`1 ${u}`)), show(Duration.fromInput(`-1.5 ${u}`))])]
]

const results: Record<string, unknown> = {}
for (const [name, run] of scenarios) {
  try {
    results[name] = { result: run() }
  } catch (e) {
    results[name] = { threw: e instanceof Error ? e.message : String(e) }
  }
}
console.log(JSON.stringify(results, null, 1))
