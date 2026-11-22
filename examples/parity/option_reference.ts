// Option reference for P02 slices S1, S2a and S2d (docs/PARITY_PLAN.md): runs each Option scenario against the
// pinned Effect v4 and prints one JSON document. tests/test_option.py runs the same scenarios on
// peffect.option and compares the rendered result (or thrown message) and the callback calls.
// Source-derived, not an upstream test port.
import { Equal, Option, Result } from "effect"

// An Option as {some: ...} / "none", a Result as {success: ...} / {failure: ...}, recursively; null, undefined and NaN as strings so JSON keeps them;
// a plain object as {record: [[key, value], ...]} so key order survives canonical JSON.
function show(v: unknown): unknown {
  if (Result.isResult(v)) return Result.isSuccess(v) ? { success: show(v.success) } : { failure: show(v.failure) }
  if (Option.isOption(v)) return Option.isSome(v) ? { some: show(v.value) } : "none"
  if (v === null) return "null"
  if (v === undefined) return "undefined"
  if (typeof v === "number" && Number.isNaN(v)) return "NaN"
  if (Array.isArray(v)) return v.map(show)
  if (typeof v === "object") return { record: Object.entries(v).map(([k, x]) => [k, show(x)]) }
  return v
}

type Calls = Array<string>
const counted = <A extends ReadonlyArray<unknown>, B>(calls: Calls, label: string, f: (...a: A) => B) =>
(...a: A): B => {
  calls.push(label)
  return f(...a)
}
const boom = (): never => {
  throw new Error("boom")
}

const { none, some } = Option
const isZero = (n: number) => n === 0
const add = (a: number, b: number) => a + b

// Iteration probes. A generator logs each pull and its finally; `after` pulls once more, then
// closes, so it shows whether the function left the generator suspended or finished it.
function* tracked<T>(calls: Calls, items: ReadonlyArray<T>): Generator<T> {
  try {
    for (let i = 0; i < items.length; i++) {
      calls.push(`pull:${i}`)
      yield items[i]
    }
  } finally {
    calls.push("finally")
  }
}
function* closeBoom<T>(calls: Calls, items: ReadonlyArray<T>): Generator<T> {
  try {
    for (const x of items) {
      calls.push("pull")
      yield x
    }
  } finally {
    calls.push("finally")
    throw new Error("close boom")
  }
}
const after = (g: Generator<unknown>): unknown => {
  const r = g.next()
  g.return(undefined)
  return r.done ? "done" : show(r.value)
}
// A non-generator iterator: logs next() and return(); next() throws at index `throwAt`.
const manual = <T>(calls: Calls, items: ReadonlyArray<T>, throwAt = -1): Iterable<T> => {
  let i = 0
  const it: IterableIterator<T> = {
    [Symbol.iterator]: () => it,
    next: () => {
      calls.push("next")
      if (i === throwAt) throw new Error("next boom")
      return i < items.length ? { done: false, value: items[i++] as T } : { done: true, value: undefined }
    },
    return: () => {
      calls.push("return")
      return { done: true, value: undefined }
    }
  }
  return it
}
const attempt = (run: () => unknown): unknown => {
  try {
    return { value: run() }
  } catch (e) {
    return { threw: e instanceof Error ? e.message : String(e) }
  }
}
const half = (n: number) => (n % 2 === 0 ? some(n / 2) : none<number>())
const parse = (s: string) => (s === "" ? none<number>() : some(s.length))

export const scenarios: ReadonlyArray<readonly [string, (calls: Calls) => unknown]> = [
  // guards and constructors
  ["is_some_none", () => Option.isSome(none())],
  ["is_some_null", () => Option.isSome(some(null))],
  ["is_none_none", () => Option.isNone(none())],
  ["is_none_false", () => Option.isNone(some(false))],
  ["is_option_some", () => Option.isOption(some(0))],
  ["from_nullish_null", () => show(Option.fromNullishOr(null))],
  ["from_nullish_zero", () => show(Option.fromNullishOr(0))],
  ["from_nullish_empty", () => show(Option.fromNullishOr(""))],
  ["from_nullish_false", () => show(Option.fromNullishOr(false))],
  ["from_nullish_nan", () => show(Option.fromNullishOr(NaN))],
  // nesting whose type names each layer stays distinct
  ["nested_shapes", () => [none(), some(none()), some(some(none())), some(some(some(1)))].map(show)],
  [
    "nested_pairwise_equal",
    () => {
      const xs = [none(), some(none()), some(some(none()))]
      return xs.map((x) => xs.map((y) => Equal.equals(x, y)))
    }
  ],
  // eliminators
  ["match_none", (c) => Option.match(none(), { onNone: counted(c, "onNone", () => "n"), onSome: counted(c, "onSome", (a) => a) })],
  ["match_some_null", (c) => show(Option.match(some(null), { onNone: counted(c, "onNone", () => "n"), onSome: counted(c, "onSome", (a) => a) }))],
  ["match_throws", (c) => Option.match(some(1), { onNone: counted(c, "onNone", () => 0), onSome: counted(c, "onSome", boom) })],
  ["get_or_else_none", (c) => Option.getOrElse(none(), counted(c, "onNone", () => 7))],
  ["get_or_else_zero", (c) => Option.getOrElse(some(0), counted(c, "onNone", () => 7))],
  ["get_or_else_null", (c) => show(Option.getOrElse(some(null), counted(c, "onNone", () => 7)))],
  ["get_or_else_throws", (c) => Option.getOrElse(none(), counted(c, "onNone", boom))],
  ["get_or_throw_none", () => Option.getOrThrow(none())],
  ["get_or_throw_false", () => Option.getOrThrow(some(false))],
  ["get_or_throw_with_none", (c) => Option.getOrThrowWith(none(), counted(c, "onNone", () => new Error("custom")))],
  ["get_or_throw_with_zero", (c) => Option.getOrThrowWith(some(0), counted(c, "onNone", () => new Error("custom")))],
  ["to_array_none", () => show(Option.toArray(none()))],
  ["to_array_null", () => show(Option.toArray(some(null)))],
  ["contains_equal", () => Option.contains(some(1), 1)],
  ["contains_other", () => Option.contains(some(1), 2)],
  ["contains_none", () => Option.contains(none<number>(), 1)],
  ["contains_array", () => Option.contains(some([1, 2]), [1, 2])],
  ["exists_none", (c) => Option.exists(none<number>(), counted(c, "p", isZero))],
  ["exists_zero", (c) => Option.exists(some(0), counted(c, "p", isZero))],
  ["exists_one", (c) => Option.exists(some(1), counted(c, "p", isZero))],
  // transformations
  ["map_none", (c) => show(Option.map(none<number>(), counted(c, "f", (n) => n + 1)))],
  ["map_some", (c) => show(Option.map(some(1), counted(c, "f", (n) => n + 1)))],
  ["map_to_null", (c) => show(Option.map(some(1), counted(c, "f", () => null)))],
  ["map_throws", (c) => show(Option.map(some(1), counted(c, "f", boom)))],
  ["flat_map_none", (c) => show(Option.flatMap(none<number>(), counted(c, "f", (n) => some(n))))],
  ["flat_map_to_none", (c) => show(Option.flatMap(some(1), counted(c, "f", () => none())))],
  ["flat_map_to_null", (c) => show(Option.flatMap(some(1), counted(c, "f", () => some(null))))],
  ["flatten_none", () => show(Option.flatten(none()))],
  ["flatten_some_none", () => show(Option.flatten(some(none())))],
  ["flatten_some_some_null", () => show(Option.flatten(some(some(null))))],
  ["flatten_three_layers", () => show(Option.flatten(some(some(none()))))],
  ["filter_keep_zero", (c) => show(Option.filter(some(0), counted(c, "p", isZero)))],
  ["filter_drop", (c) => show(Option.filter(some(1), counted(c, "p", isZero)))],
  ["filter_none", (c) => show(Option.filter(none<number>(), counted(c, "p", isZero)))],
  ["filter_keep_null", (c) => show(Option.filter(some(null), counted(c, "p", () => true)))],
  ["or_else_none", (c) => show(Option.orElse(none(), counted(c, "that", () => some(2))))],
  ["or_else_none_to_none", (c) => show(Option.orElse(none(), counted(c, "that", () => none())))],
  ["or_else_some", (c) => show(Option.orElse(some(0), counted(c, "that", () => some(2))))],
  ["or_else_some_none", (c) => show(Option.orElseSome(none(), counted(c, "onNone", () => null)))],
  ["or_else_some_some", (c) => show(Option.orElseSome(some(false), counted(c, "onNone", () => null)))],
  ["zip_right_both", () => show(Option.zipRight(some(1), some(2)))],
  ["zip_right_self_none", () => show(Option.zipRight(none(), some(2)))],
  ["zip_right_that_none", () => show(Option.zipRight(some(1), none()))],
  ["zip_left_both", () => show(Option.zipLeft(some(1), some(2)))],
  ["zip_left_self_none", () => show(Option.zipLeft(none(), some(2)))],
  ["zip_left_that_none", () => show(Option.zipLeft(some(1), none()))],
  ["zip_with_both", (c) => show(Option.zipWith(some(1), some(2), counted(c, "f", (a: number, b: number) => a + b)))],
  ["zip_with_self_none", (c) => show(Option.zipWith(none<number>(), some(2), counted(c, "f", (a: number, b: number) => a + b)))],
  ["zip_with_that_none", (c) => show(Option.zipWith(some(1), none<number>(), counted(c, "f", (a: number, b: number) => a + b)))],
  ["lift_predicate_keep", (c) => show(Option.liftPredicate(0, counted(c, "p", isZero)))],
  ["lift_predicate_drop", (c) => show(Option.liftPredicate(1, counted(c, "p", isZero)))],
  ["lift_predicate_null", (c) => show(Option.liftPredicate(null, counted(c, "p", () => true)))],
  // S2a iteration: pull counts and whether the iterator is closed (upstream for-of return()).
  ["from_iterable_empty", () => show(Option.fromIterable([]))],
  ["from_iterable_first_null", () => show(Option.fromIterable([null, 1]))],
  ["from_iterable_gen", (c) => {
    const g = tracked(c, [1, 2, 3])
    return [show(Option.fromIterable(g)), after(g)]
  }],
  ["from_iterable_manual", (c) => show(Option.fromIterable(manual(c, [1, 2])))],
  ["from_iterable_close_throws", (c) => {
    const g = closeBoom(c, [1, 2])
    return [attempt(() => Option.fromIterable(g)), after(g)]
  }],
  ["first_some_of_empty", () => show(Option.firstSomeOf([]))],
  ["first_some_of_all_none", () => show(Option.firstSomeOf([none(), none()]))],
  ["first_some_of_gen", (c) => {
    const g = tracked(c, [none(), some(0), some(1)])
    return [show(Option.firstSomeOf(g)), after(g)]
  }],
  ["first_some_of_identity", () => {
    const s = some(1)
    return Option.firstSomeOf([none(), s]) === s
  }],
  ["first_some_of_manual", (c) => show(Option.firstSomeOf(manual(c, [none(), some(1), some(2)])))],
  ["first_some_of_next_throws", (c) => Option.firstSomeOf(manual(c, [none(), none()], 1))],
  ["product_many_all", () => show(Option.productMany(some<number | null>(1), [some(2), some(null)]))],
  ["product_many_empty", () => show(Option.productMany(some(1), []))],
  ["product_many_self_none_gen", (c) => {
    const g = tracked(c, [some(1)])
    return [show(Option.productMany(none<number>(), g)), after(g)]
  }],
  ["product_many_stop_gen", (c) => {
    const g = tracked(c, [some(2), none(), some(3)])
    return [show(Option.productMany(some(1), g)), after(g)]
  }],
  ["product_many_drain_manual", (c) => show(Option.productMany(some(1), manual(c, [some(2)])))],
  ["all_array", () => show(Option.all([some(1), some(null)]))],
  ["all_array_none", () => show(Option.all([some(1), none()]))],
  ["all_empty_array", () => show(Option.all([]))],
  ["all_gen_stop", (c) => {
    const g = tracked(c, [some(1), none(), some(2)])
    return [show(Option.all(g)), after(g)]
  }],
  ["all_gen_drain", (c) => {
    const g = tracked(c, [some(1), some(2)])
    return [show(Option.all(g)), after(g)]
  }],
  ["all_manual_next_throws", (c) => Option.all(manual(c, [some(1), some(2)], 1))],
  ["all_record", () => show(Option.all({ b: some(1), a: some(null) }))],
  ["all_record_none", () => show(Option.all({ b: some(1), a: none() }))],
  ["all_empty_record", () => show(Option.all({}))],
  ["reduce_compact", (c) => Option.reduceCompact([some(1), none(), some(2)], 10, counted(c, "f", add))],
  ["reduce_compact_empty", (c) => Option.reduceCompact([], 10, counted(c, "f", add))],
  ["reduce_compact_gen_drains", (c) => {
    const g = tracked(c, [some(1), none()])
    return [Option.reduceCompact(g, 0, counted(c, "f", add)), after(g)]
  }],
  ["reduce_compact_f_throws_gen", (c) => {
    const g = tracked(c, [some(1), some(2)])
    return [attempt(() => Option.reduceCompact(g, 0, counted(c, "f", boom))), after(g)]
  }],
  ["reduce_compact_f_and_close_throw", (c) => {
    const g = closeBoom(c, [some(1), some(2)])
    return [attempt(() => Option.reduceCompact(g, 0, counted(c, "f", boom))), after(g)]
  }],
  ["reduce_compact_manual_drain", (c) => Option.reduceCompact(manual(c, [some(1), none()]), 0, add)],
  ["reduce_compact_manual_f_throws", (c) => attempt(() => Option.reduceCompact(manual(c, [some(1)]), 0, boom))],
  // S2a pairing and sequencing
  ["product_both", () => show(Option.product(some(null), some(1)))],
  ["product_self_none", () => show(Option.product(none(), some(1)))],
  ["product_that_none", () => show(Option.product(some(1), none()))],
  ["tap_some", (c) => show(Option.tap(some(1), counted(c, "f", () => some("x"))))],
  ["tap_f_none", (c) => show(Option.tap(some(1), counted(c, "f", () => none())))],
  ["tap_self_none", (c) => show(Option.tap(none<number>(), counted(c, "f", () => some("x"))))],
  ["tap_fresh", () => {
    const s = some(1)
    return Option.tap(s, () => some(0)) === s
  }],
  ["as_some", () => show(Option.as(some(1), "b"))],
  ["as_none", () => show(Option.as(none(), "b"))],
  ["as_null", () => show(Option.as(some(1), null))],
  ["as_void_some", () => show(Option.map(Option.asVoid(some(1)), (v) => v === undefined))],
  ["as_void_none", () => show(Option.asVoid(none()))],
  ["void_value", () => show(Option.map(Option.void, (v) => v === undefined))],
  ["and_then_fn_option", (c) => show(Option.andThen(some(1), counted(c, "f", (n: number) => some(n + 1))))],
  ["and_then_fn_value", (c) => show(Option.andThen(some(1), counted(c, "f", (n: number) => n + 1)))],
  ["and_then_fn_none", (c) => show(Option.andThen(some(1), counted(c, "f", () => none())))],
  ["and_then_option_value", () => show(Option.andThen(some(1), some("x")))],
  ["and_then_option_none", () => show(Option.andThen(some(1), none()))],
  ["and_then_plain_value", () => show(Option.andThen(some(1), "x"))],
  ["and_then_self_none", (c) => show(Option.andThen(none<number>(), counted(c, "f", (n: number) => n)))],
  ["and_then_identity", () => {
    const t = some(2)
    return [Option.andThen(some(1), () => t) === t, Option.andThen(some(1), t) === t]
  }],
  ["compose_k_both", (c) => show(Option.composeK(counted(c, "afb", parse), counted(c, "bfc", half))("ab"))],
  ["compose_k_first_none", (c) => show(Option.composeK(counted(c, "afb", parse), counted(c, "bfc", half))(""))],
  ["compose_k_second_none", (c) => show(Option.composeK(counted(c, "afb", parse), counted(c, "bfc", half))("a"))],
  ["lift2_both", (c) => show(Option.lift2(counted(c, "f", add))(some(1), some(2)))],
  ["lift2_none", (c) => show(Option.lift2(counted(c, "f", add))(none(), some(2)))],
  // S2a lifting
  ["lift_nullish_or_value", (c) => show(Option.liftNullishOr(counted(c, "f", add))(1, 2))],
  ["lift_nullish_or_null", (c) => show(Option.liftNullishOr(counted(c, "f", () => null))())],
  ["lift_nullish_or_zero", () => show(Option.liftNullishOr(() => 0)())],
  ["lift_throwable_ok", (c) => show(Option.liftThrowable(counted(c, "f", (n: number) => n * 2))(2))],
  ["lift_throwable_throws", (c) => show(Option.liftThrowable(counted(c, "f", boom))())],
  ["lift_throwable_null", () => show(Option.liftThrowable(() => null)())],
  ["flat_map_nullish_or_null", (c) => show(Option.flatMapNullishOr(some(1), counted(c, "f", () => null)))],
  ["flat_map_nullish_or_zero", (c) => show(Option.flatMapNullishOr(some(1), counted(c, "f", () => 0)))],
  ["flat_map_nullish_or_none", (c) => show(Option.flatMapNullishOr(none<number>(), counted(c, "f", () => 0)))],
  ["to_refinement", (c) => {
    const positive = Option.toRefinement(counted(c, "f", (n: number) => (n > 0 ? some(n) : none<number>())))
    return [positive(1), positive(0)]
  }],
  ["contains_with_match", (c) => Option.containsWith(counted(c, "eq", (a: number, b: number) => a % 2 === b % 2))(some(1), 3)],
  ["contains_with_other", (c) => Option.containsWith(counted(c, "eq", (a: number, b: number) => a % 2 === b % 2))(some(1), 2)],
  ["contains_with_none", (c) => Option.containsWith(counted(c, "eq", (a: number, b: number) => a === b))(none(), 1)],
  // S2d Result-dependent: orElseResult reverses the channels; callbacks run only when needed
  ["get_success_success", () => show(Option.getSuccess(Result.succeed(1)))],
  ["get_success_null", () => show(Option.getSuccess(Result.succeed(null)))],
  ["get_success_failure", () => show(Option.getSuccess(Result.fail("a")))],
  ["get_failure_failure", () => show(Option.getFailure(Result.fail("a")))],
  ["get_failure_success", () => show(Option.getFailure(Result.succeed(1)))],
  ["or_else_result_some", (c) => show(Option.orElseResult(some(1), counted(c, "that", () => some(2))))],
  ["or_else_result_some_null", (c) => show(Option.orElseResult(some(null), counted(c, "that", () => some(2))))],
  ["or_else_result_some_that_throws", (c) => show(Option.orElseResult(some(1), counted(c, "that", boom)))],
  ["or_else_result_none_some", (c) => show(Option.orElseResult(none<number>(), counted(c, "that", () => some(2))))],
  ["or_else_result_none_null", (c) => show(Option.orElseResult(none<number>(), counted(c, "that", () => some(null))))],
  ["or_else_result_none_none", (c) => show(Option.orElseResult(none<number>(), counted(c, "that", () => none<number>())))],
  ["or_else_result_that_throws", (c) => show(Option.orElseResult(none<number>(), counted(c, "that", boom)))],
  ["partition_map_none", (c) => show(Option.partitionMap(none<number>(), counted(c, "f", (n: number) => Result.succeed(n))))],
  ["partition_map_success", (c) => show(Option.partitionMap(some(1), counted(c, "f", (n: number) => Result.succeed(n * 2))))],
  ["partition_map_failure", (c) => show(Option.partitionMap(some(1), counted(c, "f", (n: number) => Result.fail(`e${n}`))))],
  ["partition_map_success_null", (c) => show(Option.partitionMap(some(1), counted(c, "f", () => Result.succeed(null))))],
  ["partition_map_failure_null", (c) => show(Option.partitionMap(some(1), counted(c, "f", () => Result.fail(null))))],
  ["partition_map_throws", (c) => show(Option.partitionMap(some(1), counted(c, "f", boom)))],
  ["filter_map_none", (c) => show(Option.filterMap(none<number>(), counted(c, "f", (n: number) => Result.succeed(n))))],
  ["filter_map_success", (c) => show(Option.filterMap(some(2), counted(c, "f", (n: number) => Result.succeed(`Even: ${n}`))))],
  ["filter_map_success_null", (c) => show(Option.filterMap(some(2), counted(c, "f", () => Result.succeed(null))))],
  ["filter_map_failure", (c) => show(Option.filterMap(some(3), counted(c, "f", (n: number) => Result.fail(n))))],
  ["filter_map_throws", (c) => show(Option.filterMap(some(1), counted(c, "f", boom)))],
  // Known gaps, recorded so the Python side pins its differing answer next to upstream's.
  ["gap_null_vs_inner_none", () => Equal.equals(some(null), some(none()))],
  ["gap_is_option_null", () => Option.isOption(null)],
  ["gap_contains_nan", () => Option.contains(some(NaN), NaN)],
  ["gap_contains_bool_number", () => Option.contains(some<unknown>(true), 1)],
  ["gap_and_then_null", () => show(Option.andThen(some(1), () => null))]
]

const results: Record<string, unknown> = {}
for (const [name, run] of scenarios) {
  const calls: Calls = []
  try {
    results[name] = { result: run(calls), calls }
  } catch (e) {
    results[name] = { threw: e instanceof Error ? e.message : String(e), calls }
  }
}
console.log(JSON.stringify(results, null, 1))
