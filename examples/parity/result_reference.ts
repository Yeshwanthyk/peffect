// Result reference for PARITY_PLAN P02 prerequisite R1: runs each Result scenario against the pinned
// Effect v4 and prints one JSON document. tests/test_result.py runs the same scenarios on
// peffect.result and compares the rendered result (or thrown message) and the callback calls.
// Source-derived, not an upstream test port.
import { Equal, Option, Result } from "effect"

// A Result as {success: ...} / {failure: ...}, an Option as {some: ...} / "none", recursively;
// null, undefined and NaN as strings so JSON keeps them.
function show(v: unknown): unknown {
  if (Result.isResult(v)) return Result.isSuccess(v) ? { success: show(v.success) } : { failure: show(v.failure) }
  if (Option.isOption(v)) return Option.isSome(v) ? { some: show(v.value) } : "none"
  if (v === null) return "null"
  if (v === undefined) return "undefined"
  if (typeof v === "number" && Number.isNaN(v)) return "NaN"
  if (Array.isArray(v)) return v.map(show)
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

export const scenarios: ReadonlyArray<readonly [string, (calls: Calls) => unknown]> = [
  // constructors keep the payload, including null, on the named channel
  ["succeed_shapes", () => [Result.succeed(1), Result.succeed(null), Result.succeed(Option.none())].map(show)],
  ["fail_shapes", () => [Result.fail("e"), Result.fail(null), Result.fail(Result.succeed(1))].map(show)],
  // guards: only real Results; an Option or a look-alike record is not one
  ["is_result_success", () => Result.isResult(Result.succeed(1))],
  ["is_result_failure", () => Result.isResult(Result.fail("e"))],
  ["is_result_some", () => Result.isResult(Option.some(1))],
  ["is_result_null", () => Result.isResult(null)],
  ["is_result_look_alike", () => Result.isResult({ _tag: "Success", success: 1 })],
  ["is_success_success", () => Result.isSuccess(Result.succeed(1))],
  ["is_success_failure", () => Result.isSuccess(Result.fail(1))],
  ["is_failure_success", () => Result.isFailure(Result.succeed(1))],
  ["is_failure_failure", () => Result.isFailure(Result.fail(1))],
  // getters
  ["get_success_success", () => show(Result.getSuccess(Result.succeed(1)))],
  ["get_success_null", () => show(Result.getSuccess(Result.succeed(null)))],
  ["get_success_failure", () => show(Result.getSuccess(Result.fail("a")))],
  ["get_failure_failure", () => show(Result.getFailure(Result.fail("e")))],
  ["get_failure_null", () => show(Result.getFailure(Result.fail(null)))],
  ["get_failure_success", () => show(Result.getFailure(Result.succeed(1)))],
  // fromOption: onNone runs only when absent; its throw propagates
  ["from_option_none", (c) => show(Result.fromOption(Option.none(), counted(c, "onNone", () => "none")))],
  ["from_option_some", (c) => show(Result.fromOption(Option.some(1), counted(c, "onNone", () => "none")))],
  ["from_option_some_null", (c) => show(Result.fromOption(Option.some(null), counted(c, "onNone", () => "none")))],
  ["from_option_on_none_throws", (c) => Result.fromOption(Option.none(), counted(c, "onNone", boom))],
  // equality: tag and payload
  ["equal_same_success", () => Equal.equals(Result.succeed(1), Result.succeed(1))],
  ["equal_same_failure", () => Equal.equals(Result.fail("e"), Result.fail("e"))],
  ["equal_across_tags", () => Equal.equals(Result.succeed(1), Result.fail(1))],
  ["equal_nested", () => Equal.equals(Result.succeed(Result.fail(1)), Result.succeed(Result.fail(1)))],
  ["equal_different_payload", () => Equal.equals(Result.succeed(1), Result.succeed(2))],
  // Known gaps, recorded so the Python side pins its differing answer next to upstream's.
  ["gap_equal_nan", () => Equal.equals(Result.succeed(NaN), Result.succeed(NaN))],
  ["gap_equal_bool_number", () => Equal.equals(Result.succeed<unknown>(true), Result.succeed<unknown>(1))]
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
