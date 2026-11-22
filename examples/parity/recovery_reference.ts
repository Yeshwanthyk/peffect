// Recovery reference for P01 (docs/PARITY_PLAN.md): runs typed-error recovery on mixed causes
// against the pinned Effect v4 and prints one JSON document. tests/test_recovery_parity.py
// builds the same causes in Python and compares outcome, cause reasons in order, handler calls
// and attempt counts. Source-derived, not an upstream test port.
import { Cause, Effect, Exit } from "effect"

type Tagged = { readonly _tag: "A" | "B" }
const A: Tagged = { _tag: "A" }
const B: Tagged = { _tag: "B" }

// A reason payload as text: a tagged error by tag, Done by its value, anything else as a string.
function label(value: unknown): string {
  if (Cause.isDone(value)) return `Done:${String(value.value)}`
  if (typeof value === "object" && value !== null && "_tag" in value) return String(value._tag)
  return String(value)
}

function reasons(cause: Cause.Cause<unknown>): Array<string> {
  return cause.reasons.map((r) =>
    r._tag === "Fail" ? `Fail(${label(r.error)})` : r._tag === "Die" ? `Die(${label(r.defect)})` : "Interrupt"
  )
}

const fail = (error: unknown) => Cause.makeFailReason(error)
const die = (defect: unknown) => Cause.makeDieReason(defect)
const interrupt = Cause.makeInterruptReason()
const failing = (...rs: Array<Cause.Reason<unknown>>) => Effect.failCause(Cause.fromReasons(rs))

type Run = { readonly effect: Effect.Effect<unknown, unknown>; readonly calls: Array<string>; readonly attempts?: () => number }

function recoverWith(calls: Array<string>) {
  return (e: unknown) => {
    calls.push(label(e))
    return Effect.succeed(`recovered:${label(e)}`)
  }
}

const viaCatch = (rs: Array<Cause.Reason<unknown>>, pipeable: boolean): Run => {
  const calls: Array<string> = []
  const effect = pipeable
    ? failing(...rs).pipe(Effect.catch(recoverWith(calls)))
    : Effect.catch(failing(...rs), recoverWith(calls))
  return { effect, calls }
}

const viaCatchTag = (rs: Array<Cause.Reason<unknown>>): Run => {
  const calls: Array<string> = []
  const source = Effect.failCause(Cause.fromReasons(rs)) as Effect.Effect<never, Tagged>
  return { effect: source.pipe(Effect.catchTag("A", recoverWith(calls))), calls }
}

const viaRetry = (rs: Array<Cause.Reason<unknown>>): Run => {
  let attempts = 0
  const effect = Effect.suspend(() => {
    attempts += 1
    return failing(...rs)
  }).pipe(Effect.retry({ times: 2 }))
  return { effect, calls: [], attempts: () => attempts }
}

const done7 = Cause.Done(7)
export const scenarios: ReadonlyArray<readonly [string, () => Run]> = [
  ["catch_fail_die", () => viaCatch([fail("E1"), die("boom")], false)],
  ["catch_fail_die_pipeable", () => viaCatch([fail("E1"), die("boom")], true)],
  ["catch_done_fail_die", () => viaCatch([fail(done7), fail("E1"), die("boom")], false)],
  ["catch_die_fail", () => viaCatch([die("boom"), fail("E1"), fail("E2")], false)],
  ["catch_die_only", () => viaCatch([die("boom")], false)],
  ["catch_fail_interrupt", () => viaCatch([interrupt, fail("E1")], false)],
  ["catch_pure_interrupt", () => viaCatch([interrupt], false)],
  ["catch_first_of_two", () => viaCatch([fail("E1"), fail("E2")], true)],
  ["catch_done_only", () => viaCatch([fail(done7)], false)],
  ["catch_interrupt_die_fail", () => viaCatch([interrupt, die("boom"), fail("E1")], false)],
  ["tag_match_first", () => viaCatchTag([fail(A), fail(B)])],
  ["tag_no_match_first", () => viaCatchTag([fail(B), fail(A)])],
  ["tag_fail_die", () => viaCatchTag([fail(A), die("boom")])],
  ["tag_fail_interrupt", () => viaCatchTag([interrupt, fail(A)])],
  ["retry_fail_die", () => viaRetry([fail("E1"), die("boom")])],
  ["retry_fail", () => viaRetry([fail("E1")])]
]

const results: Record<string, unknown> = {}
for (const [name, make] of scenarios) {
  const run = make()
  const exit = await Effect.runPromiseExit(run.effect)
  results[name] = {
    outcome: Exit.isSuccess(exit) ? { success: String(exit.value) } : { failure: reasons(exit.cause) },
    calls: run.calls,
    ...(run.attempts === undefined ? {} : { attempts: run.attempts() })
  }
}
console.log(JSON.stringify(results, null, 1))
