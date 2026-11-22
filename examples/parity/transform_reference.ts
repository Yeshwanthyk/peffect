// Transform/match reference for P03 S1 (docs/PARITY_PLAN.md): runs value/error transforms and
// matching on mixed causes against the pinned Effect v4 and prints one JSON document.
// tests/test_transform_parity.py builds the same causes in Python and compares outcome, cause
// reasons in order, and which handlers ran with what. Source-derived, not an upstream test port.
import { Cause, Effect, Exit } from "effect"

// A payload as text: Done by its value, a thrown Error as raised:<message>, void as "void".
function label(value: unknown): string {
  if (value === undefined) return "void"
  if (Cause.isDone(value)) return `Done:${String(value.value)}`
  if (value instanceof Error) return `raised:${value.message}`
  return String(value)
}

function reasons(cause: Cause.Cause<unknown>): Array<string> {
  return cause.reasons.map((r) =>
    r._tag === "Fail" ? `Fail(${label(r.error)})` : r._tag === "Die" ? `Die(${label(r.defect)})` : "Interrupt"
  )
}

type R = Cause.Reason<unknown>
const fail = (error: unknown): R => Cause.makeFailReason(error)
const die = (defect: unknown): R => Cause.makeDieReason(defect)
const interrupt: R = Cause.makeInterruptReason()
const done7 = fail(Cause.Done(7))
const source = (rs: Array<R> | "ok"): Effect.Effect<unknown, unknown> =>
  rs === "ok" ? Effect.succeed("v") : Effect.failCause(Cause.fromReasons(rs))
const raise = (): never => {
  throw new Error("raised")
}

type Run = { readonly effect: Effect.Effect<unknown, unknown>; readonly calls: Array<string> }
type Scenario = (calls: Array<string>) => Effect.Effect<unknown, unknown>

const note = (calls: Array<string>, arm: string) => (x: unknown) => {
  calls.push(`${arm}:${Cause.isCause(x) ? reasons(x).join("+") : label(x)}`)
}

const mapError = (rs: Array<R> | "ok"): Scenario => (calls) =>
  source(rs).pipe(Effect.mapError((e) => {
    note(calls, "f")(e)
    return `m(${label(e)})`
  }))

const mapBoth = (rs: Array<R> | "ok", successRaises = false): Scenario => (calls) =>
  source(rs).pipe(Effect.mapBoth({
    onFailure: (e) => {
      note(calls, "failure")(e)
      return `m(${label(e)})`
    },
    onSuccess: (a) => {
      note(calls, "success")(a)
      return successRaises ? raise() : `s(${label(a)})`
    }
  }))

const tapError = (rs: Array<R> | "ok", tapFails = false): Scenario => (calls) =>
  source(rs).pipe(Effect.tapError((e) => {
    note(calls, "tap")(e)
    return tapFails ? Effect.fail("T") : Effect.void
  }))

const tapCause = (rs: Array<R> | "ok", tapFails = false): Scenario => (calls) =>
  source(rs).pipe(Effect.tapCause((c) => {
    note(calls, "tap")(c)
    return tapFails ? Effect.fail("T") : Effect.void
  }))

const match = (rs: Array<R> | "ok", raises: "none" | "success" | "failure" = "none"): Scenario => (calls) =>
  source(rs).pipe(Effect.match({
    onFailure: (e) => {
      note(calls, "failure")(e)
      return raises === "failure" ? raise() : `f(${label(e)})`
    },
    onSuccess: (a) => {
      note(calls, "success")(a)
      return raises === "success" ? raise() : `s(${label(a)})`
    }
  }))

const matchCause = (rs: Array<R> | "ok", raises: "none" | "success" | "failure" = "none"): Scenario => (calls) =>
  source(rs).pipe(Effect.matchCause({
    onFailure: (c) => {
      note(calls, "failure")(c)
      return raises === "failure" ? raise() : `f(${reasons(c).join("+")})`
    },
    onSuccess: (a) => {
      note(calls, "success")(a)
      return raises === "success" ? raise() : `s(${label(a)})`
    }
  }))

// Each arm fails with its own typed error (E3 from success, E2 from failure) or raises.
type ArmOutcome = "succeed" | "fail" | "raise"
const arm = (outcome: ArmOutcome, value: string, error: string) =>
  outcome === "succeed" ? Effect.succeed(value) : outcome === "fail" ? Effect.fail(error) : raise()

const matchEffect = (rs: Array<R> | "ok", onS: ArmOutcome = "succeed", onF: ArmOutcome = "succeed"): Scenario =>
(calls) =>
  source(rs).pipe(Effect.matchEffect({
    onFailure: (e) => {
      note(calls, "failure")(e)
      return arm(onF, `f(${label(e)})`, "E2")
    },
    onSuccess: (a) => {
      note(calls, "success")(a)
      return arm(onS, `s(${label(a)})`, "E3")
    }
  }))

const matchCauseEffect =
  (rs: Array<R> | "ok", onS: ArmOutcome = "succeed", onF: ArmOutcome = "succeed"): Scenario => (calls) =>
    source(rs).pipe(Effect.matchCauseEffect({
      onFailure: (c) => {
        note(calls, "failure")(c)
        return arm(onF, `f(${reasons(c).join("+")})`, "E2")
      },
      onSuccess: (a) => {
        note(calls, "success")(a)
        return arm(onS, `s(${label(a)})`, "E3")
      }
    }))

const plain = (f: (self: Effect.Effect<unknown, unknown>) => Effect.Effect<unknown, unknown>) =>
(rs: Array<R> | "ok"): Scenario =>
() => f(source(rs))

const orElseSucceed = (rs: Array<R> | "ok"): Scenario => (calls) =>
  source(rs).pipe(Effect.orElseSucceed((e) => {
    note(calls, "f")(e)
    return `r(${label(e)})`
  }))

const E1 = fail("E1")
const E2 = fail("E2")
const boom = die("boom")

export const scenarios: ReadonlyArray<readonly [string, Scenario]> = [
  ["as_void_ok", plain(Effect.asVoid)("ok")],
  ["as_void_fail", plain(Effect.asVoid)([E1])],
  ["map_error_ok", mapError("ok")],
  ["map_error_two_fails", mapError([E1, E2])],
  ["map_error_fail_die", mapError([E1, boom])],
  ["map_error_done_fail", mapError([done7, E1])],
  ["map_error_interrupt_fail", mapError([interrupt, E1])],
  ["map_error_die_only", mapError([boom])],
  ["map_both_ok", mapBoth("ok")],
  ["map_both_fail_die", mapBoth([E1, boom])],
  ["map_both_success_raises", mapBoth("ok", true)],
  ["flip_ok", plain(Effect.flip)("ok")],
  ["flip_fail", plain(Effect.flip)([E1, E2])],
  ["flip_fail_die", plain(Effect.flip)([E1, boom])],
  ["flip_interrupt_only", plain(Effect.flip)([interrupt])],
  ["or_die_fail", plain(Effect.orDie)([E1])],
  ["or_die_two_fails", plain(Effect.orDie)([E1, E2])],
  ["or_die_interrupt_fail", plain(Effect.orDie)([interrupt, E1])],
  ["or_die_fail_die", plain(Effect.orDie)([E1, boom])],
  ["or_die_done_die", plain(Effect.orDie)([done7, boom])],
  ["or_die_done_only", plain(Effect.orDie)([done7])],
  ["or_else_succeed_fail", orElseSucceed([E1, E2])],
  ["or_else_succeed_fail_die", orElseSucceed([E1, boom])],
  ["or_else_succeed_interrupt_only", orElseSucceed([interrupt])],
  ["ignore_ok", plain(Effect.ignore)("ok")],
  ["ignore_fail", plain(Effect.ignore)([E1])],
  ["ignore_interrupt_fail", plain(Effect.ignore)([interrupt, E1])],
  ["ignore_fail_die", plain(Effect.ignore)([E1, boom])],
  ["ignore_interrupt_only", plain(Effect.ignore)([interrupt])],
  ["tap_error_fail", tapError([E1, E2])],
  ["tap_error_die_fail", tapError([boom, E1])],
  ["tap_error_interrupt_only", tapError([interrupt])],
  ["tap_error_tap_fails", tapError([E1, boom], true)],
  ["tap_error_ok", tapError("ok")],
  ["tap_cause_fail_die", tapCause([E1, boom])],
  ["tap_cause_interrupt_only", tapCause([interrupt])],
  ["tap_cause_tap_fails", tapCause([done7, E1], true)],
  ["match_ok", match("ok")],
  ["match_fail", match([E1, E2])],
  ["match_fail_die", match([E1, boom])],
  ["match_interrupt_fail", match([interrupt, E1])],
  ["match_success_raises", match("ok", "success")],
  ["match_failure_raises", match([E1], "failure")],
  ["match_cause_fail_die", matchCause([E1, boom])],
  ["match_cause_done_interrupt", matchCause([done7, interrupt])],
  ["match_cause_success_raises", matchCause("ok", "success")],
  ["match_cause_failure_raises", matchCause([E1, boom], "failure")],
  ["match_effect_ok", matchEffect("ok")],
  ["match_effect_success_fails", matchEffect("ok", "fail")],
  ["match_effect_success_raises", matchEffect("ok", "raise")],
  ["match_effect_failure_fails", matchEffect([E1], "succeed", "fail")],
  ["match_effect_failure_raises", matchEffect([E1], "succeed", "raise")],
  ["match_effect_fail_die", matchEffect([E1, boom])],
  ["match_effect_interrupt_fail", matchEffect([interrupt, E1])],
  ["match_cause_effect_success_fails", matchCauseEffect("ok", "fail")],
  ["match_cause_effect_success_raises", matchCauseEffect("ok", "raise")],
  ["match_cause_effect_failure_fails", matchCauseEffect([E1, boom], "succeed", "fail")],
  ["match_cause_effect_failure_raises", matchCauseEffect([done7, E1], "succeed", "raise")],
  ["match_cause_effect_interrupt_only", matchCauseEffect([interrupt])],
  ["match_cause_effect_die_done", matchCauseEffect([boom, done7])]
]

const results: Record<string, unknown> = {}
for (const [name, make] of scenarios) {
  const run: Run = (() => {
    const calls: Array<string> = []
    return { effect: make(calls), calls }
  })()
  const exit = await Effect.runPromiseExit(run.effect)
  results[name] = {
    outcome: Exit.isSuccess(exit) ? { success: label(exit.value) } : { failure: reasons(exit.cause) },
    calls: run.calls
  }
}
console.log(JSON.stringify(results, null, 1))
