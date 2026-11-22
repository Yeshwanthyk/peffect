// Independent recovery oracle on the pinned Effect runtime.
import { Cause, Effect, Exit } from "effect"

const a = { _tag: "A" } as const
const b = { _tag: "B" } as const
const c = { _tag: "C" } as const
const done = Cause.Done(7)

type Err = typeof a | typeof b | typeof c | typeof done
type Scenario = "if" | "tag" | "tags"
type Outcome = "success" | "fail" | "throw"

function label(value: unknown): string {
  if (Cause.isDone(value)) return `Done:${String(value.value)}`
  if (value instanceof Error) return value.message
  if (typeof value === "object" && value !== null && "_tag" in value) return String(value._tag)
  return String(value)
}

function reasons(cause: Cause.Cause<unknown>): Array<string> {
  return cause.reasons.map((r) =>
    r._tag === "Fail" ? `Fail(${label(r.error)})` : r._tag === "Die" ? `Die(${label(r.defect)})` : "Interrupt"
  )
}

const fail = Cause.makeFailReason<Err>
const interrupt = Cause.makeInterruptReason()
const die = Cause.makeDieReason("boom")
const inputs: Record<string, Effect.Effect<string, Err>> = {
  success: Effect.succeed("source"),
  firstA: Effect.failCause(Cause.fromReasons([fail(a), fail(b)])),
  firstB: Effect.failCause(Cause.fromReasons([fail(b), fail(a)])),
  firstC: Effect.failCause(Cause.fromReasons([fail(c), fail(a)])),
  interrupted: Effect.failCause(Cause.fromReasons([interrupt])),
  mixedInterrupt: Effect.failCause(Cause.fromReasons([interrupt, fail(a)])),
  done: Effect.fail(done),
  elected: Effect.failCause(Cause.fromReasons([fail(done), fail(a), interrupt, die]))
}

function apply(
  scenario: Scenario,
  source: Effect.Effect<string, Err>,
  calls: Array<string>,
  fallback: boolean,
  outcome: Outcome,
  predicateThrows: boolean
): Effect.Effect<string, unknown> {
  const arm = (name: string) => (error: Err) => {
    calls.push(`${name}:${label(error)}`)
    if (outcome === "throw") throw new Error("callback")
    return outcome === "fail" ? Effect.fail(b) : Effect.succeed(name)
  }
  const orElse = fallback ? arm("else") : undefined
  switch (scenario) {
    case "if":
      return Effect.catchIf(source, (error): boolean => {
        calls.push(`predicate:${label(error)}`)
        if (predicateThrows) throw new Error("predicate")
        return error === a
      }, arm("hit"), orElse)
    case "tag":
      return Effect.catchTag(source, ["A", "B"], arm("hit"), orElse)
    case "tags":
      return Effect.catchTags(source, { A: arm("A"), B: arm("B") }, orElse)
  }
}

const operations = ["if", "tag", "tags"] as const
const results: Record<string, unknown> = {}
for (const operation of operations) {
  for (const [input, source] of Object.entries(inputs)) {
    for (const [suffix, fallback, outcome, predicateThrows] of [
      ["plain", false, "success", false],
      ["fallback", true, "success", false],
      ["arm_fail", true, "fail", false],
      ["arm_throw", true, "throw", false],
      ...(operation === "if" ? [["predicate_throw", true, "success", true] as const] : [])
    ] as const) {
      const calls: Array<string> = []
      const exit = await Effect.runPromiseExit(apply(operation, source, calls, fallback, outcome, predicateThrows))
      results[`${operation}:${input}:${suffix}`] = {
        outcome: Exit.isSuccess(exit) ? { success: exit.value } : { failure: reasons(exit.cause) },
        calls
      }
    }
  }
}
const raw = { value: 7 }
const rawExit = await Effect.runPromiseExit(Effect.die(raw))
results.rawDefect = Exit.isFailure(rawExit) && rawExit.cause.reasons[0]?._tag === "Die" &&
  rawExit.cause.reasons[0].defect === raw
console.log(JSON.stringify(results))
