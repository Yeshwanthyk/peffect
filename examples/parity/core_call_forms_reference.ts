// Independent data-first and data-last traces on the pinned Effect runtime.
import { Cause, Context, Effect, Exit, Scope } from "effect"

class Value extends Context.Service<Value, string>()("parity/call-forms/Value") {}
class Count extends Context.Service<Count, number>()("parity/call-forms/Count") {}
const a = { _tag: "A" } as const
const b = { _tag: "B" } as const
type ErrorTag = typeof a | typeof b

const operations = [
  "catch", "catchTag", "catchTagFallback", "catchIf", "catchTags",
  "mapError", "mapBoth", "orElseSucceed", "ignore", "tapError", "tapCause",
  "match", "matchCause", "matchEffect", "matchCauseEffect"
] as const

const source = {
  success: Effect.succeed("source"),
  failure: Effect.failCause(Cause.fromReasons<ErrorTag>([Cause.makeFailReason(b), Cause.makeFailReason(a)]))
} satisfies Record<string, Effect.Effect<string, ErrorTag>>

function forms(
  operation: typeof operations[number], input: Effect.Effect<string, ErrorTag>, calls: string[]
): readonly [Effect.Effect<unknown, unknown>, Effect.Effect<unknown, unknown>] {
  const recover = (e: ErrorTag) => {
    calls.push(`recover:${e._tag}`)
    return Effect.succeed("recovered")
  }
  const fallback = (e: ErrorTag) => {
    calls.push(`fallback:${e._tag}`)
    return Effect.succeed("fallback")
  }
  const predicate = (e: ErrorTag) => {
    calls.push(`predicate:${e._tag}`)
    return e._tag === "B"
  }
  const failure = (e: ErrorTag) => {
    calls.push(`failure:${e._tag}`)
    return `mapped:${e._tag}`
  }
  const success = (value: string) => {
    calls.push(`success:${value}`)
    return `mapped:${value}`
  }
  const cause = (value: Cause.Cause<ErrorTag>) => {
    calls.push(`cause:${value.reasons.length}`)
    return "mapped:cause"
  }
  const effects = { onFailure: (e: ErrorTag) => Effect.succeed(failure(e)), onSuccess: (x: string) => Effect.succeed(success(x)) }
  const causeEffects = { ...effects, onFailure: (e: Cause.Cause<ErrorTag>) => Effect.succeed(cause(e)) }
  const options = { onFailure: failure, onSuccess: success }
  const causeOptions = { ...options, onFailure: cause }
  switch (operation) {
    case "catch": return [Effect.catch(input, recover), input.pipe(Effect.catch(recover))]
    case "catchTag": return [Effect.catchTag(input, "A", recover), input.pipe(Effect.catchTag("A", recover))]
    case "catchTagFallback": {
      return [Effect.catchTag(input, ["A"], recover, fallback), input.pipe(Effect.catchTag(["A"], recover, fallback))]
    }
    case "catchIf": return [Effect.catchIf(input, predicate, recover), input.pipe(Effect.catchIf(predicate, recover))]
    case "catchTags": {
      const cases = { A: recover, B: fallback }
      return [Effect.catchTags(input, cases), input.pipe(Effect.catchTags(cases))]
    }
    case "mapError": return [Effect.mapError(input, failure), input.pipe(Effect.mapError(failure))]
    case "mapBoth": return [Effect.mapBoth(input, options), input.pipe(Effect.mapBoth(options))]
    case "orElseSucceed": return [Effect.orElseSucceed(input, failure), input.pipe(Effect.orElseSucceed(failure))]
    case "ignore": return [Effect.ignore(input), input.pipe(Effect.ignore())]
    case "tapError": return [Effect.tapError(input, recover), input.pipe(Effect.tapError(recover))]
    case "tapCause": return [Effect.tapCause(input, causeEffects.onFailure), input.pipe(Effect.tapCause(causeEffects.onFailure))]
    case "match": return [Effect.match(input, options), input.pipe(Effect.match(options))]
    case "matchCause": return [Effect.matchCause(input, causeOptions), input.pipe(Effect.matchCause(causeOptions))]
    case "matchEffect": return [Effect.matchEffect(input, effects), input.pipe(Effect.matchEffect(effects))]
    case "matchCauseEffect": return [Effect.matchCauseEffect(input, causeEffects), input.pipe(Effect.matchCauseEffect(causeEffects))]
  }
}

function show(exit: Exit.Exit<unknown, unknown>): unknown {
  return Exit.isSuccess(exit)
    ? ["success", exit.value ?? null]
    : ["failure", ...exit.cause.reasons.map((r) => Cause.isFailReason(r) && typeof r.error === "object" &&
        r.error !== null && "_tag" in r.error ? r.error._tag : Cause.isFailReason(r) ? r.error : r._tag)]
}

function contextTrace(last: boolean) {
  const left = Context.make(Value, "left")
  const right = Context.make(Value, "right")
  const merged = last ? Context.merge(right)(left) : Context.merge(left, right)
  const added = last ? Context.add(Count, 2)(merged) : Context.add(merged, Count, 2)
  const calls: string[] = []
  const fallback = () => { calls.push("fallback"); return 42 }
  const absent = last ? Context.getOrElse(Count, fallback)(merged) : Context.getOrElse(merged, Count, fallback)
  const found = last ? Context.getOrElse(Count, fallback)(added) : Context.getOrElse(added, Count, fallback)
  const option = last ? Context.getOption(Count)(added) : Context.getOption(added, Count)
  const unsafe = last ? Context.getUnsafe(Value)(added) : Context.getUnsafe(added, Value)
  const typed = last ? Context.get(Value)(added) : Context.get(added, Value)
  return { values: [typed, unsafe, option._tag === "Some" ? option.value : null, absent, found], calls }
}

async function scopeTrace(last: boolean) {
  const scope = Scope.makeUnsafe()
  const calls: string[] = []
  const body = Scope.Scope.pipe(Effect.flatMap((active) =>
    Scope.addFinalizerExit(active, (exit) => Effect.sync(() => { calls.push(Exit.isFailure(exit) ? "closed:failure" : "closed:success") }))
  ), Effect.andThen(Effect.sync(() => { calls.push("body") })), Effect.andThen(Effect.fail("body-error")))
  const effect = last ? body.pipe(Scope.use(scope)) : Scope.use(body, scope)
  const before = calls.slice()
  const exit = await Effect.runPromiseExit(effect)
  return { before, calls, exit: show(exit) }
}

const output: Record<string, unknown> = {}
for (const [name, input] of Object.entries(source)) {
  for (const operation of operations) {
    for (const index of [0, 1] as const) {
      const calls: string[] = []
      const program = forms(operation, input, calls)[index]
      const before = calls.slice()
      const exit = await Effect.runPromiseExit(program)
      output[`${operation}:${name}:${index}`] = { before, calls, exit: show(exit) }
    }
  }
}
for (const index of [0, 1] as const) {
  output[`context:${index}`] = contextTrace(index === 1)
  output[`scope:${index}`] = await scopeTrace(index === 1)
}
console.log(JSON.stringify(output))
