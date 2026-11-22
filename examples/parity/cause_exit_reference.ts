// The pytest consumer compares these observations with the Python value API.
import { Cause, Effect, Exit, Option, Result } from "effect"

function show(value: unknown): unknown {
  if (Cause.isCause(value)) return value.reasons.map(show)
  if (Cause.isReason(value)) {
    if (Cause.isFailReason(value)) return { fail: show(value.error) }
    if (Cause.isDieReason(value)) return { die: show(value.defect) }
    return { interrupt: show(value.fiberId) }
  }
  if (Exit.isExit(value)) return Exit.isSuccess(value) ? { success: show(value.value) } : { failure: show(value.cause) }
  if (Result.isResult(value)) {
    return Result.isSuccess(value) ? { found: show(value.success) } : { missed: show(value.failure) }
  }
  if (Option.isOption(value)) return Option.isSome(value) ? { some: show(value.value) } : "none"
  if (value instanceof Set) return Array.from(value).sort((a: number, b: number) => a - b)
  if (value === undefined) return null
  return value
}

const empty = Cause.empty
const anonymous = Cause.interrupt()
const defect = Cause.makeDieReason({ details: ["broken"] })
const typed = Cause.makeFailReason("first")
const mixed = Cause.fromReasons([defect, typed, Cause.makeInterruptReason(7), Cause.makeFailReason("second"), typed])
const defectOnly = Cause.fromReasons<never>([defect])
const ok = Exit.succeed(null)
const bad = Exit.failCause(mixed)
const died = Exit.die(null)

function inspectCause(cause: Cause.Cause<unknown>) {
  const fail = Cause.findFail(cause)
  const error = Cause.findError(cause)
  const die = Cause.findDie(cause)
  const foundDefect = Cause.findDefect(cause)
  const interruption = Cause.findInterrupt(cause)
  const interruptors = Cause.filterInterruptors(cause)
  return [
    Cause.hasFails(cause), Cause.hasDies(cause), Cause.hasInterrupts(cause), Cause.hasInterruptsOnly(cause),
    ...[fail, error, die, foundDefect, interruption, interruptors].flatMap(
      (found) => [show(found), Result.isFailure(found) && found.failure === cause]
    ),
    show(Cause.findErrorOption(cause)), show(Cause.interruptors(cause))
  ]
}

function inspectExit(outcome: Exit.Exit<unknown, unknown>) {
  const error = Exit.findError(outcome)
  const foundDefect = Exit.findDefect(outcome)
  return [
    Exit.isExit(outcome), Exit.isSuccess(outcome), Exit.isFailure(outcome),
    Exit.hasFails(outcome), Exit.hasDies(outcome), Exit.hasInterrupts(outcome),
    ...[Exit.filterSuccess(outcome), Exit.filterValue(outcome), Exit.filterFailure(outcome),
      Exit.filterCause(outcome), error, foundDefect].map(show),
    Result.isFailure(error) && error.failure === outcome,
    Result.isFailure(foundDefect) && foundDefect.failure === outcome,
    ...[Exit.getSuccess(outcome), Exit.getCause(outcome), Exit.findErrorOption(outcome)].map(show)
  ]
}

function mapping() {
  const calls: unknown[] = []
  const onFailure = (value: string) => {
    calls.push(value)
    return 0
  }
  const onSuccess = (value: null) => {
    calls.push("success", value)
    return 2
  }
  const mapped = Cause.map(mixed, onFailure)
  return {
    values: [
      mapped, Exit.map(ok, onSuccess), Exit.mapError(bad, onFailure),
      Exit.mapBoth(ok, { onSuccess, onFailure }), Exit.mapBoth(bad, { onSuccess, onFailure }),
      Exit.match(ok, { onSuccess, onFailure: () => "unexpected" }),
      Exit.match(bad, { onSuccess: () => "unexpected", onFailure: (cause) => cause }),
      Exit.asVoid(ok), Exit.asVoidAll([bad, ok, bad]), Exit.asVoidAll([Exit.failCause(empty)])
    ].map(show),
    identities: [
      mapped.reasons[0] === defect, mapped.reasons[2] === mixed.reasons[2],
      Cause.map(empty, onFailure) === empty, Cause.map(defectOnly, onFailure) === defectOnly,
      Exit.map(bad, onSuccess) === bad, Exit.mapError(ok, onFailure) === ok,
      Exit.asVoid(bad) === bad, Exit.asVoidAll([]) === Exit.void,
      Exit.mapError(died, onFailure) === died,
      Exit.mapBoth(died, { onSuccess, onFailure }) === died
    ],
    calls
  }
}

function thrown(run: () => unknown): unknown {
  try {
    return run()
  } catch (error) {
    return error instanceof Error ? error.message : String(error)
  }
}

const boom = (): never => { throw new Error("boom") }

console.log(JSON.stringify({
  cause: [mixed, empty, anonymous, defectOnly, Cause.fail(null), Cause.die(null)].map(inspectCause),
  exit: [ok, bad, died, Exit.interrupt(0), Exit.fail(null), Exit.failCause(empty)].map(inspectExit),
  mapping: mapping(),
  throws: [
    thrown(() => Cause.map(mixed, boom)), thrown(() => Exit.map(ok, boom)),
    thrown(() => Exit.mapError(bad, boom)),
    thrown(() => Exit.mapBoth(bad, { onSuccess: boom, onFailure: boom })),
    thrown(() => Exit.match(bad, { onSuccess: boom, onFailure: boom }))
  ],
  guards: [
    Cause.isCause(mixed), Cause.isCause({ reasons: [] }), Cause.isReason(typed), Cause.isReason({ _tag: "Fail" }),
    ...mixed.reasons.map((reason) => [
      Cause.isFailReason(reason), Cause.isDieReason(reason), Cause.isInterruptReason(reason)
    ]),
    Exit.isExit({ _tag: "Success", value: 1 }), Exit.isExit(Effect.sync(() => 1))
  ],
  runtime: [show(Effect.runSyncExit(Exit.map(ok, () => 42))), show(Effect.runSyncExit(bad))]
}))
