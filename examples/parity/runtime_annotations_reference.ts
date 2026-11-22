// Observable annotation delivery and call forms against the pinned runtime.
import { Cause, Context, Deferred, Effect, Exit, Fiber, References } from "effect"

const frame = (name: string): References.StackFrame => ({ name, stack: () => undefined, parent: undefined })
const framed = (name: string) => Effect.provideService(References.CurrentStackFrame, frame(name))
const names = (head: References.StackFrame | undefined): Array<string> => {
  const result: Array<string> = []
  for (let current = head; current; current = current.parent) result.push(current.name)
  return result
}
const reasons = <E>(cause: Cause.Cause<E>) => cause.reasons.map((reason) => {
  const ann = Cause.reasonAnnotations(reason)
  return [
    reason._tag,
    Cause.isInterruptReason(reason) ? reason.fiberId ?? null : null,
    names(Context.getOrUndefined(ann, Cause.StackTrace)),
    names(Context.getOrUndefined(ann, Cause.InterruptorStackTrace)),
  ]
})
const failure = <A, E>(exit: Exit.Exit<A, E> | undefined) => {
  if (exit === undefined || !Exit.isFailure(exit)) throw new Error("Expected failure")
  return reasons(exit.cause)
}

const nested = Effect.fn("outer")(() => Effect.fn("inner")(() => Effect.fail("error"))())
const output: Record<string, unknown> = {
  nested: failure(Effect.runSyncExit(nested().pipe(framed("root")))),
  recovered: Effect.runSync(
    Effect.catchCause(Effect.fail("error").pipe(framed("inner")), (cause) =>
      Effect.succeed(reasons(cause))).pipe(framed("outer")),
  ),
}
let finalized: unknown
output.finalExit = failure(Effect.runSyncExit(Effect.onExit(
  Effect.fail("error").pipe(framed("inner")),
  (exit) => Effect.sync(() => { finalized = failure(exit) }),
).pipe(framed("outer"))))
output.finalized = finalized

const target = Effect.runFork(Effect.never.pipe(framed("target")))
await Effect.runPromise(Fiber.interruptAs(7)(target).pipe(framed("requester")))
output.interrupt = failure(target.pollUnsafe())

for (const annotated of [false, true]) {
  const gate = Deferred.makeUnsafe<void>()
  const effect = Effect.uninterruptible(Deferred.await(gate))
  const target = Effect.runFork(annotated ? effect.pipe(framed("target")) : effect)
  target.interruptUnsafe(7)
  target.interruptUnsafe(7)
  Deferred.doneUnsafe(gate, Effect.void)
  output[annotated ? "annotatedDuplicates" : "plainDuplicates"] = failure(await Effect.runPromise(Fiber.await(target)))
}

const explicitTarget = Effect.runFork(Effect.never.pipe(framed("target")))
const explicit = Context.make(Cause.InterruptorStackTrace, frame("explicit"))
await Effect.runPromise(Fiber.interruptAs(explicitTarget, 7, explicit).pipe(framed("requester")))
output.explicit = failure(explicitTarget.pollUnsafe())

const interruptedAll = [Effect.runFork(Effect.never), Effect.runFork(Effect.never)]
await Effect.runPromise(Fiber.interruptAllAs(7)(interruptedAll).pipe(framed("bulk requester")))
output.bulk = (await Effect.runPromise(Fiber.awaitAll(interruptedAll))).map(failure)

const omitId = (observed: ReturnType<typeof failure>) =>
  observed.map(([tag, , target, requester]) => [tag, target, requester])
const supervisorContext = Context.make(References.CurrentStackFrame, frame("supervisor"))
const supervisor = Effect.runForkWith(supervisorContext)(Effect.forkChild(
  Effect.never.pipe(framed("child")), { startImmediately: true },
))
const child = await Effect.runPromise(Fiber.join(supervisor))
output.child = omitId(failure(await Effect.runPromise(Fiber.await(child))))

let loserExit: ReturnType<typeof failure> | undefined
const loser = (name: string) => Effect.onExit(Effect.never, (exit) =>
  Effect.sync(() => { loserExit = failure(exit) })).pipe(framed(name))
await Effect.runPromiseWith(supervisorContext)(Effect.raceFirst(loser("race loser"), Effect.void))
if (loserExit === undefined) throw new Error("Expected race cleanup")
output.raceLoser = omitId(loserExit)
loserExit = undefined
await Effect.runPromiseExitWith(supervisorContext)(Effect.forEach(
  [loser("traversal loser"), Effect.fail("error")], (effect) => effect, { concurrency: 2 },
))
if (loserExit === undefined) throw new Error("Expected traversal cleanup")
output.traversalLoser = omitId(loserExit)

class Count extends Context.Service<Count, number>()("test/RuntimeAnnotations/Count") {}
const context = Context.make(Count, 4)
let callback: number | undefined
const cancel = Effect.runCallbackWith(context)(Count, { onExit: (exit: Exit.Exit<number>) => {
  if (Exit.isSuccess(exit)) callback = exit.value
} })
cancel()
Effect.runCallback(Effect.void)()
output.runners = [
  Effect.runSyncWith(context)(Count),
  Effect.runSyncExitWith(context)(Count),
  await Effect.runPromiseWith(context)(Count),
  await Effect.runPromiseExitWith(context)(Count),
  callback,
].map((v) => Exit.isExit(v) && Exit.isSuccess(v) ? v.value : v)
output.forms = [
  Effect.runSync(Effect.flatMap(Effect.forkChild({ startImmediately: true })(Effect.succeed(3)), Fiber.join)),
  Effect.runSync(Effect.flatMap(Effect.forkDetach()(Effect.succeed(4)), Fiber.join)),
  Effect.runSync(Effect.forEach((x: number, i) => Effect.succeed(x + i))([2, 4])),
  Effect.runSync(Effect.race(Effect.succeed(5))(Effect.never)),
  Effect.runSync(Effect.raceFirst(Effect.succeed(6))(Effect.never)),
]
console.log(JSON.stringify(output))
