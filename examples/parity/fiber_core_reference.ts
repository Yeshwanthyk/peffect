// Observable collection, fiber and runner behavior against the pinned vendor runtime.
import { Cause, Deferred, Effect, Exit, Fiber, Result, Scheduler } from "effect"

const events = (label: string, log: Array<string>) => Effect.sync(() => { log.push(label) })
const isPending = (fiber: Fiber.Fiber<unknown, unknown>) => fiber.pollUnsafe() === undefined

const output: Record<string, unknown> = {}
output.empty = [
  Effect.runSync(Effect.all([])),
  Effect.runSync(Effect.all({})),
  Effect.runSync(Effect.all([], { concurrency: "unbounded", discard: true })) === undefined,
]
output.result = Object.entries(Effect.runSync(Effect.all(
  { b: Effect.fail("typed"), a: Effect.succeed(2) },
  { mode: "result", concurrency: 2 },
))).map(([key, value]) => [
  key, Result.isSuccess(value) ? ["success", value.success] : ["failure", value.failure],
])

for (const concurrency of [1, 2]) {
  const log: Array<string> = []
  const items = {
    *[Symbol.iterator]() {
      for (let i = 0; i < 3; i++) {
        log.push(`read:${i}`)
        yield i
      }
    },
  }
  const fiber = Effect.runFork(Effect.forEach(items, (i) => {
    log.push(`start:${i}`)
    return Effect.ensuring(Effect.never, events(`cleanup:${i}`, log))
  }, { concurrency, discard: true }))
  const before = [...log]
  await Effect.runPromise(Fiber.interrupt(fiber))
  output[`traverse:${concurrency}`] = [before, log.slice(before.length).sort()]
}

{
  const gate = Deferred.makeUnsafe<void>()
  const cleanupGate = Deferred.makeUnsafe<void>()
  const log: Array<string> = []
  const first = Effect.ensuring(
    Effect.never,
    Effect.andThen(events("cleanup:start", log), Effect.andThen(Deferred.await(cleanupGate), events("cleanup:end", log))),
  )
  const second = Effect.andThen(Deferred.await(gate), Effect.fail("boom"))
  const group = Effect.runFork(Effect.all([first, second, events("extra", log)], { concurrency: 2 }))
  Deferred.doneUnsafe(gate, Effect.void)
  const before = [isPending(group), [...log]]
  Deferred.doneUnsafe(cleanupGate, Effect.void)
  const exit = await Effect.runPromise(Fiber.await(group))
  output.failure = [before, log, Exit.isFailure(exit) ? Cause.findErrorOption(exit.cause).toJSON() : null]
}

{
  const first = Effect.runFork(Effect.never)
  const failed = Effect.runFork(Effect.fail("later slot"))
  const join = Effect.runFork(Fiber.joinAll([first, failed]))
  output.joinFailure = [isPending(join), isPending(first)]
  await Effect.runPromise(Fiber.interrupt(first))

  const gate = Deferred.makeUnsafe<number>()
  const left = Effect.runFork(Deferred.await(gate))
  const right = Effect.runFork(Effect.succeed(2))
  const ordered = Effect.runFork(Fiber.joinAll([left, right]))
  Deferred.doneUnsafe(gate, Effect.succeed(1))
  output.joinOrder = await Effect.runPromise(Fiber.join(ordered))
}

{
  const cleanupGate = Deferred.makeUnsafe<void>()
  const log: Array<string> = []
  const target = (name: string) => Effect.runFork(Effect.ensuring(
    Effect.never, Effect.andThen(events(name, log), Deferred.await(cleanupGate)),
  ))
  const one = target("one")
  const two = target("two")
  const call = Effect.runFork(Fiber.interruptAllAs([one, two], 73))
  const before = [isPending(call), [...log]]
  Deferred.doneUnsafe(cleanupGate, Effect.void)
  await Effect.runPromise(Fiber.join(call))
  const exit = await Effect.runPromise(Fiber.await(one))
  output.interruptAs = [before, Exit.isFailure(exit) ? [...Cause.interruptors(exit.cause)] : []]
}

{
  const log: Array<string> = []
  const cancel = Effect.runCallback(Effect.ensuring(Effect.never, events("cleanup", log)), {
    onFiberStart: () => { log.push("start") },
    onExit: (exit) => {
      log.push(Exit.isFailure(exit) ? `interrupt:${[...Cause.interruptors(exit.cause)]}` : "success")
    },
  })
  log.push("returned")
  cancel(73)
  cancel(74)
  Effect.runCallback(Effect.succeed(1), {
    onFiberStart: () => { log.push("unexpected start") },
    onExit: (exit) => { log.push(Exit.isSuccess(exit) ? `sync:${exit.value}` : "unexpected failure") },
  })
  log.push("returned again")
  output.callback = log
}

{
  output.syncValue = Effect.runSync(Effect.andThen(Effect.yieldNow, Effect.succeed(3)))
  const log: Array<string> = []
  const gate = Deferred.makeUnsafe<void>()
  const boundary = Effect.runSyncExit(Effect.ensuring(
    Effect.never,
    Effect.andThen(events("cleanup:start", log), Effect.andThen(Deferred.await(gate), events("cleanup:end", log))),
  ))
  if (!Exit.isFailure(boundary)) throw new Error("expected async boundary")
  const reason = boundary.cause.reasons[0]
  if (reason?._tag !== "Die" || !Cause.isAsyncFiberError(reason.defect)) {
    throw new Error("expected async fiber error")
  }
  const fiber = reason.defect.fiber
  const before = [isPending(fiber), [...log]]
  const waiting = Effect.runFork(Fiber.interrupt(fiber))
  const during = [isPending(fiber), [...log]]
  Deferred.doneUnsafe(gate, Effect.void)
  await Effect.runPromise(Fiber.join(waiting))
  output.syncBoundary = [before, during, log, fiber.pollUnsafe()?._tag]

  const supervised = Effect.runSyncExit(Effect.gen(function*() {
    const child = yield* Effect.forkChild(Effect.andThen(Effect.yieldNow, Effect.succeed(7)))
    return yield* Fiber.join(child)
  }))
  if (!Exit.isFailure(supervised)) throw new Error("child uses a separate dispatcher")
  const childReason = supervised.cause.reasons[0]
  if (childReason?._tag !== "Die" || !Cause.isAsyncFiberError(childReason.defect)) {
    throw new Error("expected async fiber error")
  }
  output.syncChild = await Effect.runPromise(Fiber.join(childReason.defect.fiber))
}

// The pinned runtime admits slot 2 twice when its mapper completes another worker inline.
// Keep the observation separate from the Python contract, which admits it once.
output.reentrantTraversal = await Promise.all([false, true].map(async (discard) => {
  const gates = [Deferred.makeUnsafe<number>(), Deferred.makeUnsafe<number>()]
  const admitted: Array<number> = []
  const group = Effect.runFork(Effect.forEach([0, 1, 2], (item) => {
    admitted.push(item)
    if (item < 2) return Deferred.await(gates[item]!)
    if (admitted.filter((n) => n === item).length !== 1) return Effect.succeed(2)
    Deferred.doneUnsafe(gates[1]!, Effect.succeed(1))
    return Effect.fail("slot 2 failed")
  }, { concurrency: 2, discard }))
  Deferred.doneUnsafe(gates[0]!, Effect.succeed(0))
  const outcome = await Effect.runPromise(Fiber.await(group))
  return [admitted, outcome._tag]
}))

{
  const attempts: Array<string> = []
  const scheduler: Scheduler.Scheduler = {
    executionMode: "sync",
    shouldYield: () => false,
    makeDispatcher: () => {
      attempts.push("created")
      return {
        scheduleTask: () => { throw new Error("park should not schedule") },
        flush: () => { throw new Error("unused dispatcher flushed") },
      }
    },
  }
  const exit = Effect.runSyncExit(Effect.never.pipe(Effect.provideService(Scheduler.Scheduler, scheduler)))
  if (!Exit.isFailure(exit)) throw new Error("expected async boundary")
  const reason = exit.cause.reasons[0]
  if (reason?._tag !== "Die" || !Cause.isAsyncFiberError(reason.defect)) {
    throw new Error("expected async fiber error")
  }
  output.unusedDispatcher = [attempts, reason.defect._tag]
  await Effect.runPromise(Fiber.interrupt(reason.defect.fiber))
}

console.log(JSON.stringify(output))
