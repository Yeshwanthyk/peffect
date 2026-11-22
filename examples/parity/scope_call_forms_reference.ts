// Both call forms, compared live against the pinned vendor by test_scope_call_forms.py.
import { Deferred, Effect, Exit, Fiber, Scope } from "effect"

type Operation = "forkIn" | "forkScoped" | "runIn"

function lifecycle(operation: Operation, last: boolean, immediate: boolean, closed: boolean) {
  const owner = Scope.makeUnsafe()
  return Effect.gen(function*() {
    const events: Array<string | boolean> = []
    const started = yield* Deferred.make<void>()
    const body = Effect.gen(function*() {
      events.push("start")
      yield* Deferred.succeed(started, undefined)
      return yield* Effect.never
    }).pipe(Effect.ensuring(Effect.gen(function*() {
      events.push("cleanup-start")
      yield* Effect.yieldNow
      events.push("cleanup-end")
    })))
    const close = Scope.close(owner, Exit.void)
    yield* Scope.addFinalizer(owner, Effect.sync(() => events.push("first-finalizer")))
    if (closed) yield* close

    const options = { startImmediately: immediate, uninterruptible: "inherit" } as const
    if (operation === "runIn") {
      const attach = Fiber.runIn(owner)
      events.push("bound")
      const fiber = yield* Effect.forkDetach(body, options)
      events.push((last ? attach(fiber) : Fiber.runIn(fiber, owner)) === fiber)
      if (!closed) {
        yield* Scope.addFinalizer(owner, Effect.sync(() => events.push("between")))
        events.push((last ? attach(fiber) : Fiber.runIn(fiber, owner)) === fiber)
      }
      events.push("returned")
      if (!closed) yield* Deferred.await(started)
      yield* close
      events.push("close-returned")
      events.push(Exit.hasInterrupts(yield* Fiber.await(fiber)))
      return events
    }

    const forked = operation === "forkIn"
      ? last ? Effect.forkIn(owner, options)(body) : Effect.forkIn(body, owner, options)
      : last ? Effect.forkScoped(options)(body) : Effect.forkScoped(body, options)
    events.push("bound")
    const fiber = yield* forked
    events.push("returned")
    if (!closed) yield* Deferred.await(started)
    yield* close
    events.push("close-returned")
    events.push(Exit.hasInterrupts(yield* Fiber.await(fiber)))
    return events
  }).pipe(Scope.provide(owner))
}

function inherited(operation: "forkIn" | "forkScoped", last: boolean) {
  const owner = Scope.makeUnsafe()
  return Effect.gen(function*() {
    const gate = yield* Deferred.make<void>()
    const events: Array<string | boolean> = []
    const body = Effect.flatMap(Deferred.await(gate), () => Effect.sync(() => events.push("released")))
    const options = { startImmediately: true, uninterruptible: "inherit" } as const
    const forked = operation === "forkIn"
      ? last ? Effect.forkIn(owner, options)(body) : Effect.forkIn(body, owner, options)
      : last ? Effect.forkScoped(options)(body) : Effect.forkScoped(body, options)
    const fiber = yield* forked
    fiber.interruptUnsafe(fiber.id)
    yield* Deferred.succeed(gate, undefined)
    yield* Fiber.await(fiber)
    yield* Scope.close(owner, Exit.void)
    return events
  }).pipe(Effect.uninterruptible, Scope.provide(owner))
}

const traces: Record<string, unknown> = {}
for (const operation of ["forkIn", "forkScoped", "runIn"] as const) {
  for (const last of [false, true]) {
    for (const [name, immediate, closed] of [
      ["deferred", false, false], ["immediate", true, false], ["closed", true, true]
    ] as const) {
      traces[`${operation}/${last}/${name}`] = await Effect.runPromise(
        lifecycle(operation, last, immediate, closed)
      )
    }
    if (operation !== "runIn") {
      traces[`${operation}/${last}/inherit`] = await Effect.runPromise(inherited(operation, last))
    }
  }
}
console.log(JSON.stringify(traces))
