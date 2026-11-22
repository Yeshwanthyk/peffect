// The pinned Context access and Scope.use contracts, compared by test_context_scope_core_parity.py.
import { Context, Effect, Exit, Fiber, Scope } from "effect"

class Value extends Context.Service<Value, string>()("parity/core/Value") {}
class Other extends Context.Service<Other, number>()("parity/core/Other") {}

const contextTrace = Effect.gen(function*() {
  const before = yield* Value
  const inside = yield* Effect.provideContext(
    Effect.gen(function*() {
      const captured = yield* Effect.context<Value>()
      const callback = yield* Effect.contextWith((ctx: Context.Context<Value>) =>
        Effect.succeed(Context.get(ctx, Value))
      )
      const added = Context.add(captured, Other, 2)
      const merged = Context.merge(added, Context.make(Value, "right"))
      return [Context.get(captured, Value), callback, Context.get(merged, Value), Context.get(merged, Other)]
    }),
    Context.make(Value, "inner")
  )
  return [before, ...inside, yield* Value]
}).pipe(Effect.provideContext(Context.make(Value, "outer")))

type Mode = "success" | "failure" | "interrupt" | "cleanup_failure"

function show(exit: Exit.Exit<unknown, unknown>): unknown {
  if (Exit.isSuccess(exit)) return ["success", exit.value ?? null]
  return exit.cause.reasons.map((reason) => {
    switch (reason._tag) {
      case "Fail": return `fail:${reason.error}`
      case "Die": return `die:${reason.defect instanceof Error ? reason.defect.message : reason.defect}`
      case "Interrupt": return "interrupt"
    }
  })
}

async function lifecycle(mode: Mode) {
  const outer = Scope.makeUnsafe()
  const inner = Scope.makeUnsafe()
  const events: unknown[] = []
  const body = Effect.gen(function*() {
    events.push(["body", (yield* Effect.scope) === inner])
    yield* Scope.addFinalizerExit(inner, (exit) =>
      Effect.contextWith((ctx) => {
        events.push(["cleanup", Context.getUnsafe(ctx, Scope.Scope) === outer, show(exit)])
        return mode === "cleanup_failure" ? Effect.die(new Error("cleanup")) : Effect.void
      }))
    if (mode === "interrupt") return yield* Effect.never
    if (mode !== "success") return yield* Effect.fail("body")
    return "value"
  })
  const fiber = Effect.runFork(Scope.provide(Scope.use(body, inner), outer))
  if (mode === "interrupt") await Effect.runPromise(Fiber.interrupt(fiber))
  const exit = await Effect.runPromise(Fiber.await(fiber))
  await Effect.runPromise(Scope.close(inner, Exit.succeed("later")))
  return { events, exit: show(exit) }
}

const alreadyClosed = Effect.gen(function*() {
  const inner = yield* Scope.make()
  const events: unknown[] = []
  yield* Scope.close(inner, Exit.fail("original"))
  const exit = yield* Effect.exit(Scope.use(Effect.gen(function*() {
    events.push(["body", (yield* Effect.scope) === inner])
    yield* Scope.addFinalizerExit(inner, (ex) => Effect.sync(() => events.push(["late", show(ex)])))
    return "value"
  }), inner))
  return { events, exit: show(exit) }
})

const provideOnly = Effect.gen(function*() {
  const inner = yield* Scope.make()
  const events: string[] = []
  yield* Scope.provide(Scope.addFinalizer(inner, Effect.sync(() => events.push("cleanup"))), inner)
  const beforeClose = [...events]
  yield* Scope.close(inner, Exit.succeed(null))
  return [beforeClose, events]
})

console.log(JSON.stringify({
  context: await Effect.runPromise(contextTrace),
  success: await lifecycle("success"),
  failure: await lifecycle("failure"),
  interrupt: await lifecycle("interrupt"),
  cleanup_failure: await lifecycle("cleanup_failure"),
  already_closed: await Effect.runPromise(alreadyClosed),
  provide_only: await Effect.runPromise(provideOnly)
}))
