// Inline-delivery reference: runs each scenario to completion on the pinned Effect v4 and prints
// the events it saw and its exit. tests/test_inline_delivery.py compares Python's run of the same
// scenarios. Every scenario hands a value computed in one step (sync, map, a pure match arm,
// exit) to its next continuation, with an interrupt, a mask, a raise, a child or a context change
// at that hop (internal/effect.ts:737-768, :1033-1042). Source-derived probe, not a test port.
import { Cause, Context, Effect, Exit, Fiber } from "effect"

type Events = Array<string>

function label(value: unknown): string {
  if (value === undefined) return "void"
  if (value instanceof Error) return `raised:${value.message}`
  return String(value)
}

const exitLabel = (exit: Exit.Exit<unknown, unknown>): string =>
  Exit.isSuccess(exit)
    ? `success:${label(exit.value)}`
    : `failure:${
      exit.cause.reasons.map((r) =>
        r._tag === "Fail" ? `Fail(${label(r.error)})` : r._tag === "Die" ? `Die(${label(r.defect)})` : "Interrupt"
      ).join("+")
    }`

const Level = Context.Reference<string>("parity/inline/Level", { defaultValue: () => "info" })

// A sync source that interrupts its own fiber from inside the thunk, then returns a value.
const selfInterruptingSync = (ev: Events) =>
  Effect.withFiber((fiber) =>
    Effect.sync(() => {
      ev.push("self-INT")
      fiber.interruptUnsafe()
      ev.push("src")
      return "v"
    })
  )
const arm = (ev: Events, name: string) => (a: unknown) => {
  ev.push(`${name}:${label(a)}`)
  return `${name}(${label(a)})`
}
const boom = (ev: Events, name: string) => (_: unknown): string => {
  ev.push(name)
  throw new Error("boom")
}
const src = (ev: Events) => Effect.sync(() => (ev.push("src"), "v"))
const readLevel = (ev: Events, name: string) => Effect.flatMap(Level, (level) => Effect.sync(() => ev.push(`${name}:${level}`)))

const scenarios: Record<string, (ev: Events) => Effect.Effect<unknown, unknown>> = {
  self_interrupt_sync_map: (ev) => Effect.map(selfInterruptingSync(ev), arm(ev, "a")),
  self_interrupt_sync_match: (ev) =>
    Effect.match(selfInterruptingSync(ev), { onFailure: arm(ev, "f"), onSuccess: arm(ev, "s") }),
  self_interrupt_sync_exit: (ev) => Effect.map(Effect.exit(selfInterruptingSync(ev)), (e) => ev.push(exitLabel(e))),
  nested_masks: (ev) =>
    Effect.map(
      Effect.uninterruptible(Effect.map(Effect.uninterruptible(Effect.map(selfInterruptingSync(ev), arm(ev, "a"))), arm(ev, "b"))),
      arm(ev, "c")
    ),
  restore_inside_mask: (ev) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.map(Effect.map(restore(selfInterruptingSync(ev)), arm(ev, "a")), arm(ev, "b"))
    ),
  mask_ends_after_inline_chain: (ev) =>
    Effect.map(Effect.uninterruptible(Effect.map(Effect.map(selfInterruptingSync(ev), arm(ev, "a")), arm(ev, "b"))), arm(ev, "c")),
  raising_thunk: (ev) => Effect.map(Effect.sync(() => boom(ev, "thunk")(undefined)), arm(ev, "a")),
  raising_map: (ev) => Effect.map(Effect.map(src(ev), boom(ev, "m")), arm(ev, "a")),
  raising_success_arm_is_not_caught_below: (ev) =>
    Effect.catchCause(Effect.match(src(ev), { onFailure: arm(ev, "f"), onSuccess: boom(ev, "s") }), (c) =>
      Effect.sync(() => (ev.push(`caught:${Cause.hasDies(c)}`), "recovered"))),
  raising_failure_arm: (ev) =>
    Effect.match(Effect.fail("E1"), { onFailure: boom(ev, "f"), onSuccess: arm(ev, "s") }),
  raising_tap_return: (ev) =>
    Effect.map(Effect.tap(src(ev), () => Effect.sync(() => ev.push("tap"))), boom(ev, "m")),
  last_op_with_live_child: (ev) =>
    Effect.flatMap(
      Effect.forkChild(Effect.onInterrupt(Effect.never, () => Effect.sync(() => ev.push("child-INT")))),
      () => Effect.andThen(Effect.yieldNow, Effect.map(src(ev), arm(ev, "a")))
    ),
  context_restored_after_inline_hop: (ev) =>
    Effect.flatMap(
      Effect.map(Effect.provideService(Effect.map(src(ev), arm(ev, "a")), Level, "inner"), arm(ev, "b")),
      () => readLevel(ev, "after")
    ),
  context_restored_after_self_interrupt: (ev) =>
    Effect.ensuring(
      Effect.provideService(Effect.map(selfInterruptingSync(ev), arm(ev, "a")), Level, "inner"),
      readLevel(ev, "finalizer")
    )
}

const results: Record<string, { events: Events; exit: string; observed: Events }> = {}
for (const [name, make] of Object.entries(scenarios)) {
  const ev: Events = []
  const observed: Events = []
  const fiber = Effect.runFork(make(ev))
  fiber.addObserver((exit) => observed.push(`observer:${exitLabel(exit)}`))
  const exit = await Effect.runPromise(Fiber.await(fiber))
  results[name] = { events: ev, exit: exitLabel(exit), observed }
}
console.log(JSON.stringify(results))
