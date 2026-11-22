// Match interruption-window reference (PARITY_PLAN P03 S1 follow-up): runs each scenario on the
// pinned Effect v4 with MaxOpsBeforeYield=1 under a manual dispatcher, and for every k interrupts
// the fiber from outside before the k-th queued step. Each run records the events the program
// saw (source completed, arm called, interrupt injected) and its exit. Prints, per scenario, the
// runs in sweep order; tests/test_transform_parity.py compares the sets of (events, exit), not
// step numbers. Source-derived probe of the real runtime, not an upstream test port.
import { Cause, Effect, Exit, Scheduler } from "effect"

const MAX_K = 64
const MAX_STEPS = 256

function label(value: unknown): string {
  if (value === undefined) return "void"
  if (value instanceof Error) return `raised:${value.message}`
  return String(value)
}

function reasons(cause: Cause.Cause<unknown>): string {
  return cause.reasons.map((r) =>
    r._tag === "Fail" ? `Fail(${label(r.error)})` : r._tag === "Die" ? `Die(${label(r.defect)})` : "Interrupt"
  ).join("+")
}

const exitLabel = (exit: Exit.Exit<unknown, unknown>): string =>
  Exit.isSuccess(exit) ? `success:${label(exit.value)}` : `failure:${reasons(exit.cause)}`

type Events = Array<string>
type Make = (events: Events) => Effect.Effect<unknown, unknown>

// Sources. "Exit-terminated" ones hand their outcome back to the run loop as an Exit; sync ones
// compute the value inside the step that also calls the next continuation (internal/effect.ts
// Sync, :1033-1042).
const terminal = (events: Events, eff: Effect.Effect<unknown, unknown>) =>
  Effect.suspend(() => {
    events.push("src")
    return eff
  })
const syncOk = (events: Events) =>
  Effect.sync(() => {
    events.push("src")
    return "v"
  })

const sources: Record<string, (events: Events) => Effect.Effect<unknown, unknown>> = {
  ok: (ev) => terminal(ev, Effect.succeed("v")),
  fail: (ev) => terminal(ev, Effect.fail("E1")),
  fail_die: (ev) =>
    terminal(ev, Effect.failCause(Cause.fromReasons([Cause.makeFailReason("E1"), Cause.makeDieReason("d")]))),
  pure_interrupt: (ev) => terminal(ev, Effect.failCause(Cause.fromReasons([Cause.makeInterruptReason()]))),
  masked_ok: (ev) => Effect.uninterruptible(terminal(ev, Effect.succeed("v"))),
  self_interrupt: (ev) =>
    Effect.withFiber((fiber) =>
      Effect.suspend(() => {
        ev.push("self-INT")
        fiber.interruptUnsafe()
        ev.push("src")
        return Effect.succeed("v")
      })
    ),
  sync_ok: syncOk,
  masked_sync_ok: (ev) => Effect.uninterruptible(syncOk(ev))
}

type Variant = "match" | "match_cause" | "match_effect" | "match_cause_effect"

const matched = (variant: Variant, source: Effect.Effect<unknown, unknown>, ev: Events, raises: boolean) => {
  const onSuccess = (a: unknown) => {
    ev.push(`arm:s:${label(a)}`)
    if (raises) throw new Error("boom")
    return `s(${label(a)})`
  }
  const onError = (e: unknown) => {
    ev.push(`arm:f:${label(e)}`)
    return "f"
  }
  const onCause = (c: Cause.Cause<unknown>) => {
    ev.push(`arm:f:${reasons(c)}`)
    return "f"
  }
  switch (variant) {
    case "match":
      return Effect.match(source, { onFailure: onError, onSuccess })
    case "match_cause":
      return Effect.matchCause(source, { onFailure: onCause, onSuccess })
    case "match_effect":
      return Effect.matchEffect(source, {
        onFailure: (e) => Effect.succeed(onError(e)),
        onSuccess: (a) => Effect.succeed(onSuccess(a))
      })
    case "match_cause_effect":
      return Effect.matchCauseEffect(source, {
        onFailure: (c) => Effect.succeed(onCause(c)),
        onSuccess: (a) => Effect.succeed(onSuccess(a))
      })
  }
}

const scenarios: Array<[string, Make]> = []
for (const variant of ["match", "match_cause", "match_effect", "match_cause_effect"] as const) {
  for (const [name, source] of Object.entries(sources)) {
    scenarios.push([`${variant}.${name}`, (ev) => matched(variant, source(ev), ev, false)])
  }
  scenarios.push([`${variant}.success_arm_raises`, (ev) => matched(variant, sources.ok(ev), ev, true)])
}
for (const name of ["ok", "sync_ok"]) {
  scenarios.push([`flat_map.${name}`, (ev) =>
    Effect.flatMap(sources[name](ev), (a) => {
      ev.push(`arm:s:${label(a)}`)
      return Effect.succeed(`s(${label(a)})`)
    })])
}
const mapArm = (ev: Events) => (a: unknown) => {
  ev.push(`arm:s:${label(a)}`)
  return `s(${label(a)})`
}
// Pure continuations (mapCont, succeedPayload): map, and tap's return of the original value.
for (const name of ["ok", "sync_ok"]) {
  scenarios.push([`map.${name}`, (ev) => Effect.map(sources[name](ev), mapArm(ev))])
  scenarios.push([`map_both.${name}`, (ev) => Effect.map(
    Effect.mapBoth(sources[name](ev), { onFailure: (e) => e, onSuccess: mapArm(ev) }),
    mapArm(ev)
  )])
  scenarios.push([`tap.${name}`, (ev) =>
    Effect.map(
      Effect.tap(sources[name](ev), () => Effect.sync(() => ev.push("tap"))),
      mapArm(ev)
    )])
}
// Counter alignment: n identity maps sit between a sync source and the arm. Every inline hop
// counts, and every maxInlineSteps-th (32) returns to the loop (internal/effect.ts:762-768), so
// some offsets reach a loop top between the source and the arm and the rest do not.
for (let n = 0; n < 32; n++) {
  scenarios.push([`map.inline_chain.${n}`, (ev) => {
    let eff: Effect.Effect<unknown> = syncOk(ev)
    for (let i = 0; i < n; i++) eff = Effect.map(eff, (a) => a)
    return Effect.map(eff, mapArm(ev))
  }])
}

type Run = { readonly events: Events; readonly exit: string }

function sweep(make: Make): Array<Run> {
  const runs: Array<Run> = []
  for (let k = 0; k < MAX_K; k++) {
    const ev: Events = []
    const pending: Array<() => void> = []
    const scheduler = new Scheduler.MixedScheduler("async", (f) => {
      pending.push(f)
      return () => {}
    })
    const fiber = Effect.runFork(make(ev).pipe(
      Effect.provideService(Scheduler.MaxOpsBeforeYield, 1),
      Effect.provideService(Scheduler.Scheduler, scheduler)
    ))
    let step = 0
    let injected = false
    while (fiber.pollUnsafe() === undefined) {
      if (step === k) {
        ev.push("INT")
        injected = true
        fiber.interruptUnsafe()
      } else if (pending.length > 0) {
        pending.shift()!()
      } else {
        throw new Error(`stalled at k=${k}`)
      }
      if (++step > MAX_STEPS) throw new Error(`no exit within ${MAX_STEPS} steps at k=${k}`)
    }
    runs.push({ events: ev, exit: exitLabel(fiber.pollUnsafe()!) })
    if (!injected) return runs
  }
  throw new Error(`sweep did not reach an uninterrupted run within ${MAX_K}`)
}

const results: Record<string, Array<Run>> = {}
for (const [name, make] of scenarios) results[name] = sweep(make)
console.log(JSON.stringify(results))
