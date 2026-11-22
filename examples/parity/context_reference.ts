// Context reference for P02 slice C1 (docs/PARITY_PLAN.md): runs each Context getter scenario
// against the pinned Effect v4 and prints one JSON document. tests/test_context_value_parity.py
// runs the same scenarios on peffect.context and compares the rendered result (or thrown message)
// and the callback calls. Source-derived, not an upstream test port.
import { Context, Option } from "effect"

// An Option as {some: ...} / "none"; undefined as "undefined" so JSON keeps it.
function show(v: unknown): unknown {
  if (Option.isOption(v)) return Option.isSome(v) ? { some: show(v.value) } : "none"
  if (v === undefined) return "undefined"
  return v
}

type Calls = Array<string>
const counted = <B>(calls: Calls, label: string, f: () => B) => (): B => {
  calls.push(label)
  return f()
}

const A = Context.Service<number | undefined>("CtxRef/A")
const A2 = Context.Service<number | undefined>("CtxRef/A") // a second declaration of A's key
const B = Context.Service<number>("CtxRef/B")
const Blank = Context.Service<number>("")

const contexts: ReadonlyArray<[string, () => Context.Context<never>]> = [
  ["empty", () => Context.empty()],
  ["a1", () => Context.make(A, 1)],
  ["a_undefined", () => Context.make(A, undefined)],
  ["a1_b2", () => Context.make(A, 1).pipe(Context.add(B, 2))]
]
const tags = [["A", A], ["B", B]] as const

const grid: Array<[string, (calls: Calls) => unknown]> = []
for (const [cn, ctx] of contexts) {
  for (const [tn, tag] of tags) {
    grid.push([`get_option_${cn}_${tn}`, () => show(Context.getOption(ctx(), tag))])
    grid.push([`get_unsafe_${cn}_${tn}`, () => show(Context.getUnsafe(ctx(), tag))])
    grid.push([`get_or_else_${cn}_${tn}`, (c) => show(Context.getOrElse(ctx(), tag, counted(c, "orElse", () => -1)))])
  }
}

const scenarios: Array<[string, (calls: Calls) => unknown]> = [
  ...grid,
  ["get_present", () => Context.get(Context.make(B, 2), B)],
  ["same_key_reads_other_declaration", () => show(Context.getUnsafe(Context.make(A, 1), A2))],
  ["same_key_option_other_declaration", () => show(Context.getOption(Context.make(A2, 5), A))],
  ["blank_key_missing_message", () => Context.getUnsafe(Context.empty(), Blank)],
  ["ref_default_is_lazy_and_cached", (c) => {
    const R = Context.Reference<object>("CtxRef/R", { defaultValue: counted(c, "default", () => ({})) })
    const empty = Context.empty()
    c.push("start")
    const first = Context.get(empty, R)
    const option = Context.getOption(empty, R)
    return [Context.getUnsafe(empty, R) === first, Option.isSome(option) && option.value === first]
  }],
  ["ref_or_else_never_called", (c) => {
    const R = Context.Reference<string>("CtxRef/R", { defaultValue: counted(c, "default", () => "d") })
    return Context.getOrElse(Context.empty(), R, counted(c, "orElse", () => "else"))
  }],
  ["ref_provided_never_builds_default", (c) => {
    const R = Context.Reference<string>("CtxRef/R", { defaultValue: counted(c, "default", () => "d") })
    const ctx = Context.make(R, "p")
    return [Context.getUnsafe(ctx, R), show(Context.getOption(ctx, R)), Context.get(ctx, R)]
  }],
  ["ref_provided_undefined_is_some", (c) => {
    const R = Context.Reference<string | undefined>("CtxRef/R", { defaultValue: counted(c, "default", () => "d") })
    return show(Context.getOption(Context.make(R, undefined), R))
  }],
  ["ref_default_undefined_is_some", (c) => {
    const R = Context.Reference<undefined>("CtxRef/R", { defaultValue: counted(c, "default", () => undefined) })
    return show(Context.getOption(Context.empty(), R))
  }],
  ["ref_same_key_declarations_cache_apart", (c) => {
    const R = Context.Reference<object>("CtxRef/R", { defaultValue: counted(c, "default:R", () => ({})) })
    const R2 = Context.Reference<object>("CtxRef/R", { defaultValue: counted(c, "default:R2", () => ({})) })
    const empty = Context.empty()
    const r = Context.get(empty, R)
    const r2 = Context.get(empty, R2)
    return [r === r2, Context.get(empty, R) === r, Context.get(empty, R2) === r2]
  }],
  ["ref_same_key_reads_provided", (c) => {
    const R = Context.Reference<string>("CtxRef/R", { defaultValue: counted(c, "default:R", () => "d") })
    const R2 = Context.Reference<string>("CtxRef/R", { defaultValue: counted(c, "default:R2", () => "d2") })
    return Context.get(Context.make(R, "p"), R2)
  }],
  ["ref_raising_default_retries", (c) => {
    let failures = 1
    const R = Context.Reference<string>("CtxRef/R", {
      defaultValue: counted(c, "default", () => {
        if (failures-- > 0) throw new Error("boom")
        return "ok"
      })
    })
    const outcomes: Array<string> = []
    for (let i = 0; i < 3; i++) {
      try {
        outcomes.push(Context.getUnsafe(Context.empty(), R))
      } catch (e) {
        outcomes.push(`threw:${e instanceof Error ? e.message : String(e)}`)
      }
    }
    return outcomes
  }]
]

const results: Record<string, unknown> = {}
for (const [name, run] of scenarios) {
  const calls: Calls = []
  try {
    results[name] = { result: run(calls), calls }
  } catch (e) {
    results[name] = { threw: e instanceof Error ? e.message : String(e), calls }
  }
}
console.log(JSON.stringify(results, null, 1))
