# Parity ledger

P00 of `docs/PARITY_PLAN.md`: every public export, alias, interface/class member and option bag of
the upstream modules in scope, at vendor pin `289a53f7b1fc40049219c6e69022db2fb859c356`, with a
disposition per row. It is an inventory with dispositions, not a parity claim.

| File | Role |
| --- | --- |
| `docs/parity/extract.ts` | TypeScript compiler-API extractor (pinned `examples/parity` TypeScript 6.0.3, run with bun) |
| `docs/parity/inventory.jsonl` | Generated rows: header `{pin, typescript, modules: {name: sha256}}`, then one row per key |
| `docs/parity/ledger.toml` | Hand-written dispositions: module defaults, explicit rows, evidence |
| `scripts/check_parity_inventory.py` | Validator, regenerator (`--write`), candidate lister (`--candidates MODULE`) |
| `tests/test_parity_inventory.py` | Proves each check detects its drift, and the extractor's sensitivity on TS fixtures |

```sh
uv run python scripts/check_parity_inventory.py                 # full check; exit 1 on any error
uv run python scripts/check_parity_inventory.py --write         # regenerate inventory + table below
uv run python scripts/check_parity_inventory.py --candidates Effect   # audit hints, one row per key
uv run python scripts/check_parity_inventory.py --structural-only     # ledger only; NOT parity verification
```

The default run needs the vendor submodule at the pin, Bun, and `examples/parity`'s TypeScript.
If any is missing it exits 1 and names what could not run. `--structural-only` is the explicit
opt-out: it checks the ledger and summary against the committed inventory, prints a
`STRUCTURAL-ONLY ... This is not parity verification.` banner, prefixes the counts line, and
never reports pin, hash or export checks as done. A verifier step should use the default.

## What the validator checks

- **Pin and source drift.** Vendor `HEAD` equals the pin, and each module file's sha256 equals the
  inventory header. No vendor checkout is an error (`pin and hash checks cannot run`).
- **Export drift.** It re-extracts every module and reports added, removed and changed rows.
  Missing Bun, TypeScript or upstream source is an error (`export regeneration cannot run: ...`).
  CI has neither Bun nor the submodule today, so CI could run only `--structural-only`.
- **Compiler diagnostics.** The extractor exits 1 on any TypeScript diagnostic (options, global,
  syntactic or semantic) and writes nothing: an unresolved import or `export *` would otherwise
  drop exports silently. The pinned vendor compiles with zero diagnostics, so nothing is filtered.
- **Dual exports.** An `implemented` row needs separate `data_first` and `data_last`
  evidence. A Python method alone proves neither both call forms nor an accepted adaptation;
  omitted forms remain partial or proposed adaptations under D6.
- **Ledger records.** Duplicate tables or fields, unknown fields, unknown statuses, keys absent
  from the inventory, Python references that do not resolve in `src/peffect` (following relative
  imports), and evidence (`path::Class::test`, or `path#token`) that names no such test or text.
- **Status rules** (table below), module defaults, and a stale summary table.

## Statuses

| Status | Meaning | Requires |
| --- | --- | --- |
| `required` | Unaudited: in a ported module, nobody has decided yet | nothing; only a module default may hand it out silently |
| `implemented` | An auditor named the counterpart and the test that shows it | `python`, `evidence`; dual exports also need `data_first` and `data_last` evidence lists |
| `partial` | Counterpart exists, behavior or options differ | `python`, `note` |
| `missing` | No counterpart; a gap to port or reject | `note` (or a module default with `python = []`) |
| `adaptation-proposed` | Python expresses it differently; not yet accepted | `python`, `note` |
| `adaptation-accepted` | The user accepted that adaptation | `python`, `note`, `accepted` (who/where) |
| `decision-needed` | Blocked on a PARITY_PLAN decision | `decision = "D1".."D6"` |

A module default can only be `required` or `missing`, and `missing` only for a module with no
Python port. A newly discovered upstream export therefore lands as unaudited or missing, never as
implemented. Name matching (`--candidates`) is a hint for an auditor and never sets a status: v4
renames (`catchAll` became `catch`) produce no candidate, and a candidate can be a different
behavior with the same name.

## What the counts mean

The generated table below is the current count source. The checker reports explicit
dispositions separately from module defaults; neither is a behavioral completion percentage.

- **Inventoried** means the row exists and has a status, nothing more.
- **Structurally evidenced** means the cited test or text exists. The validator does not run it;
  pytest does, separately. It does not show the test covers the upstream contract.
- **Verified parity** is not counted anywhere. Proposed adaptations are not counted as verified.

## Inventory shape

Keys are `Module:name`, `Module:Ns.Inner`, `Module:Owner#member`, `#static m`, `#(call i)`,
`#(new i)`, `#[index:string]`, `#[Module.symbol]` (computed keys qualified by their declaring
module) and `#(shape)` for a type whose members cannot be enumerated (unions, primitives). Each
row records the source line, value/type/namespace space, `signatures` text, `options`, and
`binding`:

| Binding | Meaning |
| --- | --- |
| `dual` | `dual(...)`: data-first and data-last forms. Also follows exports bound to an internal `const x = dual(...)` (one level) |
| `inline-function` / `function` / `class` | implemented in the module |
| `binds:<file>#<name>` | re-binds an internal implementation |
| `call:<callee>` | built by a call, e.g. a factory |
| `alias:<export>` | another export of the same module under a second name |
| `declared:<file>` | member declared in another file (inherited) |
| `expression:<Kind>` | other initializer |

Member rows include inherited and computed keys (`[TypeId]`, `[Symbol.iterator]`,
`[Equal.symbol]`, ...). Call, construct and index signatures are rows. The extractor test compiles
fixtures covering each of these plus re-exports, `export *`, callables inside Effect/Promise and
the hop bound; it also asserts the extractor fails on unresolved `export *`, unresolved imports
and type errors. Breaking alias detection, the diagnostics gate or the wrapper walk turns it red.

### Extraction limits

- Options come only from parameters named `options`/`option`/`*Options`, object-literal
  parameters, or destructured parameters, including one level into a returned function (key
  `i>j.param`). The walk also follows a callable inside `Effect<...>` or `Promise<...>` (first
  type argument only), recorded in the path: `FiberSet:runtime` reports
  `0>0>Effect>0.options`. It stops after 3 hops (returned function or unwrapped container) and
  records `options: return chain not followed past 3 hops at <path>`; no vendor row hits that
  bound today. Other containers (Option, Layer, Stream, ...) are not unwrapped. Unions keep only the option-bag side; type parameters resolve through their
  constraint. A bag that resolves to nothing records `no properties resolved from X`. Every row
  carries the generic limit, so an empty `options` never means "takes no options".
- Inherited members do not repeat signatures; they record `signatures: not repeated; see
  <file>:<line>`.
- Namespaces recurse two levels. `#(shape)` rows record the declared type text instead of members.
- Behavior is not extracted: the inventory sees signatures, not what a function does on
  interrupt, defect or empty input. Those differences come from an auditor reading both sides.

## Module summary (generated)

Upstream modules ordered bottom-up for auditing: Cause, Exit, Scheduler, Option, Result, Filter, Duration,
Context, Clock, Console; then Fiber and Effect; then Scope, Ref, SynchronizedRef, Deferred,
Latch, Semaphore, Queue, Pull; then Layer, ManagedRuntime, Logger, Schedule, Cache, TestClock,
TestConsole. Unported: Random, Config, ConfigProvider, FiberSet, FiberMap, PubSub, Channel,
Stream, Sink, Tracer, Metric. The table is alphabetical.

<!-- parity-summary:start (generated by scripts/check_parity_inventory.py) -->
| Module | Exports | Members | Type-only exports | Explicit rows | required | implemented | partial | missing | adaptation-proposed | adaptation-accepted | decision-needed | Default rows with name candidate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Cache | 17 | 10 | 2 | 17 | 10 | 3 | 1 | 6 | 7 | 0 | 0 | 4 |
| Cause | 70 | 199 | 11 | 24 | 245 | 0 | 24 | 0 | 0 | 0 | 0 | 16 |
| Channel | 162 | 18 | 6 | 0 | 0 | 0 | 0 | 180 | 0 | 0 | 0 | 0 |
| Clock | 5 | 7 | 0 | 0 | 12 | 0 | 0 | 0 | 0 | 0 | 0 | 5 |
| Config | 34 | 18 | 3 | 0 | 0 | 0 | 0 | 52 | 0 | 0 | 0 | 0 |
| ConfigProvider | 20 | 45 | 2 | 0 | 0 | 0 | 0 | 65 | 0 | 0 | 0 | 0 |
| Console | 20 | 19 | 0 | 0 | 39 | 0 | 0 | 0 | 0 | 0 | 0 | 7 |
| Context | 30 | 83 | 7 | 6 | 107 | 0 | 6 | 0 | 0 | 0 | 0 | 4 |
| Deferred | 24 | 5 | 2 | 29 | 0 | 7 | 1 | 13 | 4 | 0 | 4 | 0 |
| Duration | 60 | 19 | 5 | 68 | 11 | 0 | 68 | 0 | 0 | 0 | 0 | 3 |
| Effect | 267 | 290 | 38 | 37 | 520 | 0 | 37 | 0 | 0 | 0 | 0 | 55 |
| Exit | 31 | 35 | 4 | 27 | 39 | 0 | 27 | 0 | 0 | 0 | 0 | 5 |
| Fiber | 14 | 25 | 3 | 4 | 35 | 0 | 4 | 0 | 0 | 0 | 0 | 12 |
| FiberMap | 19 | 8 | 1 | 0 | 0 | 0 | 0 | 27 | 0 | 0 | 0 | 0 |
| FiberSet | 14 | 8 | 1 | 0 | 0 | 0 | 0 | 22 | 0 | 0 | 0 | 0 |
| Filter | 30 | 2 | 2 | 0 | 0 | 0 | 0 | 32 | 0 | 0 | 0 | 0 |
| Latch | 11 | 8 | 1 | 0 | 19 | 0 | 0 | 0 | 0 | 0 | 0 | 19 |
| Layer | 55 | 47 | 11 | 0 | 102 | 0 | 0 | 0 | 0 | 0 | 0 | 23 |
| Logger | 25 | 8 | 2 | 0 | 33 | 0 | 0 | 0 | 0 | 0 | 0 | 6 |
| ManagedRuntime | 5 | 17 | 3 | 3 | 19 | 0 | 3 | 0 | 0 | 0 | 0 | 11 |
| Metric | 55 | 114 | 22 | 0 | 0 | 0 | 0 | 169 | 0 | 0 | 0 | 0 |
| Option | 68 | 34 | 8 | 47 | 55 | 0 | 47 | 0 | 0 | 0 | 0 | 3 |
| PubSub | 39 | 75 | 7 | 0 | 0 | 0 | 0 | 114 | 0 | 0 | 0 | 0 |
| Pull | 15 | 14 | 6 | 0 | 29 | 0 | 0 | 0 | 0 | 0 | 0 | 5 |
| Queue | 48 | 42 | 9 | 0 | 90 | 0 | 0 | 0 | 0 | 0 | 0 | 29 |
| Random | 9 | 2 | 0 | 0 | 0 | 0 | 0 | 11 | 0 | 0 | 0 | 0 |
| Ref | 17 | 4 | 2 | 0 | 21 | 0 | 0 | 0 | 0 | 0 | 0 | 16 |
| Result | 49 | 34 | 9 | 8 | 75 | 0 | 8 | 0 | 0 | 0 | 0 | 7 |
| Schedule | 41 | 25 | 9 | 0 | 66 | 0 | 0 | 0 | 0 | 0 | 0 | 24 |
| Scheduler | 5 | 9 | 1 | 0 | 14 | 0 | 0 | 0 | 0 | 0 | 0 | 3 |
| Scope | 16 | 16 | 5 | 1 | 31 | 0 | 1 | 0 | 0 | 0 | 0 | 25 |
| Semaphore | 12 | 9 | 1 | 0 | 21 | 0 | 0 | 0 | 0 | 0 | 0 | 21 |
| Sink | 81 | 54 | 7 | 0 | 0 | 0 | 0 | 135 | 0 | 0 | 0 | 0 |
| Stream | 248 | 25 | 11 | 0 | 0 | 0 | 0 | 273 | 0 | 0 | 0 | 0 |
| SynchronizedRef | 24 | 4 | 1 | 0 | 28 | 0 | 0 | 0 | 0 | 0 | 0 | 26 |
| Tracer | 21 | 87 | 10 | 0 | 0 | 0 | 0 | 108 | 0 | 0 | 0 | 0 |
| testing/TestClock | 9 | 13 | 3 | 0 | 22 | 0 | 0 | 0 | 0 | 0 | 0 | 15 |
| testing/TestConsole | 8 | 24 | 3 | 0 | 32 | 0 | 0 | 0 | 0 | 0 | 0 | 11 |
| **total** | 1678 | 1456 | 218 | 271 | 1675 | 10 | 227 | 1207 | 11 | 0 | 4 | 355 |
<!-- parity-summary:end -->

## Highest-risk discrepancies found so far

Each is a ledger row with its note; P01 corrects recovery election while broader API gaps remain.

1. **`Effect:catch` (partial).** Python's counterpart is `catch_all`, and name matching cannot
   find it because v4 renamed the API. P01 now matches upstream defect election for Fail+Die, preserving Fail(Done). Method and
   pipeable behavior are compared against the pinned runtime; full overload auditing remains open.
2. **`Effect:catchTag` (partial).** Upstream accepts an array of tags and an `orElse` handler;
   Python takes one class and neither option.
3. **`Deferred:done` (partial).** Upstream `done` is an alias of `completeWith` and accepts any
   effect; Python's `done` accepts only an `Exit`. Found by mechanical alias detection, as were
   `Context:get` = `getUnsafe` (throws on a missing service) and `Pull:filterDoneVoid` =
   `filterDone`, both still unaudited.
4. **Dual APIs (D6).** Upstream dual exports support two call forms. Python mostly ports the data-first method
   only, so `Deferred:succeed`, `fail` and `interruptWith` are `adaptation-proposed` until D6
   decides whether the data-last form is required.
5. **Deferred completion family (missing).** `complete`, `completeWith`, `die`, `dieSync`,
   `failCause`, `failCauseSync`, `failSync`, `sync`, `into`, `isDeferred`, `isDone`,
   `isDoneUnsafe`, `poll`.
6. **Cache.** `make` is partial (no `requireServicesAt`); `makeWith`, `refresh`,
   `invalidateWhen`, `values`, `entries` and `Entry` are missing. `get`, `getOption`,
   `getSuccess`, `has`, `set` and `invalidate` are dual upstream, so they are
   `adaptation-proposed` (D6) like Deferred's, with their tests kept as evidence of the instance
   behavior only.
7. **Unported and unaudited contracts.** The generated table tracks these separately.
   A name candidate is an audit hint, not evidence that the contract is implemented.

## Verification integration

- `.claude/skills/verify-peffect/run.sh` runs the validator in its default strict mode.
  `tests/test_parity_inventory.py` already runs under pytest and fails, not skips, without the
  vendor checkout, Bun or the pinned TypeScript.
- `docs/PARITY_PLAN.md` links this ledger from the P00 row.
- Decide whether CI gets Bun and the vendor submodule; without them CI can run only
  `--structural-only`, which cannot detect export drift.

For a dual export, `data_first` and `data_last` cite tests exercising each call form through
its listed Python counterparts. The checker resolves those citations; review must establish
that they prove the claimed forms. An implementation supporting both may be marked
`implemented`. An intentionally omitted form remains an adaptation requiring a disposition.
