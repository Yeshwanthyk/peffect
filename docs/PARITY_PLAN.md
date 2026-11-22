# Effect v4 parity implementation plan

Bring the areas in the bottom-up audit to explicit, tested parity with the pinned upstream
source, while retaining Python usability, runtime performance and the current quality checks.
This document plans the work. It does not mark the missing functionality implemented.

## Target and completion boundary

- Reference: `vendor/effect-v4`, commit `289a53f7b1fc40049219c6e69022db2fb859c356`.
  Vendor remains read-only. Compare against this version, not remembered Effect v3 APIs.
- Starting checkout: HEAD `1a286777a937af102a78d45f0ae59d929bd8ffba` plus the uncommitted
  Schedule, retry, Cache and HTTP composition work. Preserve that work. Its final verifier
  passed 1,084 tests; this is correctness evidence, not a performance baseline.
- Included: every area in the audit below, Random/jitter, Config/ConfigProvider, and the
  Stream/Channel/Sink, PubSub, tracing and metrics systems explicitly identified as missing.
- Platform HTTP/SQL integrations, distributed workflow/cluster/RPC, STM, and all unrelated
  upstream utility modules are outside this program. The HTTP example proves composition;
  it is not a port of Effect's platform HTTP package.
- Python containers, exceptions and Pydantic may implement an upstream capability without
  reproducing its TypeScript representation. Each adaptation needs an explicit mapping and
  preserved observable contract. A documented behavioral difference is still an open gap
  unless the user accepts it. Do not quietly remove a difficult API from the target.

Completion means every in-scope upstream export and option has a disposition, every required
capability has implementation and evidence, and no unresolved behavioral difference is
described as parity. Module presence or test counts alone cannot establish completion.

## Current inventory, bottom up

This is a module-level inventory with confirmed examples of omissions, not a complete
symbol-by-symbol ledger. Step P00 produces that ledger before any module is marked complete.

| Area | Responsibility | Current state and remaining work | Primary upstream source |
| --- | --- | --- | --- |
| Effect, Exit, Cause | Describe computation and its outcomes | Core interpreter exists. Correct mixed failure recovery; fill error/value/composition APIs including mapError, matchEffect and all; audit annotations and cause helpers. | Effect.ts, Exit.ts, Cause.ts, internal/core.ts, internal/effect.ts |
| Fiber, Scheduler | Execute, suspend, interrupt, supervise and publish | Strong tested base; audit remaining Fiber operations and runners, synchronous execution and callback APIs. | Fiber.ts, Scheduler.ts, internal/effect.ts |
| Context, Tag, Reference | Resolve scoped services and defaults | Provision/restoration exists; audit pick, omit, optional lookup, manipulation and service construction helpers. | Context.ts |
| Option, Duration | Optional values and time arithmetic | Useful subsets; enumerate remaining operations and Python equivalents. | Option.ts, Duration.ts |
| Clock, Console, test services | Replace time/output and drive deterministic tests | Main workflows exist; audit full Console interface, Clock and test-service options. | Clock.ts, Console.ts, testing/TestClock.ts, testing/TestConsole.ts |
| Scope, resources | Own lifetime and cleanup | Sequential/parallel close and scoped fibers exist; add Scope.use and audit resource acquisition options. | Scope.ts, Effect.ts |
| Ref, SynchronizedRef | Mutable state and serialized effectful updates | Broad coverage; prove remaining signatures, return values and interruption contracts. | Ref.ts, SynchronizedRef.ts |
| Deferred, Latch, Semaphore | Completion, gates and permits | Deferred lacks complete/completeWith, polling and helpers; verify full Latch/Semaphore contracts. | Deferred.ts, Latch.ts, Semaphore.ts |
| Queue | Backpressure, delivery and terminal drain | Broad operations exist; close export/option/typing gaps before using it as a streaming foundation. | Queue.ts |
| Layer, ManagedRuntime | Build shared services and own runtime lifetime | Layer lacks fresh, suspend, composition/recovery and tracing helpers; runtime is asynchronous today. | Layer.ts, ManagedRuntime.ts |
| Schedule, retry/repeat | Recurrence decisions and execution | Initial slice exists; add delay transforms, constructors and min/max/concat composition, then remaining driver options. | Schedule.ts, internal/schedule.ts, Effect.ts |
| Cache | Share lookups and retain completed values | Add makeWith, refresh, invalidateWhen, values/entries and lookup-time services; verify generation/TTL contracts. | Cache.ts |
| Pull | End-of-input distinct from failure | Completion subset exists; fill filters and matchEffect before stream composition. | Pull.ts |
| Logger | Route and format diagnostics | Basic logging exists; add formatting, adapters, batching and dependent tracing integration. | Logger.ts, Effect.ts |
| Random, Config | Random draws and validated settings | Not implemented. ConfigProvider and decoding/error distinctions are part of Config's scope. | Random.ts, Config.ts, ConfigProvider.ts |
| Larger missing systems | Background ownership, broadcast, streaming, observability | FiberSet/FiberMap, PubSub, Channel/Stream/Sink, Tracer and Metric need separate tested units. | Corresponding files under the pinned src directory |

All upstream paths above are relative to `vendor/effect-v4/packages/effect/src/`.

## Work order and dependencies

IDs identify delivery units, not completion claims. Split each unit into API-family changes
with their own red/green proof; do not implement a whole row and test only at its end.
The dependencies below are hard gates for the named unit. The rendered DAG groups some
branches for readability; this table is authoritative. [DAG source](PARITY_PLAN.viz) contains
all units and handoff edges; keep it synchronized with this table.

| Unit | Work and owned files | Depends on | Risk and acceptance evidence |
| --- | --- | --- | --- |
| P00 — Establish the contract and baseline | Inventory exports, overloads/options and tests from the named upstream modules. Record counterpart, status, adaptation, tests and remaining gaps in [the parity ledger](PARITY_LEDGER.md). Capture the current dirty-tree source hash and reproducible performance baseline. Existing anchors: docs/INVARIANTS.md, examples/parity/compare.py, tests/test_types.py, scripts/check_complexity.py. | None | A renamed Python method must not count as missing; an exported name must not count as behavioral parity. Audit aliases/class methods/options, not regex counts alone. Baseline verifier green; benchmark outputs validated. |
| P01 — Correct existing recovery semantics | core.py `_catch_all`, recovery helpers and their callers; cause.py only if necessary. Cover catch_tag and retry consistency without changing unrelated protocol. | P00 | Reproduce Fail+Die on Python and real vendor: upstream elects the ordinary Fail to Die. Test no handler call, retained Done behavior, pure interruption, first typed failure and merged causes. Isolated mutation makes regression red. |
| P02 — Complete values and service access | option.py, duration.py, context.py. Fill required operations through Python-native methods/operators where equivalent. | P01 | Missing vs Some(None), equality/hash, duration rounding/infinities, service replacement/restoration and R-channel inference. Generated boundary values plus positive/negative type fixtures. |
| P03 — Complete execution and concurrency APIs | core.py, fiber.py, scheduler.py, timeout.py. Value/error transforms, matching, all/traversal options, fiber operations and runner contracts. | P01 | Stack growth, cancellation landing, lost wake, failure order and accidental sequentialization. Real vendor differential, generated schedules, deep chains, cancellation sweeps and formal Update when protocol changes. Synchronous runners require decision D1 below. |
| P04 — Complete lifetime and coordination | scope.py, resources.py, deferred.py, latch.py, semaphore.py, ref.py, synchronized_ref.py, queue.py. Scope.use, Deferred completion/polling families and remaining audited options. | P02, P03 | Distinguish storing an Effect from evaluating it once; cleanup must retain its owner. Test complete vs completeWith using multiple waiters, unregistering, repeated close, reentry, permit conservation, drain and interrupted handoffs. |
| P05 — Complete service construction and runtime | layer.py, managed_runtime.py. Fresh/suspended layers, constructors, composition/recovery, memoization and runner integration. Tracing adapters land in P17. | P04 | Duplicate acquisition, incorrect memo lifetime, retained context, build/dispose races. Diamond dependencies, failed/shared builds, fresh acquisition, reverse release and weakrefs; R/E union type fixtures. |
| P06 — Complete clocks, console and test services | clock.py, console.py, testing/_clock.py, testing/_console.py. Close ledger gaps and preserve deterministic settling. | P04 | Live time leaking into tests, wrong argument capture, warnings retaining fibers. Upstream test ports and supplied-Clock checks; never use fixed sleeps/yields to hide races. |
| P07 — Add Random | Proposed random module and tests; existing context.py Reference and provide are the integration points. Port service, draw/range operations, seeded execution, shuffle/choice. | P02 | Endpoint inclusion, biased integer draws, shared seeded state and incompatible sequences. Numeric/string seed vendor vectors, bounds and per-run isolation. Resolve D2 before selecting implementation. |
| P08 — Complete Schedule and drivers | schedule.py, retry.py. modifyDelay/addDelay/map/tap/jittered; fixed/windowed/fibonacci/duration/during/once/cron; min/max/concat/concatResult; remaining retry/repeat options and schedule-driving APIs. | P06, P07 | Misread completion, shared state, delay drift and swallowed errors. TestClock exact timelines, controlled Random draws, independent runs, predicate order, fallback E/R types and real vendor output. Cron/time-zone prerequisite is D4. |
| P09 — Add configuration sources and decoding contract | Proposed config_provider module, decoder adapter and tests. Use existing Context/Layer to install providers; upstream ConfigProvider node/path model is the contract. | P02, P05 | Conflating absent data, invalid shape and I/O errors; implicit secret exposure. Environment-record and object providers first, nesting/case/fallback next, then dotenv/directory providers after D3. Explicit missing/invalid/source-error matrix. |
| P10 — Add typed Config | Proposed config module using P09. Scalar/schema constructors, collections, nesting, composition, option/default/fallback, redacted values and remaining ledger operations. | P09 | Defaults masking bad input, coercion drift, error-path loss and logging secrets. Compare raw input, decoded value, absence and error category with vendor. Positive/negative inferred types; bounded malformed-input generation. |
| P11 — Complete Cache | cache.py; existing observer and scope APIs. Exit-dependent TTL, refresh, conditional invalidation, collections, construction/lookup service modes. | P04, P05, P06 | Old generation overwrites new, duplicate lookup, incorrect failure TTL, retained fiber or last-waiter leak. Deterministic concurrent refresh/set/invalidate histories, creator/reader Clock cases, throwing callbacks, weakrefs and service-channel tests. |
| P12 — Add background collections and broadcast | Proposed FiberSet/FiberMap/PubSub modules over public fiber/Scope/Queue contracts. | P04 | Orphaned work, replacement races, subscriber loss and unbounded buffering. Replacement and scope-close scenarios; subscription backpressure, shutdown and cancellation with multiple subscribers. |
| P13 — Finish Pull and settle stream execution | pull.py plus an architecture decision for proposed Channel/Stream/Sink modules. Fill Pull filters/matching; map typed completion, leftovers, scope ownership and backpressure. | P04 | Losing real errors alongside Done; producer outliving consumer. Vendor-derived completion/leftover cases; decision D5 closes before P14. |
| P14 — Implement Channel contract | Proposed Channel module following P13's accepted design. Constructors, composition, effects and interruption/finalization. | P13 | Hidden buffers, recursive execution and finalization gaps. Real iterator/resource source, early stop, failure/cancel propagation and bounded retained data. If Channel is implemented through another representation, its observable API remains in scope. |
| P15 — Implement Stream | Proposed Stream module: constructors, transformations, effectful/concurrent operators, queue/PubSub adapters, scheduling and collection/running operations by API family. | P08, P12, P14 | Eager consumption, lost backpressure, wrong ordering and upstream resources left open. File and loopback HTTP sources, slow consumers, finite/infinite streams, failure and cancellation at every suspension. Throughput and peak retained memory. |
| P16 — Implement Sink | Proposed Sink module: folding, collecting, effectful consumption, leftovers and stream integration. | P15 | Dropped/duplicated leftovers and failure to stop upstream. Chunk-boundary generated cases plus a real file/HTTP pipeline. Match vendor results and cleanup events. |
| P17 — Complete observability | logger.py and proposed tracer/metric modules. Complete formatters/adapters/batching first; context/span propagation and metrics next; finish Layer/Effect tracing helpers. | P05, P06, P12 | Changed application outcomes due to diagnostics, wrong parent span, dropped flush or retained context. Captured output, concurrent span trees, failed/interrupted effects, scoped flush and metric update tests. Enabled/disabled overhead measured separately. |
| P18 — Integrate application contracts | examples/http_worker.py, examples/parity and new runnable examples only where the current one cannot exercise a capability. Wire typed configuration and seeded jitter, refresh, background ownership, streaming and telemetry. | P08, P10, P11, P16, P17 | Units pass alone but disagree on resource lifetime, timing or services. Real loopback requests and file streams; bounded work, exact outcomes, no surviving tasks/sockets, deterministic injected failures. |
| P19 — Close the ledger and teach bottom-up | Reconcile every in-scope row, docs/INVARIANTS.md, docs/ROADMAP.md, lessons and AGENTS idioms. Independent review and final performance comparison. | P18 | Stale claims or unsupported parity. Every row links implementation/type/runtime evidence or a user-approved adaptation; no undecided rows. Each layer has a walkthrough against its vendor counterpart. |

## Parallel execution and ownership

One integration owner controls shared exports, pyproject/lockfile, type-fixture numbering,
complexity policy, verifier scripts and contract docs. One kernel owner controls core.py,
fiber.py and cause.py. A feature author requests a missing kernel contract rather than widening
the boundary allowlist locally. Feature-local tests belong to their author.

After P01, P02 and P03 can run independently under those ownership constraints. After P04,
P05, P06, P12 and P13 can proceed in parallel. P07 can start once P02 passes. The Schedule,
Config, Cache, streaming and observability branches then join at P18. Authors working in the
same file serialize even when their conceptual tasks are independent. A cross-cutting fix
invalidates affected evidence and causes dependent checks to rerun.

No workers are launched by this document. Before a writer program starts, present its owned
paths, order, model and effort under the repository delegation rule. Use the user's selected
Opus implementation and Sol verification preferences if still current and available; reread
the installed routing table and capabilities at dispatch time. Reviews use a different author.

## Proof required for every implementation unit

1. Read the pinned implementation and upstream tests, including options, error handling,
   timing and type variance. Update the ledger for the exact API family being changed.
2. Write a failing contract test or paired vendor scenario before fixing a known difference.
   Use public entry points; white-box scheduler control is allowed when proving interleavings.
3. Implement in the style of the existing module. Keep ownership explicit, publish state before
   callbacks that can reenter, preserve laziness and avoid redundant wrappers/state.
4. Add positive and negative A/E/R type fixtures. Verify incompatible callers are rejected,
   not merely that one broad annotation compiles. Test exact Never and mixed-union cases.
5. Run focused tests and the real consumer path. Then run the full verifier, record evidence,
   and check mutations when the changed contract requires sensitivity evidence.
6. Measure changed hot paths against the frozen baseline and previous accepted unit. Resolve
   material regressions or obtain an explicit tradeoff decision; never remove functionality
   or weaken an assertion to improve the number.
7. Review the whole callback/state family and diff, then update the lesson and invariants.
   A completed unit is usable and verified before another unit depends on it.

### Verification matrix

| Contract | Procedure and oracle | Pass condition |
| --- | --- | --- |
| Entire library | `.claude/skills/verify-peffect/run.sh` | Every step exits zero; preserve its evidence directory. Includes the real loopback HTTP demo, parity, pytest, full-tree Ruff, Pyright and boundaries. |
| Differential behavior | Extend `examples/parity/compare.py` scenarios using the actual pinned TS runtime and Python implementation | Same values, normalized documented error categories, event order and cleanup. Never normalize away a semantic difference. |
| Types | `uv run pytest -q tests/test_types.py` and full `uv run pyright` | Positive fixtures retain exact intended types; each negative fixture fails for its intended reason. |
| Kernel protocol | Read formal skill Update, run main and every Break config, then `uv run python scripts/check_mutations.py` | Main rules and linked tests hold; each deliberate break goes red; isolated runtime mutation is killed. State model bounds explicitly. |
| Concurrent ownership | Existing OperationScheduler/interrupt sweeps and Hypothesis suites, extended for each state machine | Each reservation has one owner, each completion publishes once, cancellation detaches correctly, cleanup ends. Keep minimized failing histories. |
| Parsing/configuration | Generate nested objects, environment strings, missing paths, invalid shapes and injected source failures through real provider/decoder APIs | Correct distinction among success, absence and failure; no unexpected exception or sensitive value leakage. Freeze example/size/time budgets with the target before running a campaign. |
| Retention | Weakrefs plus repeated acquire/use/release and canceled-consumer scenarios | Completed entries/tasks/scopes release owned objects; intentionally retained values are identified separately. |
| Code quality | `uv run ruff check .`, Pyright, `scripts/check_boundaries.py`, `scripts/check_complexity.py`, pipe signature checks, delegated diff gate | No new blanket suppressions or unexplained ceiling increases. New file inventories are reviewed; numeric metrics do not substitute for design review. |
| Performance | P00's repeatable benchmark runner, outputs checked before timing | Report correctness, median/range, environment, retained memory and workload. Compare equivalent completed work; inconclusive runs cannot certify no regression. |

### Performance baseline and acceptance

No performance claim has yet been measured for this program. P00 must create a reproducible
runner (proposed `benchmarks/` paths are not existing tools) and record exact Python/runtime,
hardware, dependency versions, source hashes and workload parameters.

Measure synchronous map/flat_map/gen chains; async suspend/resume and deep wake chains;
fork/join/cancellation/finalizers; bounded queue producer/consumer throughput and latency;
semaphore contention; Context lookup/provide; Layer shared builds/disposal; Cache hot hits,
misses and contended lookups; Schedule stepping/retries. Add streaming throughput/peak memory
and logging/tracing enabled/disabled cost when those features land. Pair microbenchmarks with
the HTTP worker and later streaming pipeline so a local gain does not hide end-to-end cost.

Use at least five alternating before/after runs as required by the benchmark-checklist skill,
with warmup policy fixed and all work awaited. Record success/error counts and outputs; cached
or failed work must not masquerade as faster successful work. Profile separately from reported
timing. Python-versus-TypeScript throughput is descriptive; Python-before/after is the regression
comparison. Establish tolerances from observed noise and workload needs at P00, rather than
inventing an arbitrary percentage here. A repeatable regression outside that tolerance blocks
the affected unit until fixed or explicitly accepted. Do not make noisy shared-runner timing a
mandatory CI gate without first establishing reproducibility.

### Durable quality rules

Keep current lint, typing, boundaries, pipe contracts and complexity checks. Add mechanical
rules only for a demonstrated recurring mistake with a low-false-positive detector and a
test that proves the detector catches it. Use behavioral regressions for callback ownership,
error election, lazy allocation and cancellation, rather than grep-style approximations.
Review slots/final, casts, identity equality, API keyword changes and comment usefulness against
callers. Do not mandate them everywhere or delete tests merely for inspecting internals.

## Decisions that must close before dependent implementation

These choices do not block P00 or the confirmed P01 fix. They need a concrete design/probe
before their dependent API family starts; no silent fallback counts as parity.

| Decision | Proposed direction and remaining question | Blocks |
| --- | --- | --- |
| D1 — Synchronous runners | Define exactly which effects may complete synchronously, what happens on async suspension and inside a running asyncio loop. Preserve upstream observable failure semantics without nesting event loops. Prototype before selecting implementation. | Synchronous portion of P03 and ManagedRuntime runners in P05 |
| D2 — Seeded Random | Target upstream seed-to-sequence parity, including numeric/string seeds and integer boundaries. Verify JS integer semantics and licensing attribution before porting ISAAC; using Python random is not assumed equivalent. | P07 seeded operations and final P08 jitter differential |
| D3 — Config decoding and sources | Use Pydantic for Python schema validation, with an explicit adapter for absence/coercion/error paths and secret redaction. Specify filesystem ownership/cancellation for dotenv and directory sources; no whole platform port by implication. | P09 decoder/file providers and P10 |
| D4 — Calendar schedules | Determine the smallest faithful Cron/time-zone dependency or Python adapter from vendored behavior. Specify DST, invalid expressions and next-occurrence semantics. | Cron family within P08; other Schedule work may proceed |
| D5 — Streaming representation | Evaluate the existing Pull+Queue proposal against Channel APIs, chunk/leftover contracts and backpressure. Choose the execution representation with a small real-source prototype and retention evidence. Full Channel behavior stays in scope. | P14–P16 |
| D6 — Observable Python adaptations | Symbol ledger identifies TypeScript-only typing, inspection protocols and host-specific Console/runners. Decide explicit equivalent or accepted exclusion per row, not a broad exemption. | Final parity acceptance P19 |

## Delivery and learning

Keep `docs/ROADMAP.md` as the broad roadmap; this is the parity execution plan. Link the
symbol ledger, measured evidence and unit status here as they are produced. Commits and
publication follow the user's shipping authorization; this plan performs neither.

For every completed layer, teach: the problem, its state owner, a successful call, a failed or
interrupted call, the TypeScript implementation, the Python adaptation, and the proof limits.
Build the diagrams cumulatively from Effect/Cause through Fiber, services, lifetime,
coordination, Layer, retries/cache, configuration, streaming and observability. Finish with
one application traced through every relevant layer. Examples in DESIGN.md are design intent
until their APIs are present; they are not proof that an operation exists.

## Plan status

- Source-backed module audit and confirmed recovery mismatch: complete.
- Dependency plan and verification requirements: recorded here.
- Execution authorized: Opus implements and Sol independently verifies; continue through the
  complete in-scope DAG, preserving performance and code quality.
- P00 tooling is implemented and reviewed: strict inventory reconstruction, explicit evidence
  for dual forms, checked benchmark timings and required runtime metadata. Full verifier:
  `/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T161005Z-95249`.
  Fresh five-run baseline captured at `/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-bench/20261117T161049Z-251`; tolerances remain provisional. Semaphore contention exceeded the noise threshold.
- P01 correctness is integrated and independently reviewed: 16 vendor differential scenarios,
  22 recovery tests, and the full 1,177-test verifier passed. Final evidence:
  `/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T161944Z-7657`.
  The five-round alternating comparison is inconclusive: provisional baseline and noisy/overlapping
  measurements; no workload classified slower beyond noise. Evidence:
  `/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-bench/20261117T162308Z-9453`.
  Performance acceptance remains open; this does not block independently verified feature work.
- P02 S1 adds 23 Option operations; S2a adds 18 iteration, pairing and lifting entries.
  Independent review corrected filter identity and unsound to_refinement narrowing.
  Option rows remain partial for call forms, representation, equality/hash and typing gaps.
  Result-dependent operations and S2b/S2c remain queued.
- P03 S1 adds 13 transform/matching methods with positive and negative type checks.
  Inline Sync, pure continuation and Exit delivery are integrated. The scheduler oracle now
  covers map_both as well as matching, map, tap and the 0–31 inline counter offsets.
  Independent review found map_both's extra boundary; its two new scenarios failed before
  correction and pass afterward. All 221 transform tests pass.
  Full integrated verifier: 1570 tests, all 14 steps pass:
  /var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T182151Z-43332
  Formal model: 3513 states, all eight rules hold, all nine Break configurations go red,
  and the isolated child-wait mutation is killed. The model abstracts the inline counter;
  runtime comparisons cover selected delivery histories.
  Next: performance comparison, then filtered recovery, traversal, fiber/timeouts and runners.
  P04–P19 remain queued; shared integration files remain coordinator-owned.
- No full-parity, no-regression or arbitrary-interleaving proof is claimed.

### Integration checkpoint — 2026-11-17 12:45 Toronto

Option S2a adds 18 entries (including the void value). Independent Sol review found
unsound to_refinement narrowing; the coordinator replaced its unsupported TypeIs result
with bool and added a negative fixture. Option and type-contract suites pass together:
166 tests. The ledger has 90 explicit rows and 1,773 unaudited rows; these are structural
counts, not completed parity. The Option complexity update has a whole-family rationale
in untangle-log.md.

The Opus kernel writer hit its provider rate limit with a partial inline-delivery patch.
No replacement model is authorized yet. Preserve its core/fiber edits and new inline
reference/tests. Remaining work includes correcting the Level test-service call,
comparing Success values by payload rather than identity, the TypeScript zero-argument
callback, Ruff formatting, reviewed kernel complexity policy, formal Update/model and
sensitivity proofs, then an independent Sol review and performance comparison.
Do not mark the kernel slice complete from the previous green verifier.

Current combined verifier:
 /var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T174341Z-13996
1562 tests passed, 4 failed (complexity plus three unfinished inline-test cases).
parity_ts, pytest, ruff and pyright are red; remaining steps passed.


### Kernel integration checkpoint — 2026-11-17 13:23 Toronto

The rate-limited Opus run was retired; user-authorized Sol completed its partial patch.
A separate Sol reviewer found map_both's success-arm scheduling mismatch. The coordinator
fixed it using the existing Sync and match continuation, added two differential scenarios,
and verified red then green. Added suppressions were removed; delegated-diff gate passes.
The old 12:45 checkpoint above is historical and no longer describes the current blockers.

Ledger: 103 explicit dispositions, 1,760 unaudited rows. These counts do not establish
behavioral parity. The five-round alternating comparison with the saved pre-P01 source completed.
Evidence: /var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-bench/20261117T182243Z-44648
Output: /tmp/peffect-integrated-parity-benchmark.log. No workload was classified slower;
several comparisons were inconclusive from spread or overlapping ranges. The provisional
baseline makes the overall result inconclusive (exit 3). This covers combined changes,
not an isolated kernel speedup, and no profiling attribution or general no-regression
claim is made. All timed repetitions passed the harness's output/count checks.


### Result prerequisite — scope

The Option-dependent Result value slice now provides get_success,
get_failure, or_else_result, partition_map and filter_map. Result and Filter now have their
own upstream inventory sections: 115 additional contracts. Result starts unaudited;
Filter is missing because the Option implementation uses an inline callable annotation.
This expands the inventory from 3,019 to 3,134 rows across 38 modules; it does not increase
verified parity. Result generator support, remaining Result/Filter APIs, Option do-notation
and algebra remain open. Independent review and integrated verification follow implementation.


### Result integration — 2026-11-17

Result constructors, guards and getters plus five dependent Option operations are implemented.
The coordinator read the value and conversion families, added measured policy entries (30
source files), wired typetests/result.py and added negative cases 194–207. The delegated diff
gate passes with no new suppressions. The ledger has 116 explicit dispositions; the new rows
remain partial: independent Sol review found no semantic or typing defect in this slice,
with 224 focused runtime tests and nine type-contract checks passing. The first integrated
verifier passed 1,637 tests but caught two B018 bare reads in negative type fixtures. Those
now assign their reads to variables. The corrected full verifier passes all 14 steps,
including 1,637 tests, full-tree Ruff and Pyright. Evidence:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T184006Z-68105. Duration is the next read-only shape; remaining
Option generator/algebra and full Result/Filter APIs stay in scope.


### Duration unit slice — integrated

Opus implemented 16 constructors, predicates, sign operations, conversions and safe wrappers.
The coordinator reviewed the complete numeric dispatch family, added measured complexity policy
entries and five negative type cases (208–212), and wired typetests/duration.py. Existing numeric
abs calls explicitly use builtins.abs. The ledger now has 132 explicit dispositions; the 16 new
Duration entries are partial, not complete Input or representation parity. Sol's scoped review
found no actionable defect. Full verifier: 1,685 tests and all 14 steps passed, including
full-tree Ruff and Pyright. Evidence:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T185211Z-86071.
Opus is implementing the next arithmetic slice (divide, divide_unsafe, times) in the same four
owned paths. Input forms, ordering, ISO parsing, protocol mapping and algebra remain open.


### Duration arithmetic — integrated

Divide, divide_unsafe and times are integrated with negative fixtures 213–216 and reviewed
complexity policy. The independent Sol review found no numeric defect and confirmed the
integer-fast-path mutation is equivalent for output values. The 2,100-cell vendor grid does
not establish allocation-identity parity: shared zero/infinity constants, data-last forms and
Python bool factors remain open in the three partial ledger entries. The full verifier passes
all 14 steps (including full-tree lint/types); evidence:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T190155Z-1211.
U2 expanded inputs have since been implemented; the integration checkpoint below tracks their
review. Ordering, ISO support, protocols and algebra remain queued.


### Duration Input design — integrated and reviewed

Callers may pass `sleep((1, 500_000_000))`, `sleep([1, 500_000_000])`,
`sleep({"seconds": 1, "nanoseconds": 500})`, or `sleep(Nanos(500))`; a bare `500`
continues to mean milliseconds. These calls are implemented and covered by live-consumer tests; independent review found no actionable issue.

Selected shape: widen Input in duration.py with existing frozen Nanos, a two-element float
tuple, a float list (length validated at runtime), and a total=False DurationObject TypedDict
with read-only optional numeric/None fields. The existing decoder owns validation and numeric
normalization; Clock, Cache, Schedule, timeout and TestClock retain their single decoder path.
No new service, mutable state owner or input-adapter module is needed.

Alternative: a new BigInt wrapper and typed-tuple-only API would keep DurationValue separate
from Input and enforce tuple arity statically, but would duplicate the existing nanos carrier
and require callers to convert JSON arrays. Reusing Nanos and accepting lists avoids those costs.
Tradeoff: Nanos becomes a supported input while Millis remains a representation case, and list
length requires runtime checks. Invalid bool/nonnumeric components are rejected; upstream's
out-of-type coercion behavior remains an explicit open adaptation. Dict-only objects and None
for undefined likewise remain mappings to audit, not accepted parity exceptions.

Proof must include decoder bit-pattern/exact-nanos comparisons, downstream public calls for
each consumer, type acceptance/rejection, mutation sensitivity and an independent review.
Opus owns the same four Duration source/test/type/reference files; parent owns integration.


U2 integration: policy and decoder family reviewed; maximum cognitive score falls to 9.
Negative fixtures 217–222 cover malformed tuple/object/carrier types. The ledger records
12 input/field/decoder rows as partial and retains validation/representation differences.
All 14 full-verifier steps passed after shared integration; Sol found no actionable U2 issue.
Evidence: /var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T192350Z-41808.
Opus is preparing a read-only ordering/match_pair shape, with ISO support next in dependency
order. No ordering or ISO implementation is counted as delivered.


### Duration ordering — implementation started

The U4 shape is approved: promote the existing pair matcher to public `match_pair`, migrate
its arithmetic/equality callers to Duration-valued infinity callbacks, and add four comparisons,
min/max, clamp and between. Keep vendor Duration-only inputs, first-argument selection on ties,
and bound identity for clamp. Keyword-only bounds and data-first forms stay partial mappings.
Opus owns the existing four Duration implementation/test/type/reference paths; parent owns
shared integration and Sol supplies independent review. U5 follows as parts → format_iso →
from_iso after U4 verification. ReducerSum and CombinerMin/Max remain required pending their
algebra dependencies; they are not excluded from the complete-parity goal.


### Duration ordering — verified checkpoint

U4 is integrated with negative fixtures 223–230, nine partial ledger dispositions and
reviewed complexity totals 192/212 (maxima 9/9). Independent Sol review found no actionable
issue, including callback union types, infinity callback migration and tie identity.
All 14 full-verifier steps pass:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261117T193302Z-54695.
The delegated-diff gate passes. The HTTP example demo and tests pass after the reported broad
format command; without an immediate pre-format snapshot, exact formatting-only attribution
is not proven. U5 shape is being refined before implementation.


### Duration parts and ISO — implementation started

U5 is approved in the same four owned Duration files: mutable float-valued Parts, parts,
format_iso, from_iso and reuse of parts in human format. Exact bigint ISO output stays separate
from Number-like parts; chunked decimal conversion avoids Python's digit limit without changing
process-global settings. The oracle checks signed zero, infinity, safe-integer transitions,
ASCII/newline parsing and huge exact values. Round trips compare against upstream normalization,
not the original Duration representation. Opus implements; parent integrates and Sol reviews.


U5 integration: the shared complexity policy passes at217/237, maxima 9/9; negative fixtures
231–235 and three partial ledger dispositions are wired. Full verifier and independent Sol
review are running. Non-string from_iso coercion stays outside the typed contract and explicitly
open. Opus is auditing remaining Duration rows and preparing a protocol shape read-only.


U5 independent Sol review passed. The first integrated verifier passed pytest/types but caught
five unused local names in parent-added negative fixtures; names now use the established
underscore convention and the full verifier is rerunning. U6 string/JSON and equality/hash
audit scope is approved; the worker may read/probe now and waits for U5 green before edits.
Python hash proof requires equal values to share a hash, never collision-free unequal values.


### Duration parts and ISO — verified checkpoint

U5 independent review found no actionable issue. After fixing parent-added negative-fixture
unused names, all 14 verifier steps pass, including full-tree Ruff and Pyright:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261118T015210Z-1909.
The ISO source is unchanged since review. Non-string coercion and Option representation stay
explicit gaps. U6 may now implement the approved string/JSON slice and equality/hash audit.


### Duration string and JSON — integration checkpoint

U6 source and type fixtures are integrated, with negative blocks 236–238 and six partial ledger
rows for string/JSON, Equal/Hash and plain Order/Equivalence mappings. Complexity totals 225/245
keep maxima 9/9. Full verifier and independent Sol review are running. Opus is preparing the
remaining existing-API audit and Unit/protocol shape read-only; algebra remains required.


### Duration serialization — verified checkpoint

U6 independent review found no actionable defect. The equality grid contains 58-by-58 selected
pairs, not 60-by-60; selected foreign values agree, but an arbitrary foreign object's left-hand
__eq__ controls its own answer. Hash proof is equal implies equal hash, not collision freedom.
All 14 verifier steps pass at:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261118T020013Z-11740.
The delegated-diff gate passes. Remaining protocol/type/algebra rows and existing-API audit
are still open; Opus is preparing their next bounded shape read-only.


### Duration existing API audit — integration checkpoint

U7 adds the exact 16-literal Unit alias and differential coverage of predicates, match,
constructors, sum and subtract. Shared constant identity remains an explicit gap. The parent
added negative type cases 239–240 and 19 partial ledger dispositions; strict inventory
regeneration and the delegated-diff gate pass. The integrated verifier passed all 14 steps; evidence:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261118T022433Z-24525.
Independent Sol review passed: 173 focused tests and the Duration type fixture. The full verifier passed 1801 tests. Protocol, representation and algebra gaps remain open. Next is a read-only Context audit and implementation shape.


### Context lookups — implementation decision

The first Context slice adds pure unsafe, optional and fallback getters, plus typed
`Users.get(ctx)` following `Tag.context`. The classmethod binds the required service before
checking the context; the proposed module function accepted an empty context in a Pyright
probe. This Python call-shape mapping remains partial pending independent review and D6.
Reference getters accept an empty context and reuse lazy per-declaration defaults.

Later slices retain pick/omit/add-or-omit and variadic merge typing as open design work.
The logger's eager `dict.get(key, Reference.default())` bypasses the default cache; fix it
through a public lookup path after the Context slice, with default-call-count evidence.
Existing zero-argument Tag.use remains unchanged. No Context capability is dropped.


### Context lookups — review checkpoint

C1 implementation reports 36 vendor scenarios passing. The parent wired the Context
positive fixture and negative cases 241–244. Integration is held for independent review of
the new module WeakKeyDictionary cache and the extra Some allocation in effect lookups.
The approved shape required shared lazy defaults, not a new cache owner; no performance
or retention improvement is accepted from the current report. Policy and invariant updates
will follow the reviewed implementation. Existing class-owned-cache invariant is not yet
updated to endorse this change.


### Context cache review correction

Independent review confirmed a retention regression in the proposed weak-map cache when a
default references its declaration. The parent restored class-owned caching; both direct and
nested back-reference tests failed before and passed after. Evidence: /tmp/context-cache-red.log
and /tmp/context-cache-green.log (53 focused tests). Complexity is 34 branches / 37 cognitive,
with existing maxima unchanged. Four getter rows remain partial. Integrated verification is
running; the extra Some allocation on effect lookup remains unmeasured performance work.


C1's first integrated run passed runtime tests and Ruff but failed Pyright on protected
cache-field access from the module helper. Cache access now lives in the public
Reference.get_default_value classmethod, retaining declaration ownership and lazy retry.
The helper follows the existing Reference.default classmethod and also supplies a cached
read for the queued logger fix. No suppression was added. Complexity stays 34/37 with
unchanged maxima; the function inventory now includes this method. The full verifier is
rerunning after this correction.


C1 final integrated verification passed all 14 steps after the cache correction:
/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261118T024146Z-42402.
The next read-only shape covers Context guards and the logger cached-default fix.
The extra effect-lookup allocation remains an explicit performance follow-up.

### Bounded core pass — completed bounded delivery

The user narrowed the next delivery to Cause/Exit, Effect composition, Fiber/Scheduler/runners,
and Context/Scope, using Sol 6.2 workers and independent reviews, then a stop and recap.
This is an important-contract pass, not complete parity across every inventoried export.

Cause/Exit adds synchronous inspection and transforms, arbitrary defect payloads and
ordered duplicate-preserving mapping. Review exposed mutable shared Exit.void and Cause
combination deduplication; public Success.value is now read-only, and combination deduplicates
both inputs while preserving empty-side identity. Interruptor sets verify membership only;
first-seen iteration order, annotations, brands and exact upstream equality remain open.
Persisted pickles from the old writable Success slot are not migration-compatible; no repository
consumer or persistence contract was found. Current pickle round-trips were reviewed.

Filtered recovery adds catch_if, tuple catch_tag with fallback and ordered catch_tags cases.
Independent review passed the runtime comparison and channel typing. The new methods retain
source E; the legacy pipeable exclusion remains limited for multiple Fail reasons. Positive
fixtures and five negative cases now participate in the ordinary type suite without suppressions.

Context snapshots and Scope lifetime operations passed the independent runtime review.
The review found that a generic type[T] helper can turn a union of tag classes into a false
claim that both services exist. New capture_context therefore returns Context[Never], and
add_to preserves only the input membership. The existing Tag.context constructor admits a
related generic-union claim; this remains an explicit type-system gap, not accepted parity.
Scope use restores the outer context before closing with the body's actual Exit.

Fiber collections, handles and async/callback/synchronous runners are implemented and
independently reviewed. Collections preserve order and support discard; join observers detach
on failure or cancellation. Reentrant bounded traversal reserves admission before user code,
preventing duplicate execution and lost failure. This deliberately fixes a bug reproduced in
the pinned vendor, so it is a documented divergence rather than exact parity.

AsyncFiberError carries unfinished work that callers can await or interrupt. Sequential loop
handoff validates the live dependency graph before assigning ownership, including traversal
workers, racers and shared managed builds. Queued tasks transfer by owner; unrelated daemons
remain held for later explicit adoption. Adopted tasks remain on the original dispatcher's
per-loop ready queue, so flush and scheduled callbacks preserve priority, FIFO and at-most-once
execution. Repeated cancellation detaches the departing Python waiter's observer.

The final independent review passed 139 focused tests and eight public-API probes, including
red-before-green flush regressions, shared builds, racers, daemon isolation and cross-loop
rejection. Integrated verification passed all 14 steps at
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261118T053239Z-53238`.
The final runtime repair evidence is
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-adopted-flush.Fs0u9V`:
119 focused tests, 143 deep tests, the formal kernel check and 24 linked tests, nine expected-red
formal breaks, and the child-wait mutation check. The formal model covers the kernel protocol;
dispatcher ownership, traversal admission and loop transfer rely on runtime evidence.

Shared exports, positive fixtures, negative fixtures, complexity policy and ledger are
integrated. This closes the four approved slices and stops further implementation. It does
not establish complete core or library parity: data-last forms, annotations, brands, the
legacy typing gaps above and other inventoried omissions remain open. Simultaneous adoption
from two loops is unverified; the supported handoff contract is sequential. Asyncio-bound
registration needs an active loop, and a sync park does not imply cleanup has finished.
Performance evidence remains provisional; it is not an accepted baseline or a general
performance guarantee.

### Core call forms and metadata — integration in progress

The user approved a further Sol 6.2 medium pass for data-last forms, annotations, brands
and legacy typing gaps. Cause/Exit metadata and core call forms are implemented, but
this pass is not accepted as complete parity. Parent integration migrated exhaustive
catch_tag callers to catch_all or explicit domain dispatch and registered both new
positive type fixtures. The focused integration run passed 143 tests.

Independent review exposed spoofable mapper dispatch and annotation reader identity.
Nominal dispatch now follows the native guards; reason reads allocate fresh wrappers
sharing the backing map, and aggregate reads allocate both a fresh wrapper and map.
The live Bun oracle now checks these identities. Payload annotation carryover remains
an observable open gap; neither hidden payload mutation nor a retaining global cache
is accepted as its replacement.

The Context declaration-identity prototype failed review: same-name aliases and a
noncooperative mixin can forge membership. It remains scratch-only. The core owner is
repairing broad-callback error-channel widening before handing core.py to the runtime
owner. Runtime frame annotation propagation and remaining runner forms are approved;
fiber/scheduler/managed_runtime work may proceed independently. A fresh review and
full integrated verification remain required after those changes.

Independent callback repair review passed: broad callbacks preserve exact source E,
and ten incompatible inline/prebound calls were rejected. The subsequent explicit
TagBinding scratch design still failed mixin and mutable-key provisioning probes; it
remains outside production pending enforcement at the declaration and lookup boundary.
Cause/Exit equality now compares effective empty metadata by value for Fail/Die and
backing-map identity for Interrupt, including wrappers sharing one map. Two regressions
failed before the repair; the live vendor differential and 47 focused tests passed after.
Annotated pickle/deepcopy and payload-cache carryover remain open.

### Runtime annotation integration checkpoint (2026-11-18)

The runtime owner repaired no-loop observer exception isolation and curried daemon channel
precision after independent review. Red/green evidence, formal results and mutations are in
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-runtime-review.gWGmRn`.
The parent reviewed and updated the Cause, Context, Core, Fiber, Scheduler and Scope
complexity entries, registered runtime positive/negative type fixtures and public exports,
and refreshed explicit partial ledger rows plus the generated summary. The integrated type
suite passed 18 tests. A fresh bounded reviewer is checking the two runtime repairs; the full
library run is writing `/tmp/peffect-runtime-integrated-final.log`.

Context declaration identity is still a scratch design. The metaclass repairs concrete-tag
subclass and mutable-key bypasses, but review exposed generic TagBinding and Reference
specializations sharing one runtime key with contradictory service types. The owner is
prototyping monomorphic declaration checks while preserving generic factories and compatible
mixins. No production migration has been accepted. Same-key incompatible declarations remain
an explicit existing limitation, not a new global registry restriction.

Still open in this pass: Context migration and its caller proof, data-last scope fork/run
forms, payload-keyed annotation carryover, and integrated acceptance after fresh review.
The partial ledger entries do not imply complete Effect parity or accepted adaptations.


Runtime review follow-up: the integrated run at
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-verify/20261118T180335Z-27782`
passed all steps, but a fresh review then exposed ordinary reporting failures poisoning
`_fatal` and structural non-Effect acceptance in the curried daemon signature. Parent repaired
reporting isolation with a failing-before/passing-after reentrant observer regression
(`/tmp/peffect-reporting-red.log`, `/tmp/peffect-reporting-green.log`, 24 focused passes).
Runtime owner is resolving the nominal typing constraint and will rerun kernel checks.
The earlier full green does not cover this follow-up patch. Context monomorphic prototype
review and the Scope call-form implementation proceed separately.


Context scratch review (monomorphic revision): original wrong-type reads are rejected and
concrete generic factories remain valid, but valid lazy/forward/variadic annotations, nested
service aliases, identity aliases and Protocol mixins expose compatibility restrictions.
ABC virtual registration also must not establish Reference inheritance for lookup. Evidence:
`/tmp/peffect-identity-fresh.FzizYq`. No production migration is authorized from this prototype.
The owner will finish Scope first, then propose a bounded compatibility correction. Explicit
Any widening and incompatible same-key declarations remain outside the typed guarantee.


Core parity integration follow-up (2026-11-18): all implementation workers are idle.
The observer reporter regression and Scope/Effect overlapping-input dispatch are repaired.
Curried daemon and core recovery/tap inputs now require nominal Effects. Broad callback-first
forms can widen A/E (daemon) or E (core); data-first forms preserve the tested channels.
These limits remain open in the ledger. Scope call forms passed 22 pinned vendor traces,
and the overlapping-input regression passed after failing before its repair. The latest
core owner run passed 2,179 tests with only the now-refreshed core inventory failing.
Parent integrated verification log: `/tmp/peffect-core-parity-integrated-final.log`.
Context migration awaits the user's choice of explicit bindings versus retaining the
current API and its documented membership gap. Payload annotation carryover remains open.


Explicit Context binding migration (user approved): implemented and under independent review.
TagBinding carries invariant service/identity parameters; raw Tag.context returns Context[Never].
Layer factories and typed callers migrated across 45 paths. The worker's focused suite passed
218 cases; its full run passed 2,195 tests with only the shared complexity inventory failing.
Parent reviewed the declaration/Layer family and refreshed those two entries. Diff gate passed
against the worker's saved pre-migration snapshot, with no new suppressions. Documentation now
uses binding provisioning. Evidence: /tmp/peffect-context-migration.u7wVKx. Same-key incompatible
service types remain a separate limit; full Effect parity is not claimed.

Context review follow-up: independent review found a free type variable hidden in a ParamSpec
argument tuple. The validator now traverses lists and tuples. The new declaration regression
failed before the fix; a concrete ParamSpec Reference, binding and Layer remain supported.
Red evidence: /tmp/peffect-paramspec-red.log. Focused evidence: /tmp/peffect-paramspec-green.log.
The existing complexity policy passes unchanged. Full integration is rerun after this repair.
