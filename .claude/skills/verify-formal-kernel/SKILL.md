---
name: verify-formal-kernel
description: Model-check peffect's fiber protocol (park, resume, interrupt, deferred delivery, children, observers) with TLA+/TLC and run the property tests tied to it. Run after any change to src/peffect/fiber.py, or to Async, Failure, SetInterruptible, interruptible or uninterruptible in src/peffect/core.py.
---

# verify-formal-kernel

Checks that the run loop's concurrency protocol keeps the kernel invariants in
`docs/INVARIANTS.md` under every interleaving of two fibers, async completions and an
interrupter. The model is `FiberKernel.tla`. The same promises are tested on the real code by
`tests/test_kernel_props.py`.

## Scope

| model part | code it describes |
|---|---|
| `cur`, `stk`, `Push`, `EndDrive`, `Replace` | nested `Fiber.evaluate` calls: whoever wakes a fiber runs it before returning; `running` is `cur` or in `stk` |
| `LoopTop`, `Ready`, `DriveTail` | `Fiber.evaluate` (loop-top delivery; the tail's fresh `_interrupt_now` for a fiber that parked with an interrupt waiting) |
| `Drive` | a dispatcher task: `_start`'s queued `child.evaluate` (no-op once exited) or `yield_now`'s `step` (no-op once its `Park` is done); run by the batch or a nested `flush` |
| `Yield` | `Fiber.yield_now` (schedule the step, then `_parked`), from `YieldNow` or the op budget |
| `IntUnsafe`, `Claim` | `Fiber.interrupt_unsafe`, `_interrupt_now`, `take_interrupt` |
| `Park`, `ExtResume` | `core.Async._eval` (register, `_park`), its `resume` with the `Park.done` guard calling `fiber.evaluate` |
| `Eval` "mask" / "unmask" / "enable" | `uninterruptible`; `SetInterruptible.on_any` delivering through `take_interrupt` |
| `Done`, `AwaitPark` | `Fiber._done` (`_ending`, interrupt children), `_await_all`, `_publish`, `add_observer` |
| `Eval` "fork", `Init` | `fiber._start` via `fork` (`fork_daemon` shares it; a parentless child isn't modeled, and `fork`'s `on_exit` is always None); default or inherited interruptibility is installed before either startup path; `start_immediately=True` pushes the child's `evaluate` over the parent's, otherwise the start is queued on the parent's dispatcher. `Init` starts P running: `run_exit` evaluates the root at once |

**Not modeled: context.** The model has no context state. `update_context`, `RestoreContext`,
`Fiber.swap_context` and the context a fork passes on are proven by `tests/test_context.py`
(restore on success, failure, interrupt and interrupt-at-install; fork snapshot), not here.
Why the model's pass still means something with them added (an argument, not a check):
`RestoreContext.on_any` returns nothing and touches no field in this table, so it neither delivers
nor holds back an interrupt, and the model's "the interrupt unwinds to the top" still describes
the code.

**Sync:** 2026-11-18, runtime frame annotations and runner call forms: no modeled
transition changed. Failure annotations are attached before continuation unwinding;
interrupt merging compares IDs and backing annotation-map identity without payload equality.
Frame values, Context contents and annotation identity are outside the model. The live Bun
oracle, retention probes and targeted mutants cover those contracts. Evidence:
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-runtime-annotations.yIk6dc`:
3,513 states and 24 linked tests passed, all nine breaks failed as expected, and the
child-wait mutation had a green baseline and red mutant. Completed-context retention
remains a documented difference from upstream.

**Sync:** 2026-11-18, adopted dispatcher flush: no modeled transition changed.
Adopted tasks remain in a dispatcher-owned per-loop ready queue; flush and scheduled drain
consume the same queue while unrelated held tasks stay separate. This ownership and ordering
contract remains outside the model. Runtime evidence covers priority/FIFO, repeated and
reentrant flush, no duplicates and later daemon adoption on another loop. Evidence:
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-adopted-flush.Fs0u9V`:
formal and 24 linked tests pass, all nine breaks fail as intended, and the child-wait mutant
fails after a green baseline. Loop adoption remains sequential.

**Sync:** 2026-11-18, selective mixed-queue handoff: no modeled transition changed.
Queued starts carry their fiber owner so a handoff partitions built-in batches and leaves
unrelated daemon starts queued. Later explicit handoff or interruption can still reach them.
Priority/FIFO, mixed enqueue orders, delayed completion/interruption and sequential cross-loop
ownership are runtime contracts, not TLA+ claims. Evidence:
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-mixed-tasks.pA5pet`:
formal and 24 linked tests pass, nine negative configurations fail, and the child-wait mutation
is killed after a passing baseline. Simultaneous adoption on two loops is outside this proof.

**Sync:** 2026-11-18, shared-build and racer handoff: no modeled transition changed.
The live dependency graph is validated before loop assignment; built-in dispatcher batches
are handed off in enqueue order, including queued child starts on a previous dispatcher.
Every managed waiter links the shared build, and races link their live workers without changing
lifetime ownership. Loop fields, dependency links and dispatcher batches are outside the model.
Runtime tests cover second-waiter adoption, foreign-thread race completion, unrelated daemons,
and cross-loop rejection without partial mutation. Evidence:
`/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-handoff.eGMHGG`;
`formal.log` passes all rules and 24 linked tests, all nine `breaks.log` cases fail as intended,
and `mutations.log` records a green baseline and killed child-wait mutation.

**Sync:** 2026-11-18, review repairs: traversal admission is reserved before user code,
with one driver owning refill and publication. Loop handoff follows weak invocation-dependent
edges for traversal workers and managed builds; these edges do not change lifetime ownership.
Sync flushing does not create a dispatcher, and a departing Python waiter removes its observer
in `finally`. These alter no modeled transition; admission, loop ownership and observer retention
remain outside this model. The repaired runtime regressions live in `tests/test_fiber_core_parity.py`.
Evidence: `/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-repair.qBKUTb`:
`formal.log` passes all rules and 24 linked tests, `breaks.log` records all nine negative
configurations failing, and `mutations.log` records a green baseline and killed child-wait mutation.

**Sync:** 2026-11-18, collection, callback and synchronous runner additions: no modeled
transition changed. Collection and join state is invocation-local; suspension, interruption,
publication and observer dispatch use the existing kernel paths. Sync runners flush the root
dispatcher through existing Drive steps, and expose a still-live fiber rather than changing
its terminal state. `bind_current_loop` assigns asyncio ownership (not represented in this
model) before a boundary helper awaits or interrupts the tree. The model does not prove
loop handoff, collection results, retention or AsyncFiberError ownership. Concrete evidence
is in `tests/test_fiber_core_parity.py`, including foreign-thread completion and masked
asynchronous cleanup. Worker evidence: `peffect-fiber-verify.HCoTcV/formal-final.log` reports
3513 states, depth 26, all eight rules and 24 linked tests passing; all nine Break configs
are red, and `mutations-final.log` records a green baseline and killed child-wait mutation.
Evidence directory: `/var/folders/rf/y4ygjrb13bd2nzm69xrc22h40000gn/T/peffect-fiber-verify.HCoTcV`.

**Sync:** 2026-11-17, `fork_daemon(..., on_exit=cb)`: no model transition changed. `_start`
takes an optional trailing `on_exit` and registers it with the existing `add_observer` before
either startup path; supervised `fork` passes None, so the modeled `Eval` "fork" step is the
same code, and the model's premise that a fiber whose queued start has not run has no observers
still holds for every modeled fiber. A daemon is parentless and not modeled. What is new is
callback content, which the model never describes: `tests/test_fork_observer.py` proves the
observer runs once on synchronous, async, queued and pre-start-interrupted children, after the
child's supervised children end, and that a raising observer is reported without changing the
Exit; the Cache tests prove its use. Evidence: main exits 0 (TLC 1.7.4, 2857 states, depth 24,
all rules hold, 24 linked tests pass); all eight `Break_*.cfg` go red; `scripts/check_mutations.py`
passes (green baseline, `skip_child_wait` killed). `Break_old_done` violates K7, deadlock and
AllPublish, not K1: the Breaks table row is corrected to match.

**Sync:** 2026-11-17, inline Sync and pure continuation delivery: `Fiber.continue_with`
consumes a deferred interrupt only when interruptible, and `succeed_with` returns every 32nd
hop to the run loop. The model now runs `sync` instructions inside and outside C's mask and
after P enables interruption; the Sync step may request its own interrupt. Main: TLC 1.7.4,
3513 states, depth 26, all eight rules hold; 24 linked tests pass. All nine Break configs
go red, including `Break_no_inline_mask_check.cfg`, which violates K6. The existing isolated
`skip_child_wait` mutation has a green baseline and red linked assertion. The model abstracts
the 32-hop counter and therefore cannot catch an omitted inline delivery check if a later loop
check still catches the interrupt; pinned Bun runtime comparisons in
`tests/test_inline_delivery.py` and the 0–31 offset sweep in `tests/test_transform_parity.py`
cover that delivery boundary.

Previous Sync, 2026-11-16, deferred-wake correction: `WakeBudget=1` exercises fresh queued Parks
from immediate start, Async resume and interrupt. `Drive` accepts the queued step only for
its current token, and asyncio `call_soon` steps run from the loop, outside nested dispatcher
flushes. TLC 1.7.4 checks 2857 states, depth 24, all rules hold; 24 linked tests pass. The
new `Break_no_deferred_token.cfg` makes K7 red. Runtime subprocess probes cover stale steps,
masked critical exit and recursion limit 350. Contextvars and cause content remain runtime-only.

Previous Sync, 2026-11-16, runtime hardening: the model's DriveTail and ExtResume descriptions
state that Python context exit precedes tail delivery and foreign-thread resumes marshal before
claiming Park. The first two-fiber model did not reach the depth cutoff; it was replaced by the
reachable low-budget transition above. TLC checked 2232 states and the seven original Breaks
were red. An isolated `_done` no-wait mutation in `/tmp/peffect-formal-break.pvF59F` made both
linked test targets red; production source was untouched.

Previous Sync, 2026-11-16, approved maintainability cleanup: no model change. Traversal now derives
admission from index exhaustion, cancellation and its failure accumulator instead of a separate
`done` cell and success-as-cancellation sentinel. These invocation-local values are not modeled
protocol fields; workers still use `_start`, `Async` and synchronous observers. No write to
`_deferred`, `_parked`, `Park.done`, `_exit`, `children` or masking changed. Main: TLC 1.7.4,
2232 states, depth 21, all rules hold; 24 linked tests pass. All seven `Break_*.cfg` exit 1.
An isolated `_done` no-wait break leaves TLC green but makes three linked runtime tests fail
through `run.sh`; production source hashes are unchanged by mutations. Fresh real vendored
EffectJS traversal probes compare input-order results, synchronous settlement and ordered
failure/cancellation cleanup; they are finite runtime evidence, not modeled properties.
Commands, raw paired events and sensitivity logs: `untangle-log.md`, full-source cleanup section.

Previous Sync, 2026-11-16, approved race/traversal refactor: no model change. `race_all` and
`race_all_first` now own their algorithms; `_racing`, `_fork_racer` and `_interrupt_losers`
share their unchanged Async/observer/OnExit lifecycle. Traversal separates ready-Exit stepping
from `_run_window`, whose parent and resume are required, and separates record/pump/finish.
No modeled field or protocol transition changes; traversal workers and racers still start
through `_start`. TLC 1.7.4 explored 2232 states, depth 21, every configured rule holds;
24 linked tests passed. All seven `Break_*.cfg` exited 1. The isolated `_done` no-wait
mutation made `run.sh` fail three linked tests; production fiber SHA256 stayed unchanged.
Race iteration, winner-before-interrupt ordering, cutoff, iterator close (including throws),
masked loser awaiting, traversal refill/fail-fast and Queue reserve-before-resume remain runtime
contracts, outside this model. The full library verifier passed (892 tests); isolated behavior
mutations were red. Evidence and bounded scope: `untangle-log.md`, approved refactor section.

Previous Sync, 2026-11-16, Queue prerequisites: no model change. The new `SuspendExit` node
delegates terminal results to existing Success/Failure evaluation inside its own operation;
nonterminal results return to the loop. It adds no protocol-field write or new park, wake,
mask, child or publication transition. The model abstracts ordinary computation and
continuation values: it does not prove the no-loss handoff or Pull cause filtering.
Runtime tests pin those contracts (INVARIANTS QP1-QP4), including budget-boundary and
reentrant interrupts. TLC 1.7.4 explored 2232 states, depth 21, every configured rule holds;
24 linked tests passed. All seven `Break_*.cfg` exited 1. A `_done` no-wait mutation in an
isolated package copy made `run.sh` fail three linked tests; production hashes stayed
unchanged. A separate terminal-extra-step mutation failed four prerequisite cases.

Previous Sync, 2026-11-15, racing and timeouts unit: no model change. `_race` (fiber.py) and
`timeout.py` add no transition: racers start through `_start` as parentless daemons (not
modeled), the race parks through `Async`, settles through observers, and cleans up in an `OnExit`
frame with `interrupt_all`; none writes `_deferred`, `_parked`, `Park.done`, `_exit`, `children`
or another fiber's `interruptible`. 2232 states, depth 21, every configured rule holds; all seven
`Break_*.cfg` exit 1. The scratch `_done` break (`if not live:` forced true in a temp copy first on
`PYTHONPATH`) fails three linked tests through `run.sh`; `fiber.py`'s hash was unchanged. Race
ordering (winner mode, completion-order failures, start cutoff, interruptible racers, loser
interrupt and await, lazy fallback) is proven by `tests/test_race_timeout_upstream.py` and
scratch mutations, not here.

Previous Sync, 2026-11-16, composition/dispatcher correction: no model change. OnExit receives the
running fiber; its mask and cause combination are unchanged. The author measured 2232 states,
depth 21, 24 linked tests passing and all seven break configurations exiting 1. A scratch
no-mask mutation fails linked runtime tests. GenFrame cause composition and coordination
protocols remain outside the model; independent review exercised their runtime regressions.

Previous Sync, 2026-11-15, ManagedRuntime unit: no model change. `run_exit`'s wait moved unchanged
into `await_exit(fiber)` (one observer, `asyncio.shield`, interrupt then wait on cancel), and
`run_exit` is `_start` then `await_exit`, so `Init` still evaluates the root at once. `Fiber`
gained a `__weakref__` slot; it is not a modeled field. 2232 states, depth 21, every configured
rule holds; every `Break_*.cfg` is red. The scratch `_done` break makes three linked tests fail
through `run.sh`; `fiber.py`'s hash was unchanged. Repeated asyncio cancellation and runtime
disposal are proven by `tests/test_managed_runtime_upstream.py` and
`tests/test_managed_runtime_interleavings.py`, not here.

Previous Sync, 2026-11-15, lifecycle unit (`run_fork`, `run_in`, `fork_in`, `Fiber.parent`): no model
change. `_publish` now also clears `_parent` before observers run (:652-655); `_parent` is not a
modeled field and the `children` write was already there. A `run_fork` root installs its mask
before its first `evaluate`, which `Init` already explores both ways. `fork_in` forks a daemon
(a parentless child, not modeled) or, on a closed scope, interrupts an unstarted fiber, the
atomic publish `IntUnsafe` already describes. 2232 states, depth 21, every configured rule
holds; every `Break_*.cfg` is red. The scratch `_done` break (`if not live:` forced true in a
temp copy put first on `PYTHONPATH`) makes three linked tests fail through `run.sh`;
`fiber.py`'s hash was unchanged. Scope bookkeeping and the hook are proven by
`tests/test_fiber_lifecycle_upstream.py`, not here.

Previous Sync, 2026-11-15, scheduler unit: resume, interrupt of a fiber that is not running, and
root start are synchronous nested `evaluate` calls (internal/effect.ts:590-611, :1220-1226,
:5777); `yield_now` parks on a queued step that an interrupt can claim first (:773-781);
scheduled starts go on the forker's dispatcher (:5629-5633). Wakers (`ExtResume`, `Interrupt`,
`Drive`) may act from the loop or nested inside any drive. 2232 states, depth 21, every
configured rule holds. Every `Break_*.cfg` is red, including the new `no_token_claim`. The
isolated scratch `_done` break (`if not live:` forced true, applied in memory by a pytest plugin
outside the repo) makes three linked tests fail through `run.sh`; `fiber.py`'s hash was unchanged.
Modeling correction made during this update: the first run let a nested `flush` re-enter C
while C's interrupt was being evaluated before its queued start ran. The code can't take that
step: that `Failure` meets an empty stack and goes straight to `_done`/`_publish` with no user
code in between, so `IntUnsafe` now publishes an unstarted fiber atomically.

Previous Sync, 2026-11-15, fiber bulk/inherited-mask unit: fork copies either the caller's
interruptibility or the default `True` before scheduled or immediate startup, matching
`internal/effect.ts:5614-5637`. The model explores both caller masks and both options; 988
states, depth 22, every configured rule holds. Every `Break_*.cfg` remains red. An isolated
scratch `_done` break makes three linked tests fail; production bytes remain unchanged.
Earlier immediate-fork model: 673 states, depth 20. `exit_` and finalizer bodies remain
abstracted into "the interrupt unwinds to the top"; their cause semantics are not modeled.
A change to any symbol in the table, or new code that writes
`_deferred`, `_parked`, `Park.done`, `_exit`, `children` or `interruptible`, means the model
needs another look before its pass means anything.

## Property

| rule | promise | harm if broken |
|---|---|---|
| `K1_ExitOnce` | a fiber publishes once | joiners see two different results |
| `K2_ResumeOnce` | a Park continues its fiber at most once | the fiber runs a continuation twice |
| `K3_OneRunner` | per fiber, at most one `evaluate` is running (nested or not) or live in a dispatcher queue | two run loops share one stack |
| `K6_MasksHold` | no interrupt is delivered inside a mask | half-done acquire/release |
| `K7_InterruptsLand` | an interrupt requested before exit lands once execution regains interruptibility | `interrupt()` silently ignored |
| `K8_NoOrphans` | a parent publishes only after its forked child has | leaked work running past its scope |
| deadlock, `AllPublish` | every started fiber publishes; nothing gets stuck | a joiner waits forever |

**Reach:** every interleaving of this instance: P starts at once, masked or interruptible,
forks C with default or inherited interruptibility, yields, explicitly enables interruption,
parks, and ends. C yields, parks, explicitly enables interruption, masks, parks inside the mask,
and unmasks. One interrupt of P, async completions (late ones included) and dispatcher tasks can
each arrive from the loop or nested inside any running drive; one register can interrupt its own
fiber. Startup may be scheduled or immediate. With `WakeBudget=1`, 2857 states, depth 24,
including the deferred-start, deferred-resume and deferred-interrupt branches. Nesting is at most two
drives deep (two fibers, each at most once on the stack, which K3 checks): this is a bounded
check of one instance, not a proof for arbitrary nesting depth, and it says nothing about
Python's recursion limit (see INVARIANTS SC7). Both fibers regain interruptibility before normal
completion: K7 does not claim that a permanently masked worker must publish an interrupt.

**Cancellation cause correction:** `_AsyncCancel.on_err` combines the original interrupt
with cleanup failure and elects defects (upstream `asyncFinalizer`, :1268-1271). This changes
unmodeled cause semantics, not masking or the protocol transitions. Runtime regressions cover
it; the protocol rerun then explored 988 states, depth 22, with 24 linked tests passing.

**Bulk limits:** public `await_all` / `interrupt_all` reuse the modeled Async/observer protocol,
but ordered iteration, multiple targets, signal-before-wait and cancellation subscription
cleanup are checked by `test_fiber_bulk_upstream.py` and runtime mutations, not this model.
The separate supervision `_await_all` remains unchanged. Parentless daemon supervision is
still outside this two-fiber model.

**Assumptions:**
- One asyncio loop. `evaluate` never awaits.
- Dispatcher tasks of different fibers, and loop callbacks, may run in any order; one fiber's
  tasks run in FIFO order. Priorities, batch boundaries and the op budget's count (`resuming`,
  `MaxOpsBeforeYield`, `PreventSchedulerYield`, `should_yield`) are not modeled: an automatic
  yield is the same `Yield` step. They are pinned by `tests/test_scheduler_upstream.py` and the
  scheduler mutations.
- Python publishes from inside the loop with `running` still set; upstream clears `_running`
  first (effect.ts:731-733 then :637-659). The model ends C's drive as it publishes (`Replace`),
  which is sound because every entry to an exited fiber returns at its `_exit` check.
- Callbacks may run in any order. This is more general than asyncio's FIFO, so the check may report traces asyncio can't produce. It can't miss a real one.
- Finalizer and handler bodies (`OnExit`, catch) are abstracted into "the interrupt unwinds to the top". K4, K5 and K9 are left to the property tests.
- One child and one interrupt. Three fibers, or repeated interrupts, are not covered.

## Run

```sh
.claude/skills/verify-formal-kernel/run.sh                  # model + linked tests, ~3s
.claude/skills/verify-formal-kernel/run.sh Break_old_done.cfg   # one mirrored break, expected red
```

`tlc_chart.py` is a copy of the invariants skill's runner (`tlc_chart 3 (TLC 1.7.4)`). It
downloads `tla2tools.jar` 1.7.4 to `~/.cache/tlaplus/` and checks its sha256. It needs Java 11+;
this machine has 17. Exit codes: 0 every rule holds, 1 a rule broke, 2 error or a rule was
not checked. A pass lists every rule as `holds`. The "stays on None" text in traces only means
the model has no statechart.

## Read the result

Each counterexample step names a model action, and the Scope table maps that action to code.
Replay it on the code as a test: start fibers with `peffect.fiber._start`, step the loop with
`await asyncio.sleep(0)` (or `flush` a fiber's `current_dispatcher` for a nested `Drive`), and
call `interrupt_unsafe` or a captured resume at the step the trace does, from a `sync` node when
the trace shows it nested.
- **Product defect:** the replay fails the same way on the code.
- **Modeling error:** the code can't take one of the trace's steps. Check the "any order" assumption first. Fix the model, and say what was wrong with it.

## Breaks (each mirrors a scratch change to the real code)

| config | code change it mirrors | goes red on |
|---|---|---|
| `Break_old_done.cfg` | `_done` waits for children through observers outside the run loop (the pre-fix code) | K7, deadlock, AllPublish |
| `Break_no_mask_check.cfg` | `interrupt_unsafe` runs a fiber that is not running without checking `interruptible` | K6 |
| `Break_no_inline_mask_check.cfg` | inline Sync consumes a deferred interrupt while masked | K6 |
| `Break_no_park_done.cfg` | `Async` resume ignores `park.done` | K3, K7, deadlock, AllPublish |
| `Break_no_token_claim.cfg` | `yield_now`'s queued step ignores `park.done` (runs unless exited) | K1, K3, deadlock, AllPublish |
| `Break_no_deferred_token.cfg` | a depth-deferred `call_soon` step ignores its fresh Park token | K7 |
| `Break_no_loop_top.cfg` | `evaluate` drops the loop-top `_deferred` check | K7 |
| `Break_no_wait.cfg` | `_done` publishes without waiting for live children | K8 |
| `Break_no_notify.cfg` | `_await_all`'s observer never resumes the parent | deadlock, AllPublish |

## Linked tests

- `tests/test_kernel_props.py::test_interrupt_at_any_tick`: K1, K4, K7, K8 and K9 on generated programs, interrupted at any tick, on the real kernel. Search longer with `--hypothesis-profile=deep`.
- `tests/test_kernel.py::test_interrupt_while_waiting_for_children_lands`: replays the `Break_old_done` trace. The parent's body ends, its child is still finishing, and the parent is interrupted during the wait. Red on the pre-fix `_done`.
- `run.sh` runs both after the model.

## Update

When a change to the code in Scope is intended:
1. Update the matching model action in the same change.
2. Rerun every `Break_*.cfg` and confirm each still goes red.
3. Run `uv run python scripts/check_mutations.py`: require a green baseline and a red linked runtime assertion for the isolated `_done` break. Keep its evidence alongside the model results.
4. Move the Sync line.

## Known findings

None open. Fixed on 2026-11-15:
- **K7, `_done`.** Hypothesis found it, and `Break_old_done` reproduces it in the model. The fix moves the wait into the run loop.
- **`_deferred` cleared at only some delivery sites.** Every delivery now goes through `take_interrupt`.

## Runtime sensitivity command

[verify-mutations](../verify-mutations/SKILL.md) supplies the reproducible isolated `_done`
child-wait mutation required by Update step 3. Its clean baseline must pass and its mutated
runtime assertion must fail; model failures alone do not establish runtime sensitivity.
The command checks one linked regression, while this skill's normal run checks the full
linked kernel/property suites. Report both scopes separately.
