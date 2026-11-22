# Source complexity gate

Install the locked development dependencies (no global Harrow installation needed):

```sh
uv sync --locked
uv run harrow-code --version  # harrow 0.4.1
uv run python scripts/check_complexity.py --output-dir /tmp/peffect-complexity
```

The gate is a small policy adapter over **native Harrow reports**, not another analyzer.
It runs `harrow-code metrics src/peffect` and `harrow-code check . --select callback-family
--format json --max-findings 10000`, then the source-only pipe signature check. These tools
parse source; they do not import or execute peffect. The gate also runs in the normal pytest
suite (`tests/test_complexity_gate.py`), hence in the full library verifier.

It fails on missing/wrong Harrow, unsupported schema/metric version, diagnostics, omitted or
duplicate source files, omitted/suppressed findings, an incomplete callback detector, renamed
hotspots, changed function inventories, or increased measured burden. Raw stdout/stderr are
saved even on analysis failure. All Python files under `src` must be represented. Native
metrics has no `complete` field: schema/version, diagnostics, exact file coverage and function
inventories are checked instead. Other callback-check detectors are deliberately unselected;
this gate does not replace boundary lint, typing, a full audit or behavioral verification.

## What is ratcheted

`scripts/complexity-policy.json` records each file's sum of cyclomatic decision contributions
(`cyclomatic - 1` per function), cognitive sum, individual maxima and function-name inventory
hash. Lambda coordinates are ignored, but owner and multiplicity remain. Named hotspots have
additional exact identities/ceilings. Every reported lexical callback family has scope/depth,
aggregate cognitive and directly captured-writer ceilings. Findings are **not suppressed** or
hidden in a Harrow findings baseline.

A helper extraction changes the inventory even if individual scores fall. Moving branches
into an existing helper still counts against file totals. Moving work across files requires
review of both files' owners and budgets. There is no automatic policy-refresh command.
An intentional change of inventory, family identity or ceiling requires an explicit policy
edit and whole-family review in the accompanying log: authoritative state, every writer
(including aliases/method calls), phases, synchronous reentry, cleanup, extracted helpers and
a concrete competing design. Static lexical analysis cannot prove ownership or detect every
coordination transfer; the policy is a review tripwire, not a universal maintainability proof.

## Current deliberate complexity

| Operation | Cyclomatic / cognitive | Reason / disposition |
|---|---:|---|
| Context `_equal_values` | 15 / 16 | Identity, numeric NaN, exact type, cycles and recursive containers are different contracts. Removed two repeated float decisions, retained container protocol. |
| `Fiber.evaluate` | 15 / 15 | Retained interpreter boundary. Resumption allowance expires after one operation; failed-dispatch yield suppression lasts the slice. Deferred interrupt delivery, exception conversion, running restoration and parked-tail delivery cannot share one flag or disappear into a helper. |
| Queue `offer_all_unsafe` | 11 / 15 | Retained distinct bulk extension and finite admission. `islice/ceil` changes NaN/fractional semantics; repeated single offers change scheduling and remaining suffix. |
| Queue `offer_unsafe` | 10 / 10 | Normal admission is now a guard return, not nested under overflow policy. Kept literal `>=` (its inverse is **not** `<` for NaN). |
| Duration `from_input_unsafe` | 9 / 10 | Nano/micro scales share the same exact parser/constructor. Millisecond representation, bool rejection and invalid-input dispatch remain distinct. |

Traversal deliberately trades two additional measured decisions and one predicate scope for
independent, authoritative cancellation and failure facts. Exhaustion is derived from the
index, rather than synchronized in `done`; cancellation no longer writes a success sentinel
into a failure accumulator. Lexical family cognitive is **51 → 52**, scopes **11 → 12**, depth
**2 → 2**, direct captured bindings **5 → 5**. This is an ownership improvement, **not** a
claimed complexity-score reduction. A state class would still need per-pump observer closures
and add fields for immutable invocation inputs; it does not remove the protocol.

Semaphore retains the existing request family (7 scopes, cognitive 5). A request object would
need the same start/register/recheck/leave phases plus a semaphore back-reference and captured
continuation/restore fields. No coordination disappears. Semaphore remains the permit and
queue-membership authority; `_Waiter` owns only requested permits and optional resume. Wake
clears resume without reserving permits. Exit-frame-before-queue and atomic remove/release
scheduling are intentional, tested contracts, not complexity debt declared fixed.

## Behavior evidence is separate

Every small refactor requires focused Python tests **and fresh real EffectJS differential
execution before the next refactor**. `tests/test_cleanup_parity.py` verifies vendor pin
`289a53f7b1fc40049219c6e69022db2fb859c356`, clean vendor source and direct vendored import
resolution. `uv run pytest -q -s tests/test_cleanup_parity.py` prints paired results/events.
It never falls back to stored JSON. `uv run python -m examples.parity.compare` additionally
runs the real composed applications.

Compared contracts include numeric Context equality, selected Duration inputs (including
invalid runtime inputs), Queue strategies/raw capacities and generator order, traversal result
order and cancellation/failure cleanup order, semaphore overtaking and wake-then-cancel with
permit stealing, pipe order, and a capacity-one producer/worker drain. Fiber identity counters
are process-local: only reason kinds/payloads and their order are compared, not numeric IDs.
Python structural container/custom equality and float-subclass handling are explicitly separate
adaptation tests, **not** assertions of JavaScript parity. These are finite observed probes,
not universal equivalence, arbitrary-interleaving proofs or performance measurements.

## Cause and Exit metadata and call forms

The metadata/call-form review updates Cause from 44/61 branches/cognitive to 62/83
and Exit from 23/28 to 29/38. Individual maxima remain 7/12 and 5/7; neither has a
callback-family finding. Reason snapshots are immutable Context values. Annotation
merging builds local replacements, and no callback writes shared annotation state.
Map callbacks run synchronously in reason order; a raise propagates to the caller.
Data-last closures capture immutable operation arguments and allocate no lifecycle
state, observers or cleanup obligations. Reader wrappers have explicit sharing rules:
reason reads share the immutable map; aggregate reads copy it.

The competing mutable shared-map design would remove allocation but would violate
snapshot ownership and observable interrupt equality. A global payload cache is not
introduced: strong snapshots can retain payload cycles, while weak snapshots can lose
upstream carryover. That parity gap remains open. The policy update records added
contracts, not a complexity reduction or a complete metadata-parity claim. Native
reports: `/tmp/peffect-metadata-integration-metrics`. Runtime evidence is the live
Cause/Exit metadata differential and focused integration tests.


## Runtime annotations and core call forms integration

Reviewed the complete dispatch families rather than treating their wrappers as independent
reductions. Core call forms retain the existing recovery/continuation owners; Context getters
share `_lookup`; Scope forms share `_UseScope` and the same restoration-before-close path.
The additional closures capture operation arguments, not independent cancellation state.
The Scope maximum cognitive score rises from 5 to 6 for argument-order dispatch; extracting
each check would distribute one small dispatch decision without removing a branch.

Frame snapshots contain immutable text and parent links. Failure delivery annotates before
unwinding. Pending interrupt merging compares IDs and backing-map identity without invoking
payload equality. Existing fiber publication owns observers; the no-loop exception reporter
now isolates ordinary callback failures as the loop reporter already does. Curried fork type
protocols separate callback compatibility from source-channel inference and add no runtime state.
Runner wrappers reuse RootRunner. Scheduler additions are typed frame declarations. No callback
family inventory or aggregate metric changed, and the prior dispatcher ownership remains intact.

Reviewed policy totals (branches/cognitive): Cause 66/85, Context 46/49, Core 86/99,
Fiber 258/348, Scheduler 0/0, Scope 31/37. Maxima remain unchanged except Scope above.
Cause's extra equality branches normalize empty metadata by value and compare interrupt maps
by identity. Reports: `/tmp/peffect-runtime-final-metrics`. Evidence includes the live Bun
annotation/call-form oracles, exact type fixtures, observer regressions, and the runtime owner's
formal and mutation logs under `peffect-runtime-review.gWGmRn`. These are added contracts,
not a complexity improvement or a claim that payload-cache parity is complete.


Scope data-last forms reuse run_in_owner/fork_in_owner and the existing scope lookup.
The wrappers capture only scope/options; they do not allocate another owner or cleanup path.
Application remains generic over source channels. Scope grows from 31/37 to 36/42
branches/cognitive, with maxima unchanged at 7/6; the additional functions are overload
implementations, callable protocols and closures. Evidence: the live 22-trace Scope oracle,
exact positive/negative fixtures and four isolated mutants. This reviews the complete
scope-to-owner family; no lifecycle state or callback-family policy changed.


Observer follow-up removes the structural `_ObservedEffect` protocol and retains nominal
Effect inputs. This removes three type-only methods. Ordinary reporting failures now stay
out of `_fatal`; the existing publication loop still owns delivery, including reentrant
registration. The handler-failure regression was red before and green after repair. No
callback family changed. Fiber totals are refreshed from `/tmp/peffect-nominal-integration-metrics`;
formal scope remains unchanged, with evidence in `/tmp/peffect-nominal.rPaR2o`.

Scope dispatch follow-up selects fork_in by the second argument, because a structural
ScopeService may also subclass Effect. The overload disambiguates the two necessary casts;
no lifetime path changed. The failing-before regression now passes with all 24 Scope cases.
One redundant missing-scope branch is removed; policy uses /tmp/peffect-scope-dispatch-metrics.

Core nominal-source follow-up removes `_ErrorSource` and requires Effect in the five
curried recovery/tap protocols. Runtime dispatch is unchanged. Branch, cognitive and
per-function maxima are unchanged; only the function inventory changes. The 405 focused
tests and negative fake-source probes cover this contract. Broad prebound callback E
inference remains explicitly open in the ledger.

Context binding migration: declaration validation is centralized in `_TagMeta` and
`_TagBindingMeta`; registries preserve the declaration key instead of trusting mutable generic
metadata. `_is_closed_annotation` validates the supported resolved, monomorphic annotation
forms. This adds declaration-time complexity, not another runtime lookup path. Context moves
from 46/49 branches/cognitive to 87/96, maximum cognitive 16 to 19; the new maximum is the
recursive annotation validator. Layer retains 13/14 and 4/4 maxima while removing the old
structural tag factory protocol. Existing callback-family limits are unchanged. Evidence:
`tests/test_context_bindings.py`, the exact generic factory fixture, and the worker's key/MRO
mutations in `/tmp/peffect-context-migration.u7wVKx`. Independent acceptance review is pending.
