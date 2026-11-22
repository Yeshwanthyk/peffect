"""The parity inventory gate: checked-in state is consistent, and each check detects its drift.

The extractor cases compile small TypeScript fixtures with the pinned compiler, so a change
that drops aliases, re-exports, option types or computed/inherited members goes red here.
Reconstruction is part of the gate: without the vendor checkout, Bun or the pinned TypeScript
these tests fail rather than skip, matching the checker's strict default.
"""

import importlib.util
import shutil
import sys
from dataclasses import replace
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "parity_check", ROOT / "scripts/check_parity_inventory.py"
)
assert spec is not None and spec.loader is not None
checker = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = checker  # dataclasses resolve annotations through sys.modules
spec.loader.exec_module(checker)

INDEX = checker.python_index(ROOT / "src/peffect")
BUN = shutil.which("bun")


def bun() -> str:
    if BUN is None or not checker.TYPESCRIPT.is_file():
        pytest.fail("parity reconstruction needs bun and examples/parity's TypeScript")
    return BUN


def checked_in():
    return (
        checker.parse_inventory(checker.INVENTORY.read_text()),
        checker.parse_ledger(checker.LEDGER.read_text()),
    )


def test_strict_check_reconstructs_the_checked_in_inventory_from_the_pinned_source():
    inventory, ledger = checked_in()
    errors, notes = checker.run_checks(inventory, ledger, INDEX, bun=bun())
    assert errors == []
    assert notes == [f"export regeneration ran: {len(inventory.rows)} extracted rows compared"]


def test_missing_prerequisites_fail_the_default_check(tmp_path: Path):
    inventory, ledger = checked_in()
    errors, notes = checker.run_checks(inventory, ledger, INDEX, bun=None)
    assert errors == [
        "export regeneration cannot run: bun not found; inventory rows were NOT reconstructed "
        "from source"
    ]
    assert notes == []
    errors, _ = checker.run_checks(
        inventory, ledger, INDEX, bun=bun(), vendor=tmp_path, src=tmp_path / "src"
    )
    assert errors == [
        f"vendor checkout absent at {tmp_path}: pin and hash checks cannot run; rerun with the "
        "vendor submodule, or pass --structural-only",
        f"export regeneration cannot run: no upstream source at {tmp_path / 'src'}; inventory "
        "rows were NOT reconstructed from source",
    ]


def test_structural_only_is_opt_in_and_says_it_is_not_parity_verification(tmp_path: Path):
    inventory, ledger = checked_in()
    errors, notes = checker.run_checks(
        inventory, ledger, INDEX, structural_only=True, bun=None, vendor=tmp_path
    )
    assert errors == []
    assert notes == [checker.STRUCTURAL_ONLY]
    assert "not parity verification" in notes[0] and "NOT checked" in notes[0]


def test_command_exit_status_follows_the_mode(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    def no_bun(_name: str) -> None:
        return None

    monkeypatch.setattr(checker.shutil, "which", no_bun)
    assert checker.main([]) == 1
    assert "ERROR export regeneration cannot run: bun not found" in capsys.readouterr().out
    assert checker.main(["--structural-only"]) == 0
    out = capsys.readouterr().out
    assert out.startswith(checker.STRUCTURAL_ONLY) and "STRUCTURAL-ONLY inventoried:" in out
    assert "regeneration ran" not in out


def test_pin_and_module_hash_drift_are_errors():
    inventory, _ = checked_in()
    moved = replace(inventory, pin="0" * 40)
    errors, _ = checker.check_vendor(moved, checker.VENDOR, checker.UPSTREAM_SRC)
    assert any("vendor HEAD" in e for e in errors)
    edited = replace(inventory, hashes={**inventory.hashes, "Deferred": "0" * 64})
    errors, _ = checker.check_vendor(edited, checker.VENDOR, checker.UPSTREAM_SRC)
    assert errors == [
        f"Deferred.ts: sha256 {inventory.hashes['Deferred'][:12]} differs from {'0' * 12}"
    ]


def test_real_vendor_rows_carry_options_of_callables_returned_inside_effect():
    rows = checked_in()[0].rows
    run_options = ["onFiberStart", "scheduler", "signal", "uninterruptible"]
    assert rows["FiberSet:makeRuntime"]["options"] == {
        "0>Effect>0.options": sorted([*run_options, "propagateInterruption"])
    }
    assert rows["FiberSet:makeRuntimePromise"]["options"] == rows["FiberSet:makeRuntime"]["options"]
    assert rows["FiberSet:runtime"]["options"] == {
        "0>0>Effect>0.options": sorted([*run_options, "propagateInterruption"])
    }
    # Upstream FiberMap.makeRuntime takes onlyIfMissing but not propagateInterruption.
    assert rows["FiberMap:makeRuntime"]["options"] == {
        "0>Effect>0.options": sorted([*run_options, "onlyIfMissing"])
    }
    assert rows["FiberMap:runtime"]["options"] == {
        "0>0>Effect>0.options": sorted([*run_options, "onlyIfMissing", "propagateInterruption"])
    }


def test_current_dual_exports_keep_their_unresolved_adaptation():
    inventory, ledger = checked_in()
    cache = [f"Cache:{n}" for n in ("get", "getOption", "getSuccess", "has", "set", "invalidate")]
    for key in cache:
        assert inventory.rows[key]["dual"] is True
        row = ledger.rows[key]
        assert (row.status, row.decision) == ("adaptation-proposed", "D6")
        assert row.evidence  # instance behavior keeps its evidence
    # A dual export bound to an internal `dual(...)` implementation is dual too.
    assert inventory.rows["Effect:catch"]["dual"] is True
    assert all(
        not inventory.rows[k].get("dual")
        for k, r in ledger.rows.items()
        if r.status == "implemented"
    )


def test_name_candidates_never_set_a_status():
    inventory, ledger = checked_in()
    # snake_case and keyword-escape normalization finds a candidate ...
    assert checker.candidates("Deferred:await", inventory, ledger, INDEX) == [
        "peffect.deferred:Deferred.await_"
    ]
    # ... a v4 rename does not, so absence of a candidate is not evidence of missing ...
    assert checker.candidates("Effect:catch", inventory, ledger, INDEX) == []
    assert checker.effective("Effect:catch", inventory, ledger).status == "partial"
    # ... and a default row with a candidate stays unaudited.
    hinted = next(
        k
        for k in sorted(inventory.rows)
        if k not in ledger.rows and checker.candidates(k, inventory, ledger, INDEX)
    )
    assert checker.effective(hinted, inventory, ledger).status == "required"
    # Private Python names are not offered as counterparts.
    assert checker.candidates("Cache:Entry", inventory, ledger, INDEX) == []


# ---------------------------------------------------------------- ledger and inventory records

INVENTORY = """\
{"modules": {"M": "x", "N": "y"}, "pin": "p", "typescript": "6"}
{"key": "M:a", "module": "M", "name": "a", "space": ["value"]}
{"key": "M:b", "module": "M", "name": "b", "space": ["value"], "dual": true}
{"key": "N:c", "module": "N", "name": "c", "space": ["value"]}
"""
EVIDENCE = "tests/test_deferred_upstream.py::test_succeed_should_propagate_the_value"
LEDGER = f"""\
pin = "p"
[modules.M]
python = ["peffect.deferred"]
default = "required"
[modules.N]
python = []
default = "missing"
[rows."M:a"]
status = "implemented"
python = ["peffect.deferred:Deferred.make"]
evidence = ["{EVIDENCE}"]
"""


def errors_for(ledger_text: str, inventory_text: str = INVENTORY) -> list[str]:
    inventory = checker.parse_inventory(inventory_text)
    return checker.check(inventory, checker.parse_ledger(ledger_text), INDEX, ROOT)


def test_valid_fixture_ledger_passes_and_defaults_never_implement():
    assert errors_for(LEDGER) == []
    inventory, ledger = checker.parse_inventory(INVENTORY), checker.parse_ledger(LEDGER)
    assert checker.effective("M:b", inventory, ledger).status == "required"
    assert checker.effective("N:c", inventory, ledger).status == "missing"


@pytest.mark.parametrize(
    ("old", "new", "error"),
    [
        ('[rows."M:a"]', '[rows."M:zz"]', "ledger row M:zz: not in the inventory"),
        ('status = "implemented"', 'status = "done"', "M:a: unknown status 'done'"),
        (
            f'evidence = ["{EVIDENCE}"]',
            "",
            "M:a: implemented needs evidence",
        ),
        (
            "::test_succeed_should_propagate_the_value",
            "::test_nope",
            "no test_nope in tests/test_deferred_upstream.py",
        ),
        ("Deferred.make", "Deferred.make_it", "python peffect.deferred:Deferred.make_it"),
        ('default = "required"', 'default = "implemented"', "default must be required or missing"),
        (
            'python = []\ndefault = "missing"',
            'python = ["peffect.cache"]\ndefault = "missing"',
            "default missing is only for modules with no Python port",
        ),
        ('status = "implemented"', 'status = "decision-needed"', "needs decision = 'D1'..'D6'"),
        ('status = "implemented"', 'status = "adaptation-accepted"', "acceptance record"),
        ('status = "implemented"', 'status = "partial"', "M:a: partial needs a note"),
        ('pin = "p"', 'pin = "q"', "inventory pin p differs from ledger pin q"),
        ('[rows."M:a"]', '[rows."M:b"]', "M:b: implemented dual export needs"),
    ],
)
def test_ledger_mutations_are_rejected(old: str, new: str, error: str):
    assert old in LEDGER
    errors = errors_for(LEDGER.replace(old, new, 1))
    assert any(error in e for e in errors), errors


@pytest.mark.parametrize(
    ("text", "error"),
    [
        (LEDGER + '[rows."M:a"]\nstatus = "missing"\n', "ledger:"),  # duplicate record
        (
            LEDGER.replace('status = "implemented"', 'status = "implemented"\nstatus = "x"'),
            "ledger:",
        ),
        (LEDGER + 'colour = "red"\n', "unknown fields ['colour']"),
        (
            LEDGER.replace('python = ["peffect.deferred:', 'python = [3, "peffect.deferred:'),
            "expected a list of strings",
        ),
        (LEDGER.replace('pin = "p"\n', ""), "ledger.pin: required"),
    ],
)
def test_malformed_ledger_records_raise(text: str, error: str):
    with pytest.raises(ValueError, match=error.replace("[", r"\[").replace("]", r"\]")):
        checker.parse_ledger(text)


def test_inventory_rejects_duplicate_and_foreign_rows():
    duplicate = INVENTORY + '{"key": "M:a", "module": "M", "name": "a", "space": []}\n'
    with pytest.raises(ValueError, match="duplicate key M:a"):
        checker.parse_inventory(duplicate)
    foreign = INVENTORY + '{"key": "Z:a", "module": "Z", "name": "a", "space": []}\n'
    with pytest.raises(ValueError, match="malformed row"):
        checker.parse_inventory(foreign)
    assert errors_for(
        LEDGER,
        INVENTORY.replace(', "N": "y"', "").replace(
            '{"key": "N:c", "module": "N", "name": "c", "space": ["value"]}\n', ""
        ),
    ) == ["module scope differs between inventory and ledger: ['N']"]


# ---------------------------------------------------------------- extractor sensitivity

FIXTURE = """\
import * as internal from "./internal.ts"
export * from "./Star.ts"
export { other as renamed } from "./Other.ts"
export const TypeId: unique symbol = Symbol.for("fix/TypeId") as never
export interface Opts { readonly concurrency?: number; readonly discard?: boolean }
export const run: {
  (options: Opts): (self: string) => string
  (self: string, options?: { readonly mode: "a" | "b" }): string
} = (() => "") as never
export const bound = internal.implFn
export const aliasOfRun = run
export function curried<O extends { readonly limit?: number }>(n: number): (options: O) => number {
  return () => n
}
export const forkLike = <Arg extends string | { readonly start?: boolean } | undefined>(
  selfOrOptions?: Arg
): Arg => selfOrOptions as Arg
export interface Base { readonly inherited: number; method(): void }
export interface Thing extends Base {
  readonly [TypeId]: typeof TypeId
  readonly [Symbol.iterator]: () => Iterator<number>
  (x: number): string
  new (x: string): Thing
  readonly [key: string]: unknown
  readonly own: string
}
export declare namespace Thing { export type Inner = number }
export class Klass { static create(): Klass { return new Klass() } value = 1 }
export type Union = "a" | "b"
export interface Effect<A> { readonly value: A }
export const makeRuntime = (): Effect<
  (effect: number, options?: Opts & { readonly propagate?: boolean }) => string
> => null as never
export const runtimeOf = (self: string) => (): Promise<(options: Opts) => void> => null as never
export const plain = (): Effect<number> => null as never
export const deep = (): Effect<Effect<Effect<Effect<(options: Opts) => void>>>> => null as never
"""
SIDE_FILES = {
    "internal.ts": "export const implFn = (n: number): number => n\n",
    "Other.ts": "export const other = 1\n",
    "Star.ts": "export const starred = 2\n",
}


def write_fixture(root: Path, source: str) -> None:
    for name, text in {**SIDE_FILES, "Fix.ts": source}.items():
        (root / name).write_text(text)


def test_extractor_records_bindings_options_and_every_member_kind(tmp_path: Path):
    write_fixture(tmp_path, FIXTURE)
    inventory = checker.extract(["Fix"], tmp_path, "pin", bun())
    assert not isinstance(inventory, str)
    rows = inventory.rows
    assert rows["Fix:renamed"]["binding"] == "reexport:Other.ts#other"
    assert rows["Fix:starred"]["binding"] == "reexport:Star.ts#starred"
    assert rows["Fix:bound"]["binding"] == "binds:internal.ts#implFn"
    assert rows["Fix:aliasOfRun"]["binding"] == "alias:run"
    # A named option interface and an inline literal, per overload.
    assert rows["Fix:run"]["options"] == {
        "0.options": ["concurrency", "discard"],
        "1.options": ["mode"],
    }
    assert len(rows["Fix:run"]["signatures"]) == 2
    # Options of a returned function (data-last half), resolved through a type parameter.
    assert rows["Fix:curried"]["options"] == {"0>0.options": ["limit"]}
    # Only the option-bag side of a `value | options` union.
    assert rows["Fix:forkLike"]["options"] == {"0.selfOrOptions": ["start"]}
    members = {k.split("#", 1)[1]: r for k, r in rows.items() if k.startswith("Fix:Thing#")}
    assert set(members) == {
        "[Fix.TypeId]",
        "[Symbol.iterator]",
        "(call 0)",
        "(new 0)",
        "[index:string]",
        "inherited",
        "method",
        "own",
    }
    assert members["[Fix.TypeId]"]["computed"] is True
    assert members["inherited"]["inherited"] is True and "inherited" not in members["own"]
    assert "Fix:Thing.Inner" in rows
    assert {"Fix:Klass#static create", "Fix:Klass#value"} <= set(rows)
    # Callables returned inside Effect or Promise, with the path that reached them.
    assert rows["Fix:makeRuntime"]["options"] == {
        "0>Effect>0.options": ["concurrency", "discard", "propagate"]
    }
    assert rows["Fix:runtimeOf"]["options"] == {"0>0>Promise>0.options": ["concurrency", "discard"]}
    assert "options" not in rows["Fix:plain"]
    assert "options" not in rows["Fix:deep"]
    assert (
        "options: return chain not followed past 3 hops at 0>Effect>Effect>Effect>"
        in (rows["Fix:deep"]["limits"])
    )
    assert not any("return chain" in limit for limit in rows["Fix:plain"]["limits"])
    assert rows["Fix:Union#(shape)"]["limits"] == [
        'members not enumerated: declared type is "a" | "b"'
    ]


def test_regenerated_inventory_detects_an_option_change(tmp_path: Path):
    write_fixture(tmp_path, FIXTURE)
    before = checker.extract(["Fix"], tmp_path, "pin", bun())
    write_fixture(
        tmp_path,
        FIXTURE.replace(
            "readonly discard?: boolean", "readonly discard?: boolean; readonly extra?: 1"
        ),
    )
    after = checker.extract(["Fix"], tmp_path, "pin", bun())
    assert not isinstance(before, str) and not isinstance(after, str)
    drift = checker.diff_rows(before, after)
    assert any(d.startswith("export drift: changed") and "Fix:run" in d for d in drift)
    assert "export drift: module hashes differ from the regenerated inventory" in drift


@pytest.mark.parametrize(
    ("source", "diagnostic"),
    [
        (
            'export * from "./Missing.ts"\nexport const ok = 1\n',
            "Cannot find module './Missing.ts'",
        ),
        ('import { nope } from "./Other.ts"\nexport const ok = nope\n', "has no exported member"),
        ("export const ok: number = 'text'\n", "not assignable to type 'number'"),
    ],
)
def test_extractor_fails_on_diagnostics_instead_of_dropping_exports(
    tmp_path: Path, source: str, diagnostic: str
):
    write_fixture(tmp_path, source)
    with pytest.raises(ValueError, match="extractor failed") as failure:
        checker.extract(["Fix"], tmp_path, "pin", bun())
    assert diagnostic in str(failure.value)
    assert "inventory not written" in str(failure.value)


def test_inventory_rejects_inconsistent_identity_before_structural_checks():
    inventory, _ = checked_in()
    inventory.rows["FiberSet:runtime"]["name"] = "wrong"
    with pytest.raises(ValueError, match="key/module/name disagree"):
        checker.parse_inventory(checker.render_inventory(inventory))


def test_dual_implementation_requires_resolving_evidence_for_both_forms():
    dual = LEDGER.replace('[rows."M:a"]', '[rows."M:b"]')
    assert errors_for(dual)
    first = dual + f'\ndata_first = ["{EVIDENCE}"]\n'
    assert errors_for(first)
    both = first + f'data_last = ["{EVIDENCE}"]\n'
    assert errors_for(both) == []
    broken = both.replace(
        'data_last = ["' + EVIDENCE, 'data_last = ["tests/no_such_test.py::test_nope'
    )
    assert errors_for(broken)
