"""Inline delivery: a value computed in one step reaches the next continuation in that step.

Oracle: examples/parity/inline_delivery_reference.ts runs the same scenarios on the pinned Effect
v4 (internal/effect.ts:737-768 getCont/succeedWith, :1033-1042 Sync, :3686-3725 match arms,
:3876-3889 exit). Each scenario puts an interrupt from inside the thunk, a mask, a raise, a live
child or a context change at the inline hop; Python must reach the same events, exit and observer
call. The interruption-window sweep over the same routes is in test_transform_parity.py.
"""

import asyncio
import inspect
import json
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, Never

import pytest

from peffect import (
    Cause,
    Effect,
    Exit,
    Reference,
    Success,
    exit_,
    fail,
    fork,
    never,
    on_interrupt,
    provide,
    run_fork,
    sync,
    uninterruptible,
    uninterruptible_mask,
    yield_now,
)
from peffect.core import WithFiber
from peffect.fiber import await_exit

PARITY = Path(__file__).resolve().parents[1] / "examples" / "parity"


class Level(Reference[str], key="parity/inline/Level"):
    @classmethod
    def default(cls) -> str:
        return "info"


def label(value: object) -> str:
    if value is None:
        return "void"
    if isinstance(value, BaseException):
        return f"raised:{value}"
    return str(value)


def exit_label(ex: Exit[Any, Any]) -> str:
    if isinstance(ex, Success):
        return f"success:{label(ex.value)}"
    parts = [f"Fail({label(e)})" for e in ex.cause.failures]
    parts += [f"Die({label(d)})" for d in ex.cause.defects]
    parts += ["Interrupt"] * (1 if ex.cause.is_interrupted else 0)
    return f"failure:{'+'.join(parts)}"


def self_interrupting_sync(ev: list[str]) -> Effect[str, Never, Never]:
    def body(fiber: Any) -> Effect[str, Never, Never]:
        def thunk() -> str:
            ev.append("self-INT")
            fiber.interrupt_unsafe()
            ev.append("src")
            return "v"

        return sync(thunk)

    return WithFiber(body)


def arm(ev: list[str], name: str) -> Callable[[object], str]:
    def f(a: object) -> str:
        ev.append(f"{name}:{label(a)}")
        return f"{name}({label(a)})"

    return f


def boom(ev: list[str], name: str) -> Callable[..., str]:
    def f(*_: object) -> str:
        ev.append(name)
        raise RuntimeError("boom")

    return f


def src(ev: list[str]) -> Effect[str, Never, Never]:
    return sync(lambda: ev.append("src") or "v")


def read_level(ev: list[str], name: str) -> Effect[None, Never, Never]:
    return Level().use().flat_map(lambda level: sync(lambda: ev.append(f"{name}:{level}")))


def caught(ev: list[str]) -> Callable[[Cause[Any]], Effect[str, Never, Never]]:
    def handle(c: Cause[Any]) -> Effect[str, Never, Never]:
        kind = "true" if c.defects else "false"
        return sync(lambda: ev.append(f"caught:{kind}") or "recovered")

    return handle


def child_on_interrupt(ev: list[str]) -> Effect[Never, Never, Never]:
    return never.pipe(on_interrupt(lambda _: sync(lambda: ev.append("child-INT"))))


SCENARIOS: dict[str, Callable[[list[str]], Effect[Any, Any, Never]]] = {
    "self_interrupt_sync_map": lambda ev: self_interrupting_sync(ev).map(arm(ev, "a")),
    "self_interrupt_sync_match": lambda ev: self_interrupting_sync(ev).match(
        on_failure=arm(ev, "f"), on_success=arm(ev, "s")
    ),
    "self_interrupt_sync_exit": lambda ev: exit_(self_interrupting_sync(ev)).map(
        lambda e: ev.append(exit_label(e))
    ),
    "nested_masks": lambda ev: uninterruptible(
        uninterruptible(self_interrupting_sync(ev).map(arm(ev, "a"))).map(arm(ev, "b"))
    ).map(arm(ev, "c")),
    "restore_inside_mask": lambda ev: uninterruptible_mask(
        lambda restore: restore(self_interrupting_sync(ev)).map(arm(ev, "a")).map(arm(ev, "b"))
    ),
    "mask_ends_after_inline_chain": lambda ev: uninterruptible(
        self_interrupting_sync(ev).map(arm(ev, "a")).map(arm(ev, "b"))
    ).map(arm(ev, "c")),
    "raising_thunk": lambda ev: sync(boom(ev, "thunk")).map(arm(ev, "a")),
    "raising_map": lambda ev: src(ev).map(boom(ev, "m")).map(arm(ev, "a")),
    "raising_success_arm_is_not_caught_below": lambda ev: src(ev)
    .match(on_failure=arm(ev, "f"), on_success=boom(ev, "s"))
    .catch_cause(caught(ev)),
    "raising_failure_arm": lambda ev: fail("E1").match(
        on_failure=boom(ev, "f"), on_success=arm(ev, "s")
    ),
    "raising_tap_return": lambda ev: src(ev)
    .tap(lambda _: sync(lambda: ev.append("tap")))
    .map(boom(ev, "m")),
    "last_op_with_live_child": lambda ev: fork(child_on_interrupt(ev)).flat_map(
        lambda _: yield_now.flat_map(lambda _: src(ev).map(arm(ev, "a")))
    ),
    "context_restored_after_inline_hop": lambda ev: provide(Level.context("inner"))(
        src(ev).map(arm(ev, "a"))
    )
    .map(arm(ev, "b"))
    .flat_map(lambda _: read_level(ev, "after").map(lambda _: len(ev))),
    "context_restored_after_self_interrupt": lambda ev: provide(Level.context("inner"))(
        self_interrupting_sync(ev).map(arm(ev, "a"))
    ).ensuring(read_level(ev, "finalizer")),
}


@pytest.fixture(scope="module")
def vendor() -> dict[str, dict[str, Any]]:
    bun = shutil.which("bun")
    if bun is None:
        pytest.fail("the inline-delivery reference needs bun (examples/parity/README.md)")
    done = subprocess.run(
        [bun, "run", "inline_delivery_reference.ts"],
        cwd=PARITY,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def run_scenario(name: str) -> dict[str, Any]:
    async def main() -> dict[str, Any]:
        ev: list[str] = []
        observed: list[str] = []
        fiber = run_fork(SCENARIOS[name](ev))
        fiber.add_observer(lambda ex: observed.append(f"observer:{exit_label(ex)}"))
        ex = await await_exit(fiber)
        return {"events": ev, "exit": exit_label(ex), "observed": observed}

    return asyncio.run(main())


def test_reference_and_python_cover_the_same_scenarios(vendor: dict[str, dict[str, Any]]):
    assert list(vendor) == list(SCENARIOS)


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_inline_hop_matches_the_pinned_vendor(vendor: dict[str, dict[str, Any]], name: str):
    assert run_scenario(name) == vendor[name]


def test_reference_is_not_vacuous(vendor: dict[str, dict[str, Any]]):
    """The scenarios reach each kind of hop outcome on the vendor: a value dropped for an interrupt
    raised inside its thunk, arms run under a mask, defects, a supervised child interrupted after
    the last inline hop, and the outer context restored."""
    assert vendor["self_interrupt_sync_map"]["events"] == ["self-INT", "src"]
    assert "b:a(v)" in vendor["nested_masks"]["events"]
    assert vendor["raising_map"]["exit"] == "failure:Die(raised:boom)"
    assert vendor["last_op_with_live_child"]["events"][-1] == "child-INT"
    assert "finalizer:info" in vendor["context_restored_after_self_interrupt"]["events"]


def _depth() -> int:
    frame, n = inspect.currentframe(), 0
    while frame is not None:
        frame, n = frame.f_back, n + 1
    return n


def _max_depth_over_chain(length: int) -> tuple[Exit[Any, Any], int]:
    deepest = [0]

    def step(a: int) -> int:
        if a % 97 == 0:
            deepest[0] = max(deepest[0], _depth())
        return a + 1

    eff: Effect[int, Never, Never] = sync(lambda: 0)
    for _ in range(length):
        eff = eff.map(step)

    async def main() -> Exit[Any, Any]:
        return await await_exit(run_fork(eff))

    return asyncio.run(main()), deepest[0]


def test_long_map_chain_runs_with_bounded_python_stack():
    """100k inline map hops finish with bounded stack: every 32nd hop returns to the run
    loop instead of nesting further. Sampling can land at a different phase of that cycle."""
    short_exit, short_depth = _max_depth_over_chain(1_000)
    long_exit, long_depth = _max_depth_over_chain(100_000)
    assert isinstance(short_exit, Success) and short_exit.value == 1_000
    assert isinstance(long_exit, Success) and long_exit.value == 100_000
    assert long_depth <= short_depth + 8
    assert long_depth < sys.getrecursionlimit() // 4
