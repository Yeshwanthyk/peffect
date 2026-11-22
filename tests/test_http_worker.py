"""The HTTP worker example over real loopback sockets: retry, timeouts, cache, pool, cancellation.

Coordination is on observed state only: the scripted server's conditions (hits, connections,
requests in flight) and GatedClock's sleep announcements. Every test is bounded by BOUND real
seconds, so a hang fails the test instead of stalling the suite.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Never

import httpx
import pytest

from examples.http_worker import (
    DEMO_JOBS,
    Failed,
    Fetched,
    Job,
    Outcome,
    Permanent,
    Policy,
    Transient,
    fetcher_layer,
    main,
    open_client,
    program,
)
from examples.http_worker_server import (
    Action,
    Disconnect,
    Respond,
    ScriptedServer,
    Stall,
    demo_routes,
    document,
)
from peffect import (
    Clock,
    Effect,
    Exit,
    Ref,
    Success,
    from_async,
    provide,
    run,
    run_exit,
    suspend,
    sync,
)
from peffect.duration import Duration, to_millis

BOUND = 10  # seconds
TIMEOUT_MS = 2000.0  # Policy().attempt_timeout


@dataclass(frozen=True)
class SleepRequest:
    millis: float
    wake: asyncio.Event


class GatedClock:
    """A Clock whose sleeps wait for the test. A sleep is put on ``requests`` in the same step
    that it starts waiting, so a request taken from the queue is a registered sleeper; setting
    its ``wake`` resumes it whether or not it has reached the wait yet. Interrupting a sleep
    cancels its wait."""

    def __init__(self) -> None:
        self.requests = asyncio.Queue[SleepRequest]()
        self.now = 0.0

    def current_time_millis_unsafe(self) -> float:
        return self.now

    def current_time_nanos_unsafe(self) -> int:
        return int(self.now * 1_000_000)

    def monotonic_time_nanos_unsafe(self) -> int:
        return int(self.now * 1_000_000)

    @property
    def current_time_millis(self) -> Effect[float, Never, Never]:
        return sync(self.current_time_millis_unsafe)

    @property
    def current_time_nanos(self) -> Effect[int, Never, Never]:
        return sync(self.current_time_nanos_unsafe)

    @property
    def monotonic_time_nanos(self) -> Effect[int, Never, Never]:
        return sync(self.monotonic_time_nanos_unsafe)

    def sleep(self, duration: Duration) -> Effect[None, Never, Never]:
        def go() -> Effect[None, Never, Never]:
            request = SleepRequest(to_millis(duration), asyncio.Event())
            self.requests.put_nowait(request)
            return from_async(request.wake.wait).as_(None)

        return suspend(go)

    async def next_sleep(self, millis: float) -> SleepRequest:
        """The next sleep of ``millis``; sleeps of other lengths (per-attempt timeouts that
        their attempt outlived) are skipped."""
        while (request := await self.requests.get()).millis != millis:
            pass
        return request

    async def release(self, millis: float) -> None:
        request = await self.next_sleep(millis)
        self.now += millis
        request.wake.set()

    def pending(self) -> list[float]:
        found: list[float] = []
        while not self.requests.empty():
            found.append(self.requests.get_nowait().millis)
        return found


@dataclass
class Harness:
    server: ScriptedServer
    clock: GatedClock
    stopped: Ref[list[str]]
    clients: list[httpx.AsyncClient]

    def start(self, jobs: list[Job], workers: int = 2) -> asyncio.Task[Exit[list[Outcome], Never]]:
        def client(base_url: str) -> httpx.AsyncClient:
            opened = open_client(base_url)
            self.clients.append(opened)
            return opened

        fetcher = fetcher_layer(self.server.url, Policy(), client)
        eff = provide(Clock.context(self.clock))(program(fetcher, jobs, workers, self.stopped))
        return asyncio.create_task(run_exit(eff))


@asynccontextmanager
async def harness(routes: dict[str, list[Action]]) -> AsyncGenerator[Harness]:
    async with asyncio.timeout(BOUND), ScriptedServer(routes) as server:
        stopped = await run(Ref[list[str]].make([]))
        yield Harness(server, GatedClock(), stopped, [])
        await server.wait_until(lambda s: s.open_connections == 0)  # every socket released


async def finished(task: asyncio.Task[Exit[list[Outcome], Never]]) -> list[Outcome]:
    result = await task
    assert isinstance(result, Success), result
    return result.value


def path(key: str) -> str:
    return f"/documents/{key}"


async def test_transient_twice_then_success_backs_off_100_then_200():
    routes: dict[str, list[Action]] = {path("a"): [Respond(503), Disconnect(), document("a", "A")]}
    async with harness(routes) as h:
        task = h.start([Job(1, "a")])
        first = await h.clock.next_sleep(100)  # the backoff after the 503 is registered
        assert h.server.hits[path("a")] == 1
        first.wake.set()
        second = await h.clock.next_sleep(200)  # after the disconnect
        assert h.server.hits[path("a")] == 2
        second.wake.set()
        assert await finished(task) == [Fetched(Job(1, "a"), "A")]
        assert h.server.hits[path("a")] == 3
        assert 400 not in h.clock.pending()  # no third backoff
        assert h.clients[0].is_closed


@pytest.mark.parametrize("status", [501, 507, 599])
async def test_other_server_errors_retry_then_recover(status: int):
    async with harness({path("a"): [Respond(status), document("a", "A")]}) as h:
        task = h.start([Job(1, "a")])
        await h.clock.release(100)
        assert await finished(task) == [Fetched(Job(1, "a"), "A")]
        assert h.server.hits[path("a")] == 2


async def test_transient_retries_are_bounded_and_fail_with_the_last_error():
    async with harness({path("a"): [Respond(503)]}) as h:
        task = h.start([Job(1, "a")])
        for delay in (100, 200, 400):
            await h.clock.release(delay)
        assert await finished(task) == [Failed(Job(1, "a"), Transient("status 503"))]
        assert h.server.hits[path("a")] == 4  # the first attempt plus 3 retries


async def test_permanent_responses_are_never_retried():
    routes: dict[str, list[Action]] = {
        path("broken"): [Respond(200, "{not json")],
        path("other"): [document("someone-else", "Wrong")],
        path("gone"): [Respond(410)],
    }
    async with harness(routes) as h:
        jobs = [Job(1, "broken"), Job(2, "other"), Job(3, "gone"), Job(4, "missing")]
        outcomes = await finished(h.start(jobs))
        errors = {o.job.key: o.error for o in outcomes if isinstance(o, Failed)}
        assert errors == {
            "broken": Permanent("malformed body: 1 error(s)"),
            "other": Permanent("asked for 'other', got 'someone-else'"),
            "gone": Permanent("status 410"),
            "missing": Permanent("status 404"),
        }
        assert all(h.server.hits[path(job.key)] == 1 for job in jobs)
        assert set(h.clock.pending()) <= {TIMEOUT_MS}  # only per-attempt timeouts, no backoff


async def test_a_stalled_attempt_times_out_as_transient_and_its_connection_is_closed():
    async with harness({path("a"): [Stall(), document("a", "A")]}) as h:
        task = h.start([Job(1, "a")])
        await h.server.wait_until(lambda s: s.hits[path("a")] == 1)  # the server is stalling
        await h.clock.release(TIMEOUT_MS)  # attempt 1's timeout fires
        await h.server.wait_until(lambda s: s.in_flight == 0)  # the stalled request was dropped
        await h.clock.release(100)  # a timeout is Transient, so it backs off and retries
        assert await finished(task) == [Fetched(Job(1, "a"), "A")]
        assert h.server.hits[path("a")] == 2


async def test_workers_bound_concurrency_drain_the_queue_and_are_joined():
    gate = asyncio.Event()
    keys = [f"k{i}" for i in range(5)]
    routes: dict[str, list[Action]] = {
        path(k): [Respond(200, {"key": k, "title": k.upper()}, hold=gate)] for k in keys
    }
    async with harness(routes) as h:
        task = h.start([Job(i, k) for i, k in enumerate(keys)], workers=2)
        await h.server.wait_until(lambda s: s.in_flight == 2)  # both workers are blocked
        gate.set()
        outcomes = await finished(task)
        assert sorted(o.job.id for o in outcomes) == list(range(5))  # none lost or duplicated
        assert h.server.peak_in_flight == 2
        assert sorted(await run(h.stopped.get())) == ["worker-0", "worker-1"]


async def test_jobs_with_the_same_key_share_one_fetch():
    routes: dict[str, list[Action]] = {
        path("a"): [document("a", "A")],
        path("b"): [document("b", "B")],
    }
    async with harness(routes) as h:
        jobs = [Job(1, "a"), Job(2, "a"), Job(3, "b"), Job(4, "a")]
        outcomes = await finished(h.start(jobs))
        assert sorted(o.job.id for o in outcomes) == [1, 2, 3, 4]
        assert all(isinstance(o, Fetched) for o in outcomes)
        assert h.server.hits == {path("a"): 1, path("b"): 1}


async def test_cancelling_the_run_releases_the_socket_the_client_and_the_workers():
    async with harness({path("a"): [Stall()]}) as h:
        task = h.start([Job(1, "a"), Job(2, "a")])
        await h.server.wait_until(lambda s: s.hits[path("a")] == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # run_exit returned only after the finalizers ran: workers stopped, client closed...
        assert sorted(await run(h.stopped.get())) == ["worker-0", "worker-1"]
        assert h.clients[0].is_closed
        # ...and the server sees the stalled connection closed (checked again on harness exit).
        await h.server.wait_until(lambda s: s.open_connections == 0 and s.in_flight == 0)


async def test_server_teardown_closes_connections_and_handlers_when_the_block_fails():
    server = ScriptedServer({path("a"): [Stall()]})
    requests: list[asyncio.Task[httpx.Response]] = []
    async with httpx.AsyncClient(trust_env=False) as client:
        with pytest.raises(RuntimeError, match="boom"):
            async with asyncio.timeout(BOUND), server:
                requests.append(asyncio.create_task(client.get(server.url + path("a"))))
                await server.wait_until(lambda s: s.in_flight == 1)
                raise RuntimeError("boom")
        with pytest.raises(httpx.TransportError):
            await requests[0]  # the server closed the connection under it
    assert server.open_connections == 0 and server.in_flight == 0


async def test_the_runnable_demo():
    async with asyncio.timeout(BOUND), ScriptedServer(demo_routes()) as server:
        outcomes = await main(server.url)  # live Clock: real 100 + 200 ms backoff
    by_id = {o.job.id: o for o in outcomes}
    assert sorted(by_id) == [job.id for job in DEMO_JOBS]
    assert by_id[1] == Fetched(DEMO_JOBS[0], "Retry guide") and by_id[3] == Fetched(
        DEMO_JOBS[2], "Retry guide"
    )
    assert by_id[4] == Failed(DEMO_JOBS[3], Permanent("status 404"))
    assert server.hits[path("guide")] == 3  # two transient failures, one success, one cache entry
