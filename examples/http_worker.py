"""Fetch documents over real HTTP with bounded workers, bounded retry and a shared cache.

Run: uv run python examples/http_worker.py   (starts a local scripted server; no network)

    jobs ──► Queue.bounded(workers) ──► worker x N ──► Fetcher.get(key)
                                                         │ Cache: one lookup per key
                                                         ▼
                              retry(attempt, up_to(exponential(backoff), times=retries),
                                    while_=is_transient)
                                                         │ one attempt, under timeout:
                                                         ▼
                              GET /documents/{key} → classify status → validate body

What is retried, and why only this: the request is an idempotent GET, so sending it again
cannot change server state. A write (POST, PUT with side effects) is NOT safe to retry this
way: a timed-out or disconnected write may already have been applied. Give writes an
idempotency key the server deduplicates, or do not retry them.

- Transient (retried): 408, 429, 5xx, a transport error (refused, reset, disconnect), and the
  per-attempt timeout. The timeout bounds ONE attempt; the whole fetch can take up to
  ``(retries + 1) * attempt_timeout`` plus the backoff delays.
- Permanent (fails at once): any other non-200 status, a body that is not a valid Document, or
  a Document for another key. Validation runs inside the attempt, so ``while_`` sees it.
- After the last retry the fetch fails with the last Transient. The Cache keeps failures as well
  as successes for ``cache_ttl``; an interrupted fetch is not cached.

Resources: the httpx client is opened by the Fetcher layer and closed when its scope closes,
however the run ends. Workers are scoped fibers; interrupting the run interrupts them, which
cancels the in-flight request (closing its connection) before the client is closed.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Never

import httpx
from pydantic import BaseModel, ValidationError

from peffect import (
    Done,
    Effect,
    Fiber,
    Layer,
    Queue,
    Ref,
    Tag,
    TagBinding,
    TimeoutError,
    acquire_release,
    add_finalizer,
    attempt,
    fail,
    fork_scoped,
    gen,
    provide_layer,
    run,
    scoped,
    succeed,
    suspend,
    sync,
    timeout,
)
from peffect.cache import Cache
from peffect.duration import Input
from peffect.pull import catch_done
from peffect.retry import retry
from peffect.schedule import exponential, up_to


class Document(BaseModel):
    key: str
    title: str


@dataclass(frozen=True)
class Job:
    id: int
    key: str


@dataclass(frozen=True)
class Transient:
    reason: str


@dataclass(frozen=True)
class Permanent:
    reason: str


type HttpError = Transient | Permanent


def is_transient(error: HttpError) -> bool:
    return isinstance(error, Transient)


@dataclass(frozen=True)
class Policy:
    attempt_timeout: Input = "2 seconds"
    backoff: Input = "100 millis"  # waits 100, 200, 400 ms between the 4 attempts
    retries: int = 3
    cache_capacity: int = 256
    cache_ttl: Input = "1 minute"


def open_client(base_url: str) -> httpx.AsyncClient:
    # trust_env=False: no proxy or netrc from the environment, so loopback stays loopback.
    # timeout=None: the per-attempt timeout is peffect's, on the fiber's Clock, so it covers
    # connect, send and the body read together, and a provided Clock can drive it.
    return httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=None)


# -- one attempt ---------------------------------------------------------------------------------


def decode(key: str, response: httpx.Response) -> Effect[Document, HttpError, Never]:
    status = response.status_code
    if status in (408, 429) or 500 <= status < 600:
        return fail(Transient(f"status {status}"))
    if status != 200:
        return fail(Permanent(f"status {status}"))
    try:
        doc = Document.model_validate_json(response.content)
    except ValidationError as error:
        return fail(Permanent(f"malformed body: {error.error_count()} error(s)"))
    if doc.key != key:
        return fail(Permanent(f"asked for {key!r}, got {doc.key!r}"))
    return succeed(doc)


def get_once(
    client: httpx.AsyncClient, key: str, policy: Policy
) -> Effect[Document, HttpError, Never]:
    """One GET, classified and validated, bounded by the per-attempt timeout."""

    def transport(error: httpx.TransportError) -> Effect[Never, HttpError, Never]:
        return fail(Transient(f"transport: {type(error).__name__}"))

    def timed_out(error: HttpError | TimeoutError) -> Effect[Never, HttpError, Never]:
        # timeout adds peffect's TimeoutError to E; name it Transient so while_ retries it.
        return fail(Transient("attempt timed out") if isinstance(error, TimeoutError) else error)

    request = attempt(lambda: client.get(f"/documents/{key}"), catch=httpx.TransportError)
    one = request.catch_all(transport).flat_map(lambda response: decode(key, response))
    return timeout(one, policy.attempt_timeout).catch_all(timed_out)


def fetch(
    client: httpx.AsyncClient, key: str, policy: Policy
) -> Effect[Document, HttpError, Never]:
    schedule = up_to(exponential(policy.backoff), times=policy.retries)
    return retry(get_once(client, key, policy), schedule, while_=is_transient)


# -- the Fetcher service: client + cache, scoped ---------------------------------------------------


@dataclass(frozen=True)
class FetcherService:
    get: Callable[[str], Effect[Document, HttpError, Never]]


class Fetcher(Tag[FetcherService], key="http-worker/Fetcher"): ...


class FetcherBinding(TagBinding[FetcherService, Fetcher]): ...


def fetcher_layer(
    base_url: str,
    policy: Policy | None = None,
    client: Callable[[str], httpx.AsyncClient] = open_client,
) -> Layer[Fetcher]:
    settings = policy or Policy()

    @gen
    def build():
        opened = yield from acquire_release(
            sync(lambda: client(base_url)),
            lambda c, _exit: attempt(c.aclose),
        )
        cache = yield from Cache[str, Document, HttpError].make(
            lookup=lambda key: fetch(opened, key, settings),
            capacity=settings.cache_capacity,
            time_to_live=settings.cache_ttl,
        )
        return FetcherService(cache.get)

    return Layer.effect(FetcherBinding, build())


# -- bounded workers -------------------------------------------------------------------------------


@dataclass(frozen=True)
class Fetched:
    job: Job
    title: str


@dataclass(frozen=True)
class Failed:
    job: Job
    error: HttpError


type Outcome = Fetched | Failed


@gen
def worker(
    name: str, inbox: Queue[Job, Done], outcomes: Ref[list[Outcome]], stopped: Ref[list[str]]
):
    fetcher = yield from Fetcher()

    def process(job: Job) -> Effect[None, Never, Never]:
        result: Effect[Outcome, HttpError, Never] = fetcher.get(job.key).map(
            lambda doc: Fetched(job, doc.title)
        )
        recovered = result.catch_all(lambda error: succeed(Failed(job, error)))
        return recovered.flat_map(lambda outcome: outcomes.update(lambda old: [*old, outcome]))

    def loop() -> Effect[None, Done, Never]:
        return inbox.take().flat_map(process).flat_map(lambda _: suspend(loop))

    yield from catch_done(suspend(loop), lambda _: succeed(None)).ensuring(
        stopped.update(lambda old: [*old, name])
    )


@gen
def run_jobs(jobs: list[Job], workers: int, stopped: Ref[list[str]]):
    """Fetch every job with ``workers`` concurrent requests at most; outcomes in finish order.
    ``stopped`` collects each worker's name as it ends, however the run ends."""
    inbox = yield from Queue[Job, Done].bounded(workers)
    outcomes = yield from Ref[list[Outcome]].make([])
    # Registered before the workers, so on an exceptional exit they stop before the queue does.
    yield from add_finalizer(lambda _: inbox.shutdown().as_(None))
    fibers: list[Fiber[None, Never]] = []
    for i in range(workers):
        fibers.append((yield from fork_scoped(worker(f"worker-{i}", inbox, outcomes, stopped))))
    yield from inbox.offer_all(jobs)  # blocks while the queue is full
    yield from inbox.end()
    yield from inbox.await_()  # drained: every job was taken...
    for fiber in fibers:
        yield from fiber.join()  # ...and every taken job finished
    return (yield from outcomes.get())


def program(
    fetcher: Layer[Fetcher], jobs: list[Job], workers: int, stopped: Ref[list[str]]
) -> Effect[list[Outcome], Never, Never]:
    return provide_layer(fetcher)(scoped(run_jobs(jobs, workers, stopped)))


DEMO_JOBS = [
    Job(1, "guide"),  # 503, then a disconnect, then 200: two retries
    Job(2, "notes"),
    Job(3, "guide"),  # same key: served by the cache, no new request
    Job(4, "missing"),  # 404: permanent, not retried
    Job(5, "broken"),  # 200 with an invalid body: permanent, not retried
]


async def main(base_url: str) -> list[Outcome]:
    stopped = await run(Ref[list[str]].make([]))
    outcomes = await run(program(fetcher_layer(base_url), DEMO_JOBS, 2, stopped))
    for outcome in sorted(outcomes, key=lambda o: o.job.id):
        match outcome:
            case Fetched(job, title):
                print(f"job {job.id} {job.key}: {title}")
            case Failed(job, error):
                print(f"job {job.id} {job.key}: {type(error).__name__} ({error.reason})")
    return outcomes


if __name__ == "__main__":
    from http_worker_server import ScriptedServer, demo_routes  # examples/ is sys.path[0]

    async def demo() -> None:
        async with ScriptedServer(demo_routes()) as server:
            await main(server.url)

    asyncio.run(demo())
