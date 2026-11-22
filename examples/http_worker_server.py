"""A scripted loopback HTTP/1.1 server for examples/http_worker.py and its tests.

It speaks just enough HTTP for one client: GET only, bounded request heads, Content-Length
bodies, keep-alive. Each path has a script of actions, one per request; the last action
repeats. What it saw (hits per path, open connections, requests in flight) is observable
through asyncio conditions, so a test waits on server state instead of sleeping.

    async with ScriptedServer({"/documents/a": [Respond(503), Respond(200, {...})]}) as server:
        ...server.url...
        await server.wait_until(lambda s: s.hits["/documents/a"] == 2)

Leaving the block closes the listener and every connection, and awaits every handler task,
whether the block ended normally or by an exception.
"""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from types import TracebackType

MAX_HEAD = 8192  # request line plus headers; a longer head is answered 431 and closed


@dataclass(frozen=True)
class Respond:
    """Answer with ``status`` and a JSON (dict) or raw (str) body, after ``hold`` is set."""

    status: int
    body: dict[str, object] | str = ""
    hold: asyncio.Event | None = None


@dataclass(frozen=True)
class Stall:
    """Read the request and never answer; ends when the client closes the connection."""


@dataclass(frozen=True)
class Disconnect:
    """Read the request and close the connection without a response."""


type Action = Respond | Stall | Disconnect


@dataclass
class ScriptedServer:
    routes: dict[str, list[Action]]
    hits: Counter[str] = field(default_factory=Counter[str])
    open_connections: int = 0
    in_flight: int = 0
    peak_in_flight: int = 0
    _changed: asyncio.Condition = field(default_factory=asyncio.Condition)
    _server: asyncio.Server | None = None
    _writers: set[asyncio.StreamWriter] = field(default_factory=set[asyncio.StreamWriter])
    _tasks: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]])

    @property
    def url(self) -> str:
        assert self._server is not None, "use ScriptedServer as an async context manager"
        host, port = self._server.sockets[0].getsockname()[:2]
        return f"http://{host}:{port}"

    async def __aenter__(self) -> ScriptedServer:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0, limit=MAX_HEAD)
        return self

    async def __aexit__(
        self,
        _type: type[BaseException] | None,
        _value: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        server, self._server = self._server, None
        if server is None:
            return
        server.close()  # stop accepting first, so no handler starts after the sweep below
        for writer in list(self._writers):
            writer.close()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await server.wait_closed()

    async def wait_until(self, ready: Callable[[ScriptedServer], bool]) -> None:
        """Return once ``ready(self)`` holds; it is checked after every state change."""
        async with self._changed:
            await self._changed.wait_for(lambda: ready(self))

    async def _notify(self) -> None:
        async with self._changed:
            self._changed.notify_all()

    def _next(self, path: str) -> Action:
        script = self.routes.get(path)
        if not script:
            return Respond(404, {"error": "no such document"})
        return script.pop(0) if len(script) > 1 else script[0]

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        self._writers.add(writer)
        self.open_connections += 1
        await self._notify()
        try:
            while await self._serve_one(reader, writer):
                pass
        except (ConnectionError, asyncio.IncompleteReadError):
            pass  # the client went away mid-request
        finally:
            writer.close()
            self._writers.discard(writer)
            self._tasks.discard(task)
            self.open_connections -= 1
            await asyncio.shield(self._notify())

    async def _serve_one(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
        """Serve one request; False when the connection should close."""
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except asyncio.IncompleteReadError:
            return False  # a clean close between requests
        except asyncio.LimitOverrunError:
            await _write(writer, 431, "request head too large", keep_alive=False)
            return False
        method, path, *_ = head.split(b"\r\n", 1)[0].decode("latin-1").split(" ")
        if method != "GET" or b"content-length:" in head.lower():
            await _write(writer, 405, "GET without a body only", keep_alive=False)
            return False
        self.hits[path] += 1
        self.in_flight += 1
        self.peak_in_flight = max(self.peak_in_flight, self.in_flight)
        await self._notify()
        try:
            return await self._act(self._next(path), reader, writer)
        finally:
            self.in_flight -= 1
            await asyncio.shield(self._notify())

    async def _act(
        self, action: Action, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        match action:
            case Respond(status, body, hold):
                if hold is not None:
                    await hold.wait()
                await _write(writer, status, body, keep_alive=True)
                return True
            case Stall():
                await reader.read()  # returns at EOF: the client closed the connection
                return False
            case Disconnect():
                return False


async def _write(
    writer: asyncio.StreamWriter, status: int, body: dict[str, object] | str, *, keep_alive: bool
) -> None:
    payload = (json.dumps(body) if isinstance(body, dict) else body).encode()
    head = (
        f"HTTP/1.1 {status} {HTTPStatus(status).phrase}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\n"
        f"Connection: {'keep-alive' if keep_alive else 'close'}\r\n\r\n"
    )
    writer.write(head.encode() + payload)
    await writer.drain()


def document(key: str, title: str) -> Respond:
    return Respond(200, {"key": key, "title": title})


def demo_routes() -> dict[str, list[Action]]:
    """The script examples/http_worker.py runs against: one path per outcome it shows."""
    return {
        "/documents/guide": [Respond(503), Disconnect(), document("guide", "Retry guide")],
        "/documents/notes": [document("notes", "Release notes")],
        "/documents/broken": [Respond(200, "{not json")],
        # "/documents/missing" has no route: the server answers 404.
    }
