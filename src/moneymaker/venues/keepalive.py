"""Keeps a venue's order connection open between orders.

httpx closes idle pooled connections after 5 s by default, and the venues close them after a
while too (Kalshi between 60 and 120 s idle, PM US after more than 300 s). A new connection
costs a TCP + TLS handshake, roughly 100-250 ms more per order. Order clients are therefore
built with ORDER_LIMITS, which never expires an idle connection on our side, and a KeepAlive
sends one cheap read whenever the client has had no response for idle_s seconds.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable, Iterator
from contextvars import ContextVar
from typing import Any

import httpx
import structlog

log = structlog.get_logger(__name__)

ORDER_LIMITS = httpx.Limits(max_connections=100, max_keepalive_connections=20,
                            keepalive_expiry=None)
TICK_S = 5.0
CONNECT_EVENT = "connection.connect_tcp.started"

_connects: ContextVar[list[str] | None] = ContextVar("moneymaker_connects", default=None)


@contextlib.contextmanager
def watch_connects() -> Iterator[list[str]]:
    """Yields a list that collects each new connection opened by requests in this context.

    Requests sent by other tasks, such as the keep-alive itself, are not counted.
    """
    seen: list[str] = []
    token = _connects.set(seen)
    try:
        yield seen
    finally:
        _connects.reset(token)


def record_connect(host: str) -> None:
    """Notes a new connection to host in the current watch_connects list, if any."""
    seen = _connects.get()
    if seen is not None:
        seen.append(host)


class KeepAlive:
    """Sends read() when the client has been idle for idle_s seconds, checking every tick_s.

    read() returns False when it chose not to send (no rate-limit token free right now).
    Every response on the client counts as activity, through the hooks() it is built with.
    Failures are logged and retried on the next tick; idle_s of 0 or less disables it.
    """

    def __init__(self, name: str, read: Callable[[], Awaitable[Any]], idle_s: float,
                 tick_s: float = TICK_S, clock: Callable[[], float] = time.monotonic) -> None:
        self.name = name
        self.read = read
        self.idle_s = idle_s
        self.tick_s = tick_s
        self.clock = clock
        self.last_activity = clock()
        self.connects = 0
        self.sent = 0
        self.failures = 0
        self._task: asyncio.Task | None = None

    def hooks(self) -> dict[str, list[Callable[..., Awaitable[None]]]]:
        """Returns the httpx event hooks that track activity and new connections."""
        return {"request": [self._on_request], "response": [self._on_response]}

    async def _on_request(self, request: httpx.Request) -> None:
        """Attaches a trace that counts the new connections this request opens."""
        host = request.url.host

        async def trace(event: str, info: dict[str, Any]) -> None:
            if event == CONNECT_EVENT:
                self.connects += 1
                record_connect(host)

        request.extensions["trace"] = trace

    async def _on_response(self, response: httpx.Response) -> None:
        """Marks the client active."""
        self.last_activity = self.clock()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self) -> None:
        """Starts the background task unless it is disabled or already running."""
        if self.idle_s <= 0 or self.running:
            return
        self.last_activity = self.clock()
        self._task = asyncio.create_task(self._run(), name=f"keepalive-{self.name}")

    async def stop(self) -> None:
        """Cancels the background task and waits for it to end."""
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self.tick_s)
            await self.tick()

    async def tick(self) -> bool:
        """Sends the read when the client has been idle for idle_s; returns True if it did.

        Never raises: a failed read is logged and the next tick tries again.
        """
        idle = self.clock() - self.last_activity
        if idle < self.idle_s:
            return False
        before = self.connects
        try:
            if await self.read() is False:
                log.debug("keepalive.skipped", venue=self.name, idle_s=round(idle, 1))
                return False
        except Exception as exc:
            self.failures += 1
            log.warning("keepalive.failed", venue=self.name, idle_s=round(idle, 1),
                        error=repr(exc)[:200])
            return False
        self.sent += 1
        self.last_activity = self.clock()
        log.debug("keepalive.sent", venue=self.name, idle_s=round(idle, 1),
                  new_connection=self.connects > before)
        return True
