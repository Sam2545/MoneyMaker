"""Measures when Polymarket US's private websocket reports our orders, next to the HTTP reply.

The live process learns of a PM fill from the order's HTTP reply. PM also pushes order
updates on its private websocket; on 2026-12-24 a SOL order was filled 18 ms after sending
but answered at 316 ms. This watcher only measures, so a later change can decide whether to
start the Kalshi hedge on the first of the two: it changes no trading.

It runs on a thread of its own with its own event loop, so its connection, decoding and
logging never run on the trading loop. The trading loop's only part is
PolymarketUSClient.order_times: the send and reply time of each order, kept in memory. Every
COMPARE_EVERY_S the thread matches each order there (once its reply is COMPARE_AFTER_S old)
against the websocket messages that name its order id and logs one pm_ws.compare line:
milliseconds from send to the HTTP reply, to the first message about the order and to the
first one reporting a fill, and how much earlier or later than the reply the websocket was.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
from collections import deque
from typing import Any

import structlog
import websockets

from moneymaker.execution.gate import GATE
from moneymaker.venues.tls import ws_ssl_for

log = structlog.get_logger(__name__)

PRIVATE_WS_URL = "wss://api.polymarket.us/v1/ws/private"
PRIVATE_WS_PATH = "/v1/ws/private"
COMPARE_EVERY_S = 5.0
COMPARE_AFTER_S = 6.0
KEEP_S = 120.0
SAMPLE_MESSAGES = 3


def filled_quantity(raw: str) -> float:
    """Returns the cumQuantity (contracts filled so far) of an order update, 0 when absent.
    A message names an order's fill status whatever it is, so the filled amount, not a word,
    tells a fill from a no-fill."""
    try:
        update = json.loads(raw).get("orderSubscriptionUpdate") or {}
        order = (update.get("execution") or {}).get("order") or update.get("order") or {}
        return float(order.get("cumQuantity") or 0)
    except (ValueError, TypeError, AttributeError):
        return 0.0


def first_times(order_id: str, messages: list[tuple[int, str]]) -> tuple[int | None, int | None]:
    """Returns the arrival (ns) of the first message naming order_id and of the first of
    those reporting contracts filled, each None when there is none."""
    first = fill = None
    for at, raw in messages:
        if order_id not in raw:
            continue
        if first is None:
            first = at
        if filled_quantity(raw) > 0:
            fill = at
            break
    return first, fill


def compare_line(order: tuple[str, str, int, int], messages: list[tuple[int, str]]
                 ) -> dict[str, Any]:
    """Returns the pm_ws.compare fields for one order (id, slug, send ns, reply ns)."""
    order_id, slug, sent, replied = order
    first, fill = first_times(order_id, messages)

    def ms(t: int | None) -> float | None:
        return None if t is None else round((t - sent) / 1e6, 1)

    out = {"order": order_id, "market": slug, "reply_ms": ms(replied), "ws_first_ms": ms(first),
           "ws_fill_ms": ms(fill)}
    seen = fill or first
    out["ws_vs_reply_ms"] = None if seen is None else round((seen - replied) / 1e6, 1)
    return out


class PrivateOrderWatch:
    """The measuring thread; see the module doc. start() and stop() are called from the
    trading loop's thread and return at once."""

    def __init__(self, client: Any, url: str = PRIVATE_WS_URL) -> None:
        self.client, self.url = client, url
        self.messages: deque[tuple[int, str]] = deque()
        self.reported: set[str] = set()
        self.samples = 0
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._main, name="pm-private-ws", daemon=True)
        self.task: asyncio.Future | None = None

    def start(self) -> None:
        """Starts the thread."""
        self.thread.start()

    def stop(self) -> None:
        """Stops the thread's work; the daemon thread ends with the process."""
        if self.task is not None:
            self.loop.call_soon_threadsafe(self.task.cancel)

    def _main(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.task = self.loop.create_task(self._run())
        with contextlib.suppress(asyncio.CancelledError, Exception):
            self.loop.run_until_complete(self.task)

    async def _run(self) -> None:
        compare = asyncio.create_task(self._compare_forever())
        try:
            await self._listen_forever()
        finally:
            compare.cancel()

    async def _listen_forever(self) -> None:
        """Connects, subscribes to our order updates and records each message's arrival;
        reconnects with backoff. Failures are logged and never reach trading."""
        delay = 1.0
        while True:
            try:
                headers = self.client.signer.headers("GET", PRIVATE_WS_PATH)
                async with websockets.connect(self.url, ssl=ws_ssl_for(self.url),
                                              additional_headers=headers,
                                              ping_interval=10, max_size=None,
                                              compression=None) as ws:
                    await ws.send(json.dumps({"subscribe": {
                        "requestId": "orders", "subscriptionType": "SUBSCRIPTION_TYPE_ORDER"}}))
                    log.info("pm_ws.subscribed")
                    delay = 1.0
                    async for raw in ws:
                        # Only the arrival time and the raw message here: decoding, logging
                        # and comparing wait for the trade gate (compare).
                        self.messages.append((time.time_ns(), raw))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("pm_ws.disconnected", error=repr(exc)[:200], retry_s=delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60.0)

    async def _compare_forever(self) -> None:
        while True:
            await asyncio.sleep(COMPARE_EVERY_S)
            GATE.wait("pm_ws")
            try:
                self.compare(time.time_ns())
            except Exception as exc:
                log.warning("pm_ws.compare_failed", error=repr(exc)[:200])

    def compare(self, now: int) -> None:
        """Logs a pm_ws.compare line for each order whose reply is COMPARE_AFTER_S old and not
        yet reported, then forgets messages older than KEEP_S."""
        messages = [(at, raw if isinstance(raw, str) else raw.decode(errors="replace"))
                    for at, raw in list(self.messages)]
        for _, text in messages[:SAMPLE_MESSAGES - self.samples]:
            self.samples += 1
            log.info("pm_ws.sample", message=text[:600])
        for order in list(self.client.order_times):
            order_id, _, _, replied = order
            if not order_id or order_id in self.reported:
                continue
            if now - replied < COMPARE_AFTER_S * 1e9:
                continue
            self.reported.add(order_id)
            log.info("pm_ws.compare", **compare_line(order, messages))
        cutoff = now - KEEP_S * 1e9
        while self.messages and self.messages[0][0] < cutoff:
            self.messages.popleft()
        if len(self.reported) > 5000:
            self.reported = {o[0] for o in list(self.client.order_times)}
