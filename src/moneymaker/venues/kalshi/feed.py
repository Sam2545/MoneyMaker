"""Kalshi's order book WebSocket: one connection's frames, and the merge of several.

Kalshi sends deltas, so unlike Polymarket's full states no message may be missed or applied
twice. Every delta carries the market's exchange clock, the same on every connection
(docs.kalshi.com/websockets/orderbook-updates): several deltas can share a clock, every
connection sends them in the same order, and a snapshot holds exactly the changes up to its own
clock. So (clock, how many deltas had that clock) places a change in its market's sequence on
any connection, and ClockMerge passes each change on once, from whichever connection had it
first, without building a book per connection.
"""
from __future__ import annotations

import asyncio
import json
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any
from urllib.parse import urlparse

import orjson
import structlog
import websockets

from moneymaker.backoff import backoff_delay
from moneymaker.venues.allowlist import Allowlist, Endpoint
from moneymaker.venues.base import DEADLINE_RENEW_S
from moneymaker.venues.tls import ws_ssl_for

log = structlog.get_logger(__name__)

WS_ALLOWLIST = Allowlist("kalshi-ws", [Endpoint("GET", "/trade-api/ws/v2")])
KALSHI_WS_CLOSE_TIMEOUT_S = 1.0
CLOCK_RESET_S = 5.0
"""A snapshot older than a state applied this long ago means the exchange's clock went back
(maintenance), not that the connection is a little behind."""
WHOLE = float("inf")
"""The place of a snapshot within its clock: after every delta that shares it."""


class KalshiSeqGap(Exception):
    pass


class KalshiFeedLost(Exception):
    """The WebSocket is open but its book feed has stopped: a subscription error or silence."""


class ClockBroken(Exception):
    """The connections cannot be merged by clock from here: it is missing, went back, or two
    connections sent different changes for the same place. Every connection must start over."""


async def book_frames(
    url: str, headers: Callable[[str, str], dict[str, str]], tickers: Sequence[str], *,
    silence_s: float, ping_interval_s: float, max_backoff_s: float, conn: int = 0,
    on_state: Callable[[bool], None] | None = None,
    before_connect: Callable[[], Awaitable[None]] | None = None,
) -> AsyncIterator[tuple[dict[str, Any], str | bytes]]:
    """Yields one connection's orderbook_snapshot and orderbook_delta frames, decoded and raw.

    Reconnects with backoff on disconnect, silence or a sequence gap; the snapshots that follow
    replace every book. on_state hears True once subscribed and False on each disconnect.
    before_connect is awaited before every connect.
    """
    path = urlparse(url).path
    WS_ALLOWLIST.check("GET", path)
    attempt = 0
    loop = asyncio.get_running_loop()
    while True:
        last_seq: dict[int, int] = {}
        try:
            if before_connect is not None:
                await before_connect()
            async with websockets.connect(
                url,
                ssl=ws_ssl_for(url),
                additional_headers=headers("GET", path),
                ping_interval=ping_interval_s,
                max_size=None,
                # Kalshi sometimes never answers the close handshake; the default 10 s
                # wait only delays freeing the old socket.
                close_timeout=KALSHI_WS_CLOSE_TIMEOUT_S,
                # Messages are small and frequent: inflating each one cost more CPU than
                # the bandwidth it saved.
                compression=None,
            ) as ws:
                await ws.send(json.dumps({
                    "id": 1,
                    "cmd": "subscribe",
                    "params": {"channels": ["orderbook_delta"], "market_tickers": list(tickers)},
                }))
                if on_state is not None:
                    on_state(True)
                renew_s = min(DEADLINE_RENEW_S, silence_s / 4)
                try:
                    # One deadline for the connection, pushed forward at most every
                    # renew_s, instead of a timer created and cancelled per message.
                    async with asyncio.timeout(silence_s) as deadline:
                        renewed = loop.time()
                        while True:
                            raw = await ws.recv()
                            now = loop.time()
                            if now - renewed >= renew_s:
                                deadline.reschedule(now + silence_s)
                                renewed = now
                            frame = orjson.loads(raw)
                            kind = frame.get("type")
                            if kind == "error":
                                log.error("kalshi.ws_error", frame=frame, conn=conn)
                                if frame.get("sid") is not None:
                                    # A subscription-level error (such as code 25, buffer
                                    # overflow) ends that subscription's deltas while the
                                    # socket stays open.
                                    raise KalshiFeedLost(
                                        f"subscription error: {frame.get('msg')}")
                                continue
                            if kind not in ("orderbook_snapshot", "orderbook_delta"):
                                continue
                            sid, seq = frame.get("sid"), frame.get("seq")
                            if sid is not None and seq is not None:
                                prev = last_seq.get(sid)
                                if prev is not None and seq != prev + 1:
                                    raise KalshiSeqGap(
                                        f"sid {sid}: expected {prev + 1}, got {seq}")
                                last_seq[sid] = seq
                            attempt = 0
                            yield frame, raw
                except TimeoutError:
                    raise KalshiFeedLost(f"no frame for {silence_s:g} s") from None
        except (OSError, TimeoutError, websockets.WebSocketException, KalshiSeqGap,
                KalshiFeedLost) as exc:
            delay = backoff_delay(attempt, cap=max_backoff_s)
            log.warning("kalshi.ws_reconnect", error=repr(exc), delay=round(delay, 2), conn=conn)
            if on_state is not None:
                on_state(False)
            attempt += 1
            await asyncio.sleep(delay)


class ClockMerge:
    """Decides, frame by frame, which connection's frames make up one gapless stream.

    The merged stream is always at the furthest place any connection has reached. A connection
    is never past that place before its next frame is offered, and it skips none itself, so a
    delta past it is exactly the next change: no gap can open whichever connection leads.
    """

    def __init__(self, copies: int, clock: Callable[[], float] = time.monotonic) -> None:
        """Starts with copies connections, none of which has sent anything."""
        self.time = clock
        self.at: list[dict[str, tuple[int, float]]] = [{} for _ in range(copies)]
        self.merged: dict[str, tuple[int, float]] = {}
        self.moved: dict[str, float] = {}
        self.last: dict[str, tuple[Any, Any, Any]] = {}
        self.first: Counter[int] = Counter()
        self.dropped = 0

    def lost(self, conn: int) -> None:
        """Forgets a connection's places: it starts again from its next snapshots."""
        self.at[conn] = {}

    def clear(self) -> None:
        """Forgets everything, once no connection is left to keep the merged stream going."""
        self.at = [{} for _ in self.at]
        self.merged.clear()
        self.moved.clear()
        self.last.clear()

    def offer(self, conn: int, frame: dict[str, Any]) -> bool:
        """Returns True when the frame is news and belongs in the merged stream.
        Raises ClockBroken when the connections can no longer be compared."""
        msg = frame["msg"]
        ticker, clock = msg.get("market_ticker", ""), msg.get("clock")
        if clock is None:
            raise ClockBroken("frame without a clock")
        mine = self.at[conn].get(ticker)
        merged = self.merged.get(ticker)
        if frame["type"] == "orderbook_snapshot":
            return self._offer_snapshot(conn, ticker, (clock, WHOLE), mine, merged, msg)
        if mine is None:
            return False
        if clock < mine[0] or (clock == mine[0] and mine[1] == WHOLE):
            raise ClockBroken(f"{ticker}: clock {clock} after {mine[0]}")
        place = (clock, mine[1] + 1 if clock == mine[0] else 0)
        self.at[conn][ticker] = place
        if merged is None or place > merged:
            self._pass(conn, ticker, place)
            self.last[ticker] = (msg["price_dollars"], msg["delta_fp"], msg["side"])
            return True
        if place == merged:
            change = (msg["price_dollars"], msg["delta_fp"], msg["side"])
            if self.last.get(ticker, change) != change:
                raise ClockBroken(f"{ticker}: connections differ at clock {clock}")
        self.dropped += 1
        return False

    def _offer_snapshot(self, conn: int, ticker: str, place: tuple[int, float],
                        mine: tuple[int, float] | None, merged: tuple[int, float] | None,
                        msg: dict[str, Any]) -> bool:
        """Takes a snapshot that is newer than the merged stream, or that empties a market."""
        self.at[conn][ticker] = place
        if merged is None or place > merged:
            self._pass(conn, ticker, place)
            self.last.pop(ticker, None)
            return True
        if not msg.get("yes_dollars_fp") and not msg.get("no_dollars_fp"):
            # Kalshi empties a determined market on a running subscription. A new connection's
            # empty snapshot is only old news.
            return mine is not None
        if place[0] < merged[0] and self.time() - self.moved[ticker] > CLOCK_RESET_S:
            raise ClockBroken(f"{ticker}: snapshot at clock {place[0]}, long past {merged[0]}")
        self.dropped += 1
        return False

    def _pass(self, conn: int, ticker: str, place: tuple[int, float]) -> None:
        """Moves the merged stream to place, credited to conn."""
        self.merged[ticker] = place
        self.moved[ticker] = self.time()
        self.first[conn] += 1
