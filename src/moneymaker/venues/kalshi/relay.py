"""The Kalshi book relay: one process reads Kalshi's book feed over several connections and
hands each change once, over a Unix socket, to the processes that trade on it.

Reading Kalshi over 6 connections cuts its late deliveries (when one connection was over
150 ms late, the first of six had the delta a median 105 ms after Kalshi stamped it), but
receiving the copies cost the trading process's event loop: 6 connections in process
nearly doubled its CPU and stalled it 10-34 ms (2026-12-25). In a benchmark of the options
on the server, the relay kept the consumer's loop clean (worst 5 ms in 2 minutes, none over
10 ms, against 10 ms for one direct connection), used 3.4% of a core in the consumer
against 8.7% for one direct connection, and added a median 41 us (p99 0.8 ms) to hand a
change over.

Wire format: each message is a 4-byte big-endian length, then JSON.
  consumer -> relay: {"subscribe": [tickers]}            (replaces its markets)
  relay -> consumer: Kalshi's orderbook_delta frame, as received (its sid and seq are the
                     relay connection's and are not checked)
                     {"type": "relay_snapshot", "msg": {"market_ticker", "bids", "asks",
                      "ts_ms"}}                          (a whole YES-perspective book)
                     {"type": "relay_lost", "msg": {"market_ticker"}}  (no synced book)
                     {"type": "relay_ping"}              (every RELAY_PING_S)

The relay follows, per market, the connection holding the newest state (client.Follower).
It forwards that connection's delta only when consumers can apply it to the book they hold:
the connection is the one already followed, or it was exactly level with it (same counted
mark) before this delta. Otherwise, as when it switches after a drop, after a reconnect, or
when two connections' counts of one millisecond cannot be trusted, it sends the whole book.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import struct
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import orjson
import structlog

from moneymaker.models import Venue
from moneymaker.orderbook import OrderBook
from moneymaker.venues.kalshi.client import Follower, KalshiClient, apply_ws_delta, next_mark

log = structlog.get_logger(__name__)

HEADER = struct.Struct("!I")
RELAY_PING_S = 1.0
"""How often the relay pings each consumer, so a quiet market is not mistaken for a dead
relay."""
SWAP_TIMEOUT_S = 10.0
"""How long a new market set's connections may take to sync every market before the relay
switches to them anyway (markets still unsynced are then reported lost)."""
MAX_BUFFER = 8 << 20
"""A consumer whose unsent output passes this many bytes is dropped instead of buffered."""


def encode(payload: bytes) -> bytes:
    """Returns payload framed for the wire."""
    return HEADER.pack(len(payload)) + payload


class Frames:
    """Splits a byte stream into the wire's messages."""

    def __init__(self) -> None:
        """Starts with nothing buffered."""
        self.buf = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        """Adds data and returns every complete message it finished."""
        buf = self.buf
        buf += data
        out = []
        at = 0
        n = len(buf)
        while n - at >= 4:
            size = HEADER.unpack_from(buf, at)[0]
            if n - at - 4 < size:
                break
            out.append(bytes(buf[at + 4 : at + 4 + size]))
            at += 4 + size
        if at:
            del buf[:at]
        return out


def snapshot_message(book: OrderBook) -> bytes:
    """Returns a relay_snapshot message holding book's levels and exchange time."""
    ts = book.exchange_ts
    return encode(orjson.dumps({"type": "relay_snapshot", "msg": {
        "market_ticker": book.venue_market_id,
        "bids": [[str(p), str(q)] for p, q in book.yes_bids.items()],
        "asks": [[str(p), str(q)] for p, q in book.yes_asks.items()],
        "ts_ms": None if ts is None else round(ts.timestamp() * 1000),
    }}))


def lost_message(ticker: str) -> bytes:
    """Returns a relay_lost message for ticker."""
    return encode(orjson.dumps({"type": "relay_lost", "msg": {"market_ticker": ticker}}))


PING = encode(b'{"type":"relay_ping"}')


def apply_message(books: dict[str, OrderBook], payload: bytes) -> OrderBook | None:
    """Applies one relay message to the consumer's books; returns the book it changed, or
    None (a ping, an unknown market, a delta for an unsynced book, or a lost market, whose
    book it invalidates)."""
    frame = orjson.loads(payload)
    kind = frame.get("type")
    if kind == "relay_ping":
        return None
    msg = frame["msg"]
    book = books.get(msg.get("market_ticker", ""))
    if book is None:
        return None
    if kind == "orderbook_delta":
        if not book.synced:
            return None
        apply_ws_delta(book, msg)
        return book
    if kind == "relay_snapshot":
        ts = msg.get("ts_ms")
        book.replace([(Decimal(p), Decimal(q)) for p, q in msg["bids"]],
                     [(Decimal(p), Decimal(q)) for p, q in msg["asks"]],
                     exchange_ts=None if ts is None else datetime.fromtimestamp(ts / 1000, UTC))
        return book
    if kind == "relay_lost":
        book.invalidate()
    return None


class RelayFollower(Follower):
    """A Follower that hands consumers messages: the delta just applied when they can apply
    it, otherwise the whole book. send(ticker, message) receives each."""

    def __init__(self, venue: Venue, ids: Sequence[str], copies: int,
                 send: Callable[[str, bytes], None]) -> None:
        """Creates each connection's books; send receives every message for consumers."""
        super().__init__(venue, ids, copies, out=lambda _book: None)
        self.send = send
        self.deltas = self.wholes = 0  # messages sent of each kind
        self.whole_why: dict[str, int] = {}

    def saw(self, conn: int, book: OrderBook, ts: int | None, raw: Any = None) -> None:
        """Records conn's frame and sends consumers what moves them to conn's state when
        conn now holds the newest one."""
        t = book.venue_market_id
        mine = self.fresh[conn]
        prev = mine.get(t)
        mine[t] = mark = next_mark(prev, ts)
        at = self.lead.get(t)
        if at == conn:
            delta = ts is not None and raw is not None
            why = "followed"
        elif at is None or not self.books[at][t].synced:
            delta, why = False, "unled"
        else:
            ahead = self.fresh[at].get(t, (-1, 0))
            if not mark > ahead:
                return
            # Level with the followed connection before this delta, by a counted mark: the
            # delta is the next change to the book consumers hold.
            delta = ts is not None and raw is not None and prev == ahead and prev[1] > 0
            why = ("uncounted" if prev is None or prev[1] == 0 or ahead[1] == 0
                   else "not level")
        self.lead[t] = conn
        self.first[conn] += 1
        if delta:
            self.deltas += 1
            self.send(t, encode(bytes(raw)))
        else:
            self.wholes += 1
            self.whole_why[why] = self.whole_why.get(why, 0) + 1
            self.send(t, snapshot_message(book))

    def lost(self, conn: int) -> None:
        """Moves each market conn led to the freshest other synced book, sending it whole,
        or reports the market lost when no connection has it synced."""
        self.fresh[conn].clear()
        for t, at in list(self.lead.items()):
            if at != conn:
                continue
            others = [i for i in range(len(self.books))
                      if i != conn and self.books[i][t].synced]
            if not others:
                del self.lead[t]
                self.send(t, lost_message(t))
                continue
            best = max(others, key=lambda i: self.fresh[i].get(t, (-1, 0)))
            self.lead[t] = best
            self.send(t, snapshot_message(self.books[best][t]))

    def book(self, ticker: str) -> OrderBook | None:
        """Returns the freshest synced book of ticker, or None."""
        at = self.lead.get(ticker)
        if at is not None and self.books[at][ticker].synced:
            return self.books[at][ticker]
        synced = [i for i in range(len(self.books)) if self.books[i][ticker].synced]
        if not synced:
            return None
        return self.books[max(synced, key=lambda i: self.fresh[i].get(ticker, (-1, 0)))][
            ticker]


class Consumer(asyncio.Protocol):
    """One consumer's connection to the relay."""

    def __init__(self, relay: Relay) -> None:
        """Stores the relay."""
        self.relay = relay
        self.transport: asyncio.Transport | None = None
        self.frames = Frames()
        self.markets: set[str] = set()
        self.out: list[bytes] = []  # messages waiting for this loop pass's write

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        """Keeps the transport."""
        self.transport = transport  # type: ignore[assignment]
        self.relay.connections.add(self)

    def data_received(self, data: bytes) -> None:
        """Handles subscribe messages."""
        for payload in self.frames.feed(data):
            try:
                msg = orjson.loads(payload)
                markets = [str(t) for t in msg["subscribe"]]
            except Exception as exc:
                log.warning("kalshi_relay.bad_message", error=repr(exc)[:200])
                continue
            self.relay.subscribe(self, markets)

    def connection_lost(self, exc: Exception | None) -> None:
        """Leaves the relay."""
        self.relay.connections.discard(self)
        self.relay.leave(self)

    def write(self, message: bytes) -> None:
        """Queues a message for one write at the end of this loop pass: every frame the
        Kalshi connections read in one pass goes out together, saving a system call per
        message on both sides for a delay of microseconds."""
        if not self.out:
            asyncio.get_running_loop().call_soon(self.flush)
        self.out.append(message)

    def flush(self) -> None:
        """Writes the queued messages, dropping a consumer that stopped reading."""
        data, self.out = b"".join(self.out), []
        t = self.transport
        if t is None or t.is_closing():
            return
        if t.get_write_buffer_size() > MAX_BUFFER:
            log.warning("kalshi_relay.consumer_dropped", buffered=t.get_write_buffer_size())
            t.abort()
            return
        t.write(data)


class Relay:
    """Serves the union of its consumers' markets from one set of Kalshi connections.

    A change of the market set starts the new set's connections while the old ones keep
    serving, and switches once every market of the new set is synced on a connection (or
    after SWAP_TIMEOUT_S), so markets kept across the change never go without a book.
    """

    def __init__(self, client: KalshiClient, path: str, copies: int) -> None:
        """Stores the Kalshi client, socket path and connections per market set."""
        self.client, self.path, self.copies = client, path, copies
        self.consumers: dict[Consumer, set[str]] = {}
        self.connections: set[Consumer] = set()  # every open one, subscribed or not
        self.ticker: asyncio.Task | None = None
        self.active: tuple[RelayFollower, list[asyncio.Task], frozenset[str]] | None = None
        self.pending: tuple[RelayFollower, list[asyncio.Task], frozenset[str]] | None = None
        self.pending_since = 0.0
        self.swaps = 0

    def subscribe(self, consumer: Consumer, markets: Sequence[str]) -> None:
        """Sets a consumer's markets, sends it the books already held, and changes the
        market set when the union moved."""
        consumer.markets = set(markets)
        self.consumers[consumer] = consumer.markets
        log.info("kalshi_relay.subscribe", markets=len(markets), consumers=len(self.consumers))
        if self.active is not None:
            follow = self.active[0]
            for t in markets:
                if t in self.active[2]:
                    book = follow.book(t)
                    consumer.write(snapshot_message(book) if book is not None
                                   else lost_message(t))
        self.update()

    def leave(self, consumer: Consumer) -> None:
        """Drops a consumer; its markets stay until the next change of the set."""
        self.consumers.pop(consumer, None)
        log.info("kalshi_relay.leave", consumers=len(self.consumers))

    def wanted(self) -> frozenset[str]:
        """Returns the union of the consumers' markets."""
        return frozenset().union(*self.consumers.values()) if self.consumers else frozenset()

    def update(self) -> None:
        """Starts connections for the consumers' market set when it differs from the one
        served or being started."""
        want = self.wanted()
        if not want:
            return
        target = self.pending or self.active
        if target is not None and target[2] == want:
            return
        if self.pending is not None:
            self.stop(self.pending)
        follow = RelayFollower(Venue.KALSHI, sorted(want), self.copies, lambda t, m: None)
        entry = (follow, [], want)
        follow.send = lambda t, m, e=entry: self.on_message(e, t, m)
        entry[1].extend(self.client.picows_connections(sorted(want), follow))
        self.pending = entry
        self.pending_since = asyncio.get_running_loop().time()
        log.info("kalshi_relay.starting", markets=len(want), connections=self.copies)

    def on_message(self, entry: tuple, ticker: str, message: bytes) -> None:
        """Broadcasts the active set's messages; promotes the pending set once synced."""
        if entry is self.active:
            self.broadcast(ticker, message)
        elif entry is self.pending and all(entry[0].book(t) is not None for t in entry[2]):
            self.promote()

    def promote(self) -> None:
        """Switches to the pending market set, sending every consumer its books whole."""
        old, self.active, self.pending = self.active, self.pending, None
        assert self.active is not None
        if old is not None:
            self.stop(old)
        self.swaps += 1
        follow, _, markets = self.active
        for t in markets:
            book = follow.book(t)
            self.broadcast(t, snapshot_message(book) if book is not None else lost_message(t))
        log.info("kalshi_relay.serving", markets=len(markets), swaps=self.swaps)

    def stop(self, entry: tuple) -> None:
        """Cancels a market set's connections."""
        for task in entry[1]:
            task.cancel()

    def broadcast(self, ticker: str, message: bytes) -> None:
        """Sends a message to every consumer of ticker."""
        for consumer, markets in self.consumers.items():
            if ticker in markets:
                consumer.write(message)

    async def tick(self) -> None:
        """Pings consumers and promotes a pending set that is taking too long."""
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(RELAY_PING_S)
            for consumer in list(self.consumers):
                consumer.write(PING)
            if (self.pending is not None
                    and loop.time() - self.pending_since > SWAP_TIMEOUT_S):
                log.warning("kalshi_relay.swap_timeout", markets=len(self.pending[2]))
                self.promote()

    async def serve(self) -> None:
        """Listens on the socket until cancelled."""
        loop = asyncio.get_running_loop()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(self.path)
        server = await loop.create_unix_server(lambda: Consumer(self), self.path)
        os.chmod(self.path, 0o600)
        log.warning("kalshi_relay.start", path=self.path, connections=self.copies)
        self.ticker = asyncio.create_task(self.tick())
        try:
            # Not server.serve_forever(): cancelled, it waits for every consumer to close
            # its connection before this cleanup could close them.
            await loop.create_future()
        finally:
            self.ticker.cancel()
            for entry in (self.active, self.pending):
                if entry is not None:
                    self.stop(entry)
            # Consumers keep their connections open, and the server waits for them to
            # close: close them, so stopping the relay never hangs.
            server.close()
            for consumer in list(self.connections):
                if consumer.transport is not None:
                    consumer.transport.abort()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self.path)


async def run_relay(settings: Any = None) -> None:
    """Runs the relay until SIGTERM or SIGINT, logging a heartbeat every minute."""
    import signal

    from moneymaker.config import get_settings

    settings = settings or get_settings()
    client = KalshiClient(settings)
    relay = Relay(client, settings.kalshi_relay_socket, settings.kalshi_relay_connections)
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(relay.serve())
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, task.cancel)

    async def heartbeat() -> None:
        while True:
            await asyncio.sleep(60)
            active = relay.active
            log.info("kalshi_relay.heartbeat", consumers=len(relay.consumers),
                     markets=0 if active is None else len(active[2]), swaps=relay.swaps,
                     first=None if active is None else ",".join(map(str, active[0].first)),
                     deltas=None if active is None else active[0].deltas,
                     wholes=None if active is None else active[0].wholes,
                     whole_why=None if active is None else active[0].whole_why)
    beat = asyncio.create_task(heartbeat())
    try:
        with contextlib.suppress(asyncio.CancelledError):
            await task
    finally:
        beat.cancel()
        await client.aclose()
