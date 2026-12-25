"""The Kalshi book relay: framing, the consumer's book always matching the relay's under
randomized delivery and reconnects, and the relay and its consumer over a real socket,
including the fallback to a direct connection."""
import asyncio
import contextlib
import os
import random
import uuid
from decimal import Decimal
from types import SimpleNamespace

import orjson
import pytest

from moneymaker.config import Settings
from moneymaker.models import Venue
from moneymaker.orderbook import OrderBook
from moneymaker.venues.kalshi import client as kalshi_client
from moneymaker.venues.kalshi import relay as relay_mod
from moneymaker.venues.kalshi.client import apply_ws_delta
from moneymaker.venues.kalshi.relay import (
    Frames,
    Relay,
    RelayFollower,
    apply_message,
    encode,
    snapshot_message,
)

T = "KXETH15M-X"


def levels(book: OrderBook) -> tuple[dict, dict]:
    """Returns a book's YES bids and asks."""
    return dict(book.yes_bids), dict(book.yes_asks)


def test_frames_split_and_join_across_reads():
    """Messages split over reads, or several in one read, come out whole and in order."""
    wire = b"".join(encode(m) for m in (b'{"a":1}', b"x" * 300, b"{}"))
    f = Frames()
    got = []
    for i in range(0, len(wire), 7):
        got += f.feed(wire[i : i + 7])
    assert got == [b'{"a":1}', b"x" * 300, b"{}"] and not f.buf


def events(rng: random.Random, n: int) -> list[dict]:
    """Returns n Kalshi delta messages with ts_ms that often repeat (several per ms)."""
    out, ts = [], 1_000_000
    for _ in range(n):
        ts += rng.choice((0, 0, 0, 1, 1, 3))
        qty = rng.choice((5, 10, 25, -5, -10, -100))
        out.append({"market_ticker": T, "side": rng.choice(("yes", "no")),
                    "price_dollars": f"{rng.randint(30, 45) / 100:.4f}",
                    "delta_fp": f"{qty}.00", "ts_ms": ts})
    return out


def truths(evs: list[dict]) -> list[tuple[dict, dict]]:
    """Returns the true book's levels after each prefix of the events."""
    book = OrderBook(Venue.KALSHI, T)
    book.replace([(Decimal("0.30"), Decimal("100"))], [(Decimal("0.60"), Decimal("100"))])
    out = [levels(book)]
    for e in evs:
        apply_ws_delta(book, e)
        out.append(levels(book))
    return out


def schedule(rng: random.Random, evs: list[dict], conn: int) -> list[tuple]:
    """Returns one connection's (time, conn, action, arg) list: a snapshot of the true book
    after k events, each later event after its own delay, and drops followed by a fresh
    snapshot further on."""
    out, k, t = [], rng.randint(0, 5), 0.0
    t = evs[k]["ts_ms"] - evs[0]["ts_ms"] + rng.uniform(0, 3) if k < len(evs) else 0.0
    out.append((t, conn, "snapshot", k))
    i = k
    while i < len(evs):
        base = evs[i]["ts_ms"] - evs[0]["ts_ms"]
        t = max(t + 1e-6, base + rng.choice((0.1, 0.5, 2, 5, 20, 80)))
        if rng.random() < 0.01 and i < len(evs) - 10:
            out.append((t, conn, "drop", None))
            i = min(len(evs), i + rng.randint(0, 15))  # events the connection never gets
            t += rng.uniform(1, 30)
            out.append((t, conn, "snapshot", i))
            continue
        out.append((t, conn, "delta", i))
        i += 1
    return out


@pytest.mark.parametrize("seed", range(300))
def test_relay_consumer_book_always_matches_the_relays(seed):
    """Over 3 connections with their own delays, drops and late snapshots, every message the
    relay sends leaves the consumer's book equal to the book the relay follows, and the last
    leaves it equal to the true book."""
    rng = random.Random(seed)
    evs = events(rng, 200)
    truth = truths(evs)
    consumer = {T: OrderBook(Venue.KALSHI, T)}
    sent: list[bytes] = []
    follow = RelayFollower(Venue.KALSHI, [T], 3, lambda _t, m: sent.append(m))
    actions = sorted(a for c in range(3) for a in schedule(rng, evs, c))
    deltas = snaps = 0
    for _, conn, action, arg in actions:
        book = follow.books[conn][T]
        if action == "snapshot":
            bids, asks = truth[arg]
            book.replace(bids.items(), asks.items())
            follow.saw(conn, book, None)
        elif action == "delta":
            if not book.synced:
                continue
            e = evs[arg]
            apply_ws_delta(book, e)
            raw = orjson.dumps({"type": "orderbook_delta", "sid": conn, "seq": arg, "msg": e})
            follow.saw(conn, book, e["ts_ms"], raw)
        else:
            book.invalidate()
            follow.lost(conn)
        while sent:
            payload = Frames().feed(sent.pop(0))[0]
            kind = orjson.loads(payload)["type"]
            deltas += kind == "orderbook_delta"
            snaps += kind == "relay_snapshot"
            apply_message(consumer, payload)
            lead = follow.lead.get(T)
            if lead is None:
                assert not consumer[T].synced
            else:
                assert consumer[T].synced
                assert levels(consumer[T]) == levels(follow.books[lead][T]), (seed, action)
    assert levels(consumer[T]) == truth[-1]
    assert deltas > snaps  # nearly everything goes as a delta, not a whole book


class FakeKalshi:
    """A KalshiClient stand-in for the relay: each picows_connections() call plays the
    current script into the follower (a snapshot, then deltas) and records the markets."""

    def __init__(self) -> None:
        """Starts with no connections."""
        self.started: list[list[str]] = []
        self.bid = Decimal("0.40")

    def picows_connections(self, ids, follow):
        """Starts one task that snapshots each market, then sends a delta every 20 ms."""
        self.started.append(list(ids))

        async def play():
            for t in ids:
                book = follow.books[0][t]
                book.replace([(self.bid, Decimal("10"))], [(Decimal("0.60"), Decimal("10"))])
                follow.saw(0, book, None)
            ts = 2_000_000
            while True:
                await asyncio.sleep(0.02)
                for t in ids:
                    ts += 1
                    e = {"market_ticker": t, "side": "yes", "price_dollars": "0.3500",
                         "delta_fp": "1.00", "ts_ms": ts}
                    apply_ws_delta(follow.books[0][t], e)
                    follow.saw(0, follow.books[0][t], ts,
                               orjson.dumps({"type": "orderbook_delta", "msg": e}))
        return [asyncio.get_running_loop().create_task(play())]


def sock_path() -> str:
    """Returns a short socket path (macOS limits them to about 104 bytes)."""
    return f"/tmp/kr-{uuid.uuid4().hex[:8]}.sock"


def consumer_client(path: str, direct_books: list) -> kalshi_client.KalshiClient:
    """Returns a relay-reading client whose direct fallback is a fake connection that
    snapshots each market at a bid of 0.20."""
    client = kalshi_client.KalshiClient(Settings(
        _env_file=None, kalshi_ws_client="relay", kalshi_relay_socket=path))
    client.signer = SimpleNamespace(headers=lambda *a: {})

    async def fake_conn_ws(ids, *, books=None, on_lost=None, conn=0):
        direct_books.append(books)
        for t in ids:
            books[t].replace([(Decimal("0.20"), Decimal("1"))], [(Decimal("0.80"), Decimal("1"))])
            yield books[t], None
        await asyncio.sleep(3600)

    client._conn_ws = fake_conn_ws
    return client


def test_relay_serves_a_consumer_and_swaps_market_sets(monkeypatch):
    """A consumer gets the relay's books; a new market set is started beside the old one
    and served once synced, and the consumer then gets the new market's book."""
    path = sock_path()

    async def run():
        fake = FakeKalshi()
        relay = Relay(fake, path, 1)
        server = asyncio.create_task(relay.serve())
        await asyncio.sleep(0.1)
        client = consumer_client(path, [])
        stream = client.stream_orderbooks([T])
        first = await asyncio.wait_for(anext(stream), 5)
        assert first.synced and first.best_bid()[0] == Decimal("0.40")
        nxt = await asyncio.wait_for(anext(stream), 5)
        assert nxt is first and first.yes_bids[Decimal("0.35")] >= 1  # a relayed delta
        # A second consumer adds a market: the relay starts the union and serves it.
        other = consumer_client(path, []).stream_orderbooks(["KXBTC15M-Y"])
        got = await asyncio.wait_for(anext(other), 5)
        assert got.venue_market_id == "KXBTC15M-Y" and got.synced
        assert fake.started[-1] == sorted([T, "KXBTC15M-Y"]) and relay.swaps == 2
        await asyncio.wait_for(anext(stream), 5)  # the first consumer is still served
        await stream.aclose()
        await other.aclose()
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server

    try:
        asyncio.run(run())
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)


async def until_bid(stream, bid: str, tries: int = 200):
    """Returns the first book from stream whose best bid is bid."""
    for _ in range(tries):
        book = await asyncio.wait_for(anext(stream), 5)
        if book.synced and book.best_bid() and book.best_bid()[0] == Decimal(bid):
            return book
    raise AssertionError(f"no book at a bid of {bid}")


def test_consumer_falls_back_to_a_direct_connection_and_back(monkeypatch):
    """With no relay the consumer reads a direct connection; when the relay comes up it
    switches back, invalidating the direct books, and when the relay goes silent it falls
    back again."""
    monkeypatch.setattr(kalshi_client, "RELAY_RETRY_S", 0.1)
    monkeypatch.setattr(kalshi_client, "RELAY_CHECK_S", 0.05)
    monkeypatch.setattr(kalshi_client, "RELAY_SILENCE_S", 0.3)
    monkeypatch.setattr(relay_mod, "RELAY_PING_S", 0.05)
    path = sock_path()
    direct_books: list = []

    async def run():
        stream = consumer_client(path, direct_books).stream_orderbooks([T])
        fallback = await asyncio.wait_for(anext(stream), 5)
        assert fallback.best_bid()[0] == Decimal("0.20")  # the direct connection's book
        relay = Relay(FakeKalshi(), path, 1)
        server = asyncio.create_task(relay.serve())
        book = await asyncio.wait_for(anext(stream), 5)
        assert book is not fallback and book.best_bid()[0] == Decimal("0.40")
        assert not fallback.synced  # the direct connection's book was retired
        # The relay goes silent (no pings, no deltas, connection open): the consumer falls
        # back again.
        relay.ticker.cancel()
        for entry in (relay.active, relay.pending):
            if entry is not None:
                relay.stop(entry)
        again = await until_bid(stream, "0.20")
        assert again is not book and not book.synced  # the relay's book was retired
        # The relay comes back, then shuts down: the consumer resumes, then falls back.
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(server, 5)  # shutting down never hangs on consumers
        relay = Relay(FakeKalshi(), path, 1)
        server = asyncio.create_task(relay.serve())
        resumed = await until_bid(stream, "0.40")
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(server, 5)
        assert not os.path.exists(path)
        await until_bid(stream, "0.20")
        assert not resumed.synced
        await stream.aclose()

    try:
        asyncio.run(run())
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)


def test_snapshot_message_round_trips_a_book():
    """A whole book sent by the relay arrives with the same levels and exchange time."""
    from datetime import UTC, datetime

    src = OrderBook(Venue.KALSHI, T)
    src.replace([(Decimal("0.41"), Decimal("12.5"))], [(Decimal("0.59"), Decimal("3"))],
                exchange_ts=datetime(2026, 12, 25, 3, 0, 0, 123000, tzinfo=UTC))
    dst = {T: OrderBook(Venue.KALSHI, T)}
    apply_message(dst, Frames().feed(snapshot_message(src))[0])
    assert levels(dst[T]) == levels(src) and dst[T].exchange_ts == src.exchange_ts
