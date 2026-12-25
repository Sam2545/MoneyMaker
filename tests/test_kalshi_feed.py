import asyncio
import contextlib
import json
import os
import random
import signal
from decimal import Decimal

import pytest
import websockets

from moneymaker.config import Settings
from moneymaker.models import Venue
from moneymaker.orderbook import OrderBook
from moneymaker.research.kalshi_feed import Tape, compare, gap_lines
from moneymaker.venues.kalshi.client import KalshiClient, apply_frame
from moneymaker.venues.kalshi.feed import ClockBroken, ClockMerge

T = "KXBTC15M-TEST"


def snapshot(clock, yes=(), no=(), ticker=T):
    """Returns a snapshot frame; yes and no map cents to contracts."""
    def side(levels):
        return [[f"{p / 100:.4f}", f"{q}.00"] for p, q in dict(levels).items()]
    return {"type": "orderbook_snapshot", "msg": {
        "market_ticker": ticker, "clock": clock, "yes_dollars_fp": side(yes),
        "no_dollars_fp": side(no)}}


def delta(clock, cents, qty, side="yes", ticker=T):
    """Returns a delta frame."""
    return {"type": "orderbook_delta", "msg": {
        "market_ticker": ticker, "clock": clock, "price_dollars": f"{cents / 100:.4f}",
        "delta_fp": f"{qty}.00", "side": side}}


def test_merge_keeps_deltas_that_share_a_clock_and_drops_their_copies():
    """Two deltas with one clock are two changes; the same two from B are none."""
    m = ClockMerge(2)
    both = [delta(5, 40, 3), delta(5, 41, 3)]
    assert m.offer(0, snapshot(1)) and not m.offer(1, snapshot(1))
    assert [m.offer(0, both[0]), m.offer(1, both[0]), m.offer(1, both[1]), m.offer(0, both[1])
            ] == [True, False, True, False]
    assert m.first == {0: 2, 1: 1}


def test_merge_takes_a_snapshot_from_the_middle_of_a_shared_clock():
    """A snapshot holds every delta of its clock, so the leader's rest of them is old news."""
    m = ClockMerge(2)
    m.offer(0, snapshot(1))
    assert m.offer(0, delta(5, 40, 3))
    assert m.offer(1, snapshot(5, {40: 3, 41: 3}))
    assert not m.offer(0, delta(5, 41, 3))
    assert m.offer(0, delta(6, 41, 1))


def test_merge_passes_the_emptying_of_a_determined_market():
    """Kalshi empties a determined market; a new connection's empty snapshot is not that."""
    m = ClockMerge(2)
    m.offer(0, snapshot(9, {40: 1}))
    assert not m.offer(1, snapshot(0))
    assert m.offer(0, snapshot(0))


@pytest.mark.parametrize("frames", [
    [(0, {"type": "orderbook_delta", "msg": {"market_ticker": T}})],
    [(0, snapshot(5)), (0, delta(4, 40, 1))],
    [(0, snapshot(5)), (1, snapshot(5)), (0, delta(6, 40, 1)), (1, delta(6, 41, 1))],
], ids=["no clock", "clock went back", "connections differ"])
def test_merge_refuses_what_it_cannot_compare(frames):
    """Anything that breaks the clock's promises stops the merge instead of a wrong book."""
    m = ClockMerge(2)
    with pytest.raises(ClockBroken):
        for conn, frame in frames:
            m.offer(conn, frame)


def test_merge_sees_an_exchange_clock_reset_through_a_reconnect():
    """A snapshot far behind a long-applied state is a reset; slightly behind is just late."""
    now = [0.0]
    m = ClockMerge(2, clock=lambda: now[0])
    m.offer(0, snapshot(100, {40: 1}))
    assert not m.offer(1, snapshot(99, {40: 1}))
    now[0] = 6.0
    m.lost(1)
    with pytest.raises(ClockBroken):
        m.offer(1, snapshot(3, {40: 1}))


@pytest.mark.parametrize("seed", range(20))
def test_merged_book_equals_the_exchange_book_whatever_the_delays(seed):
    """Six connections with random progress and random reconnects: after every frame taken, the
    merged book is the exchange's book at that point, and at the end its final book."""
    rng = random.Random(seed)
    ref = OrderBook(Venue.KALSHI, T)
    apply_frame({T: ref}, snapshot(0, {30: 5}, {30: 5}))
    states, frames, clock = [(dict(ref.yes_bids), dict(ref.yes_asks))], [], 0
    for _ in range(400):
        clock += rng.choice((0, 1, 1, 7)) if frames else 1
        side = rng.choice(("yes", "no"))
        cents = rng.randint(25, 45)
        levels = ref.yes_bids if side == "yes" else ref.yes_asks
        price = Decimal(cents) / 100 if side == "yes" else 1 - Decimal(cents) / 100
        have = int(levels.get(price, 0))
        frame = delta(clock, cents, -have if have and rng.random() < 0.4 else rng.randint(1, 9),
                      side)
        frames.append(frame)
        apply_frame({T: ref}, frame)
        states.append((dict(ref.yes_bids), dict(ref.yes_asks)))
    whole = [i for i in range(len(frames) + 1) if i in (0, len(frames))
             or frames[i]["msg"]["clock"] != frames[i - 1]["msg"]["clock"]]

    def snap(i):
        """Returns the exchange's snapshot after its first i changes."""
        bids, asks = states[i]
        return {"type": "orderbook_snapshot", "msg": {
            "market_ticker": T, "clock": frames[i - 1]["msg"]["clock"] if i else 0,
            "yes_dollars_fp": [[str(p), str(q)] for p, q in bids.items()],
            "no_dollars_fp": [[str(1 - p), str(q)] for p, q in asks.items()]}}

    merge, book, at = ClockMerge(6), {T: OrderBook(Venue.KALSHI, T)}, [None] * 6
    reached = -1
    while any(i != len(frames) for i in at):
        conn = rng.randrange(6)
        if at[conn] is None:
            # A new connection starts near the front, on a whole clock.
            near = [i for i in whole if i >= max(0, reached - 20)][:12]
            at[conn] = rng.choice(near)
            frame, after = snap(at[conn]), at[conn]
        elif at[conn] < len(frames):
            frame, after = frames[at[conn]], at[conn] + 1
            at[conn] = after
        else:
            continue
        if merge.offer(conn, frame):
            apply_frame(book, frame)
            # A snapshot may repeat the current state: whether its clock had more deltas to
            # come is unknown. A delta never repeats.
            assert after > reached or (after == reached
                                       and frame["type"] == "orderbook_snapshot")
            reached = after
            assert (book[T].yes_bids, book[T].yes_asks) == states[after]
        if rng.random() < 0.01 and at[conn] != len(frames):
            merge.lost(conn)
            at[conn] = None
    assert reached == len(frames)


class Exchange:
    """A fake Kalshi: snapshots on subscribe, then the same deltas to every connection."""

    def __init__(self, clocks=True):
        """Starts with one level a side; clocks False leaves the clock out of every frame."""
        self.clocks, self.clock, self.subs, self.joined = clocks, 1, {}, 0

    async def handler(self, ws):
        """Serves one connection."""
        tickers = json.loads(await ws.recv())["params"]["market_tickers"]
        self.subs[ws] = 0
        self.joined += 1
        for t in tickers:
            await self.send(ws, snapshot(self.clock, {40: 5}, {50: 5}, ticker=t))
        with contextlib.suppress(websockets.WebSocketException):
            await ws.wait_closed()
        self.subs.pop(ws, None)

    async def send(self, ws, frame):
        """Sends one frame with this connection's next seq."""
        self.subs[ws] += 1
        msg = dict(frame["msg"])
        if not self.clocks:
            msg.pop("clock")
        await ws.send(json.dumps({**frame, "msg": msg, "sid": 1, "seq": self.subs[ws]}))

    async def change(self, cents, qty):
        """Makes one change and sends it to every connection."""
        self.clock += 1
        for ws in list(self.subs):
            await self.send(ws, delta(self.clock, cents, qty))


class LocalSettings(Settings):
    port: int = 0

    @property
    def kalshi_ws_url(self):
        """Returns the fake exchange's address."""
        return f"ws://127.0.0.1:{self.port}/trade-api/ws/v2"


class NoSigner:
    def headers(self, *a):
        """Returns no headers."""
        return {}


@contextlib.asynccontextmanager
async def streaming(exchange, connections=3):
    """Yields a client of exchange, and a list its stream's best bids are appended to."""
    async with websockets.serve(exchange.handler, "127.0.0.1", 0) as server:
        client = KalshiClient(LocalSettings(
            _env_file=None, port=server.sockets[0].getsockname()[1], kalshi_key_id=None,
            kalshi_ws_connections=connections, kalshi_ws_stagger_s=0.01))
        client.signer = NoSigner()
        got = []

        async def read():
            """Collects every yield."""
            async for book in client.stream_orderbooks([T]):
                got.append(book.best_bid())

        task = asyncio.create_task(read())
        try:
            yield client, got
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await client.aclose()


async def until(cond, timeout=15.0):
    """Polls cond until it holds."""
    async with asyncio.timeout(timeout):
        while not cond():
            await asyncio.sleep(0.005)


async def test_reader_process_yields_each_change_once_and_ends_with_the_client():
    """Three connections in the child should give one yield per change, and no process after."""
    ex = Exchange()
    async with streaming(ex) as (client, got):
        await until(lambda: len(ex.subs) == 3 and got)
        await asyncio.sleep(0.1)
        for qty in (1, 2, 3):
            await ex.change(40, qty)
        await until(lambda: got[-1] == (Decimal("0.40"), Decimal(11)))
        await asyncio.sleep(0.05)
        assert [q for _, q in got] == [5, 6, 8, 11]
        process = client.reader.process
    assert process.returncode is not None


async def test_reader_process_survives_a_resubscribe_and_its_own_death():
    """A new market set should reuse the child; a killed child should be replaced."""
    ex = Exchange()
    async with streaming(ex) as (client, got):
        await until(lambda: got and len(ex.subs) == 3)
        pid = client.reader.process.pid
        second = client.stream_orderbooks([T, "OTHER"])
        books = {(await anext(second)).venue_market_id for _ in range(2)}
        assert books == {T, "OTHER"} and client.reader.process.pid == pid
        os.kill(pid, signal.SIGKILL)
        again = await asyncio.wait_for(anext(second), 15)
        assert again.synced and client.reader.process.pid != pid
        assert not client.reader_off
        await second.aclose()


async def test_frames_without_clocks_fall_back_to_one_connection():
    """If Kalshi stops sending clocks the client should trade on one connection, not on a
    wrong merge."""
    ex = Exchange(clocks=False)
    async with streaming(ex) as (client, got):
        await until(lambda: client.reader_off and got)
        await ex.change(40, 1)
        await until(lambda: got[-1] == (Decimal("0.40"), Decimal(6)))
        assert not client.reader.alive


def test_compare_counts_missing_and_different_changes():
    """The live test should judge only the stretch every connection covered."""
    a, b = Tape("a", [T]), Tape("b", [T])
    for t in (a, b):
        t.add(snapshot(1), 0)
    for clock in (2, 3, 4, 5):
        a.add(delta(clock, 40, 1), clock)
        if clock != 3:
            b.add(delta(clock, 40, 2 if clock == 4 else 1), clock)
    keys, missing, differ = compare([a, b])
    assert [k[1] for k in keys] == [2, 4, 5] and (missing, differ) == (1, 1)


async def test_live_test_reports_on_the_same_changes_across_connections(monkeypatch):
    """The live test, pointed at a fake exchange, should pass its merge check and report every
    number of connections."""
    from moneymaker.research import kalshi_feed

    ex = Exchange()
    made = []

    def client(settings):
        """Returns a client that needs no key."""
        made.append(KalshiClient(settings))
        made[-1].signer = NoSigner()
        return made[-1]

    async def tickers(*a):
        """Returns the fake exchange's markets."""
        return [T]

    async def changes():
        """Keeps the market moving."""
        while True:
            await ex.change(40, 1)
            await asyncio.sleep(0.005)

    monkeypatch.setattr(kalshi_feed, "KalshiClient", client)
    monkeypatch.setattr(kalshi_feed, "open_tickers", tickers)
    monkeypatch.setattr(kalshi_feed, "STAGGER_S", 0.01)
    async with websockets.serve(ex.handler, "127.0.0.1", 0) as server:
        moving = asyncio.create_task(changes())
        try:
            lines = await kalshi_feed.run_live(3, 0.5, [T], LocalSettings(
                _env_file=None, port=server.sockets[0].getsockname()[1], kalshi_key_id=None))
        finally:
            moving.cancel()
    text = "\n".join(lines)
    assert "Merge check: PASS" in text and "behind the first of 3, 3 conn." in text


def test_gaps_after_a_quiet_market_are_not_called_late():
    """A gap ended by a fresh change is quiet; one ended by a burst of old changes is late, and
    covered when the other connection had them in time."""
    a, b = Tape("a", [T]), Tape("b", [T])
    made = [*range(0, 100, 10), 500, *range(510, 800, 10)]
    for t in (a, b):
        t.add(snapshot(0), 0)
    for clock, ts in enumerate(made, 1):
        frame = delta(clock, 40, 1)
        frame["msg"]["ts_ms"] = ts
        # a holds back what was made from 600 to 780 ms; both take 5 ms otherwise.
        a.add(frame, 785 if 600 <= ts <= 780 else ts + 5)
        b.add(frame, ts + 5)
    lines = gap_lines([a, b])
    assert "a: 2 gaps, 1 quiet, 1 late" in lines[1] and "sooner for 1)" in lines[1]
    assert lines[2] == "b: 1 gaps, 1 quiet, 0 late"
