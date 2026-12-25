"""How many Kalshi connections cut the feed's delay, and what they cost the trading loop.

Two tests, both read-only and outside the trading processes (`moneymaker kalshi-feed-test`):

- Live: N connections on the same open 15-minute markets, plus one connection per market
  ("split"). The exchange clock identifies each change on every connection, so all are compared
  on the same changes. It also checks what the merge relies on: every connection sends the same
  changes in the same order.
- Local (--local, no keys): a fake Kalshi in another process feeds 1 connection, N on the
  trading loop, and N through the reader process, at the same rates and bursts, and measures
  the trading loop's CPU and stalls.
"""
from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import multiprocessing
import random
import time
from collections.abc import Sequence
from typing import Any

import numpy as np

from moneymaker.config import Settings, get_settings
from moneymaker.venues.kalshi.client import KalshiClient, apply_frame
from moneymaker.venues.kalshi.feed import WHOLE, ClockMerge, book_frames

SERIES = ("KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXDOGE15M", "KXHYPE15M", "KXZEC15M")
LATE_MS = 150.0
STALE_MS = 50.0
"""A gap's first change is late, not just the next one made, when it is this much older than the
connection's changes usually are on arrival. Relative, so a clock offset does not matter."""
BURST_MS = 10.0
STAGGER_S = 0.5
Key = tuple[str, int, int]


def quantiles(values: Any) -> str:
    """Returns the median, p99, p99.9 and maximum as aligned text."""
    q = np.percentile(np.asarray(values, dtype=float), [50, 99, 99.9, 100])
    return " ".join(f"{v:8.1f}" for v in q)


class Tape:
    """One connection's changes: when each arrived and Kalshi's own two stamps."""

    def __init__(self, name: str, tickers: Sequence[str]) -> None:
        """Starts an empty tape."""
        self.name, self.tickers = name, list(tickers)
        self.place: dict[str, tuple[int, float]] = {}
        self.got: dict[Key, tuple[float, float | None, float | None, tuple]] = {}
        self.order: dict[str, list[Key]] = {}
        self.synced_at: dict[str, tuple[int, float]] = {}
        self.no_clock = self.backwards = self.drops = 0

    def lost(self) -> None:
        """Forgets the places after a disconnect."""
        self.place.clear()
        self.drops += 1

    def add(self, frame: dict[str, Any], at_ms: float) -> None:
        """Files one frame that arrived at at_ms (wall clock)."""
        msg = frame["msg"]
        ticker, clock = msg["market_ticker"], msg.get("clock")
        if clock is None:
            self.no_clock += 1
            return
        if frame["type"] == "orderbook_snapshot":
            self.place[ticker] = (clock, WHOLE)
            self.synced_at.setdefault(ticker, (clock, WHOLE))
            return
        prev = self.place.get(ticker)
        if prev is None:
            return
        if clock < prev[0] or (clock == prev[0] and prev[1] == WHOLE):
            self.backwards += 1
            return
        n = int(prev[1]) + 1 if clock == prev[0] else 0
        self.place[ticker] = (clock, n)
        key = (ticker, clock, n)
        self.got[key] = (at_ms, frame.get("sending_ts_ms"), msg.get("ts_ms"),
                         (msg["price_dollars"], msg["delta_fp"], msg["side"]))
        self.order.setdefault(ticker, []).append(key)


def common_window(tapes: Sequence[Tape], ticker: str) -> tuple[tuple, tuple] | None:
    """Returns the places between which every tape should hold every change of ticker."""
    if any(ticker not in t.synced_at or not t.order.get(ticker) for t in tapes):
        return None
    start = max(t.synced_at[ticker] for t in tapes)
    end = min(t.order[ticker][-1][1:] for t in tapes)
    return start, end


def compare(copies: Sequence[Tape]) -> tuple[list[Key], int, int]:
    """Returns the changes all copies hold, how many some copy missed, and how many differ."""
    shared: list[Key] = []
    missing = differ = 0
    for ticker in copies[0].tickers:
        window = common_window(copies, ticker)
        if window is None:
            continue
        keys = {k for t in copies for k in t.order[ticker] if window[0] < k[1:] <= window[1]}
        for key in sorted(keys):
            rows = [t.got.get(key) for t in copies]
            if any(r is None for r in rows):
                missing += 1
                continue
            differ += len({r[3] for r in rows if r is not None}) > 1
            shared.append(key)
    return shared, missing, differ


def gap_lines(copies: Sequence[Tape]) -> list[str]:
    """Returns, for each connection, how many of its gaps over LATE_MS were a quiet market and
    how many were late delivery, and how often another connection covered a late one.

    After a quiet spell the first change to arrive is as fresh as usual. After a stall it was
    made during the gap, so it is old, and the changes held up behind it arrive in a burst.
    """
    out = [f"Gaps over {LATE_MS:.0f} ms between changes (late: the first change after it was "
           f"{STALE_MS:.0f} ms older than usual)"]
    for tape in copies:
        rows = [(at, ts, key) for key, (at, _, ts, _) in tape.got.items() if ts is not None]
        if len(rows) < 2:
            continue
        at = np.array([r[0] for r in rows])
        age = at - np.array([r[1] for r in rows], dtype=float)
        ends = np.flatnonzero(np.diff(at) > LATE_MS) + 1
        late = ends[age[ends] > np.median(age) + STALE_MS]
        line = f"{tape.name}: {len(ends)} gaps, {len(ends) - len(late)} quiet, {len(late)} late"
        if len(late):
            burst = np.searchsorted(at, at[late] + BURST_MS, side="right") - late
            covered = sum(
                any(t is not tape and rows[i][2] in t.got
                    and t.got[rows[i][2]][0] < at[i] - STALE_MS for t in copies)
                for i in late)
            line += (f" (then {np.median(burst):.0f} changes within {BURST_MS:.0f} ms at the "
                     f"median; another connection was {STALE_MS:.0f}+ ms sooner for {covered})")
        out.append(line)
    return out


def live_report(copies: Sequence[Tape], split: Sequence[Tape], seconds: float, cpu_s: float,
                lags: Sequence[float]) -> list[str]:
    """Returns the live test's results as lines."""
    keys, missing, differ = compare(copies)
    out = [f"{len(keys)} changes on every connection over {seconds:.0f} s "
           f"({len(keys) / seconds:.0f}/s); one process read {len(copies) + len(split)} "
           f"connections at {100 * cpu_s / seconds:.0f}% CPU, its loop p99 "
           f"{np.percentile(lags, 99):.1f} ms late, max {max(lags):.1f} ms"]
    bad = {"without a clock": sum(t.no_clock for t in copies),
           "with a clock going back": sum(t.backwards for t in copies),
           "missing on some connection": missing, "different between connections": differ}
    out.append("Merge check: " + ("PASS, every connection sent the same changes in order"
               if keys and not any(bad.values()) else
               "FAIL: " + ", ".join(f"{n} {what}" for what, n in bad.items() if n)
               if keys else "NO DATA: no change reached every connection"))
    out.append(f"Disconnects: {sum(t.drops for t in [*copies, *split])}")
    if not keys:
        return out
    at = np.array([[t.got[k][0] for k in keys] for t in copies])
    best = at.min(axis=0)
    wins = np.bincount(at.argmin(axis=0), minlength=len(copies)) / len(keys)
    out.append("First to deliver: " + ", ".join(
        f"{t.name[-1]} {100 * w:.0f}%" for t, w in zip(copies, wins, strict=True)))
    out += ["", *gap_lines(copies)]
    out += ["", "ms                              median      p99    p99.9      max   "
                f"over {LATE_MS:.0f} ms"]
    stamped = [i for i, k in enumerate(keys) if copies[0].got[k][2] is not None]
    if stamped:
        change = np.array([copies[0].got[keys[i]][2] for i in stamped], dtype=float)
        for n, tape in enumerate(copies):
            sent = [(tape.got[keys[i]][1], j) for j, i in enumerate(stamped)
                    if tape.got[keys[i]][1] is not None]
            if sent:
                s = np.array([x for x, _ in sent], dtype=float)
                idx = [j for _, j in sent]
                inside = s - change[idx]
                wire = at[n][stamped][idx] - s
                out.append(f"{tape.name}: change to Kalshi send {quantiles(inside)}"
                           f"  {100 * np.mean(inside > LATE_MS):6.2f}%")
                out.append(f"{tape.name}: Kalshi send to here   {quantiles(wire)}"
                           f"  {100 * np.mean(wire > LATE_MS):6.2f}%")
        out.append("")
        for k in range(1, len(copies) + 1):
            # Every choice of k connections, so no single lucky one decides the row.
            late = np.concatenate([at[list(c)].min(axis=0)[stamped] - change
                                   for c in itertools.combinations(range(len(copies)), k)])
            out.append(f"change to here, {k} connection{'s' if k > 1 else ' '}   "
                       f"{quantiles(late)}  {100 * np.mean(late > LATE_MS):6.2f}%")
        out.append("")
    for k in range(1, len(copies) + 1):
        wait = np.concatenate([at[list(c)].min(axis=0) - best
                               for c in itertools.combinations(range(len(copies)), k)])
        out.append(f"behind the first of {len(copies)}, {k} conn.  {quantiles(wait)}"
                   f"  {100 * np.mean(wait > LATE_MS):6.2f}%")
    own = {t.tickers[0]: t for t in split}
    both = [(i, own[k[0]].got[k][0]) for i, k in enumerate(keys)
            if k[0] in own and k in own[k[0]].got]
    if both:
        idx = [i for i, _ in both]
        gain = at[:, idx].mean(axis=0) - np.array([a for _, a in both])
        out += ["", f"one connection per market arrives {np.median(gain):+.1f} ms sooner at the "
                    f"median and {gain.mean():+.1f} ms on average than one shared connection "
                    f"(negative: later)"]
    return out


async def open_tickers(client: KalshiClient, series: Sequence[str], room_s: float) -> list[str]:
    """Returns the market closing next in each series, leaving out any closing within room_s."""
    out = []
    for name in series:
        data = await client._get("/markets", {
            "series_ticker": name, "status": "open", "limit": 20,
            "min_close_ts": int(time.time() + room_s)})
        markets = sorted(data.get("markets") or [], key=lambda m: m["close_time"])
        out += [m["ticker"] for m in markets[:1]]
    return out


async def run_live(copies: int, seconds: float, series: Sequence[str] = SERIES,
                   settings: Settings | None = None) -> list[str]:
    """Runs the live test on Kalshi and returns its report. Needs API keys; places no orders."""
    settings = settings or get_settings()
    client = KalshiClient(settings)
    if client.signer is None:
        raise RuntimeError("the live test needs KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH")
    warm = STAGGER_S * (copies + len(series)) + 3
    tasks: list[asyncio.Task] = []
    try:
        tickers = await open_tickers(client, series, seconds + warm)
        if not tickers:
            raise RuntimeError("no open market has that long left; try again after the "
                               "next quarter hour or with fewer --seconds")
        tapes = [Tape(f"connection {chr(65 + i)}", tickers) for i in range(copies)]
        split = [Tape(f"only {t}", [t]) for t in tickers] if len(tickers) > 1 else []

        async def read(tape: Tape, conn: int) -> None:
            """Records one connection onto its tape."""
            await asyncio.sleep(conn * STAGGER_S)
            frames = book_frames(
                settings.kalshi_ws_url, client.signer.headers, tape.tickers, conn=conn,
                silence_s=settings.kalshi_ws_silence_s,
                ping_interval_s=settings.ws_ping_interval_s,
                max_backoff_s=settings.reconnect_max_backoff_s,
                on_state=lambda up: None if up else tape.lost())
            async with contextlib.aclosing(frames) as stream:
                async for frame, _ in stream:
                    tape.add(frame, time.time() * 1000)

        tasks = [asyncio.create_task(read(t, i)) for i, t in enumerate([*tapes, *split])]
        await asyncio.sleep(warm)
        cpu, began = time.process_time(), time.perf_counter()
        lags = await loop_lags(seconds)
        report = live_report(tapes, split, time.perf_counter() - began,
                             time.process_time() - cpu, lags)
        failed = [t for t in tasks if t.done()]
        if failed:
            failed[0].result()
        return ["Markets: " + " ".join(tickers), *report]
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await client.aclose()


async def loop_lags(seconds: float) -> list[float]:
    """Returns how late (ms) the loop ran a 2 ms timer, over seconds."""
    loop = asyncio.get_running_loop()
    lags, end = [], loop.time() + seconds
    while (now := loop.time()) < end:
        await asyncio.sleep(0.002)
        lags.append((loop.time() - now - 0.002) * 1000)
    return lags


# --- local test ---

LOCAL_TICKERS = [f"KXLOCAL{i}15M-TEST" for i in range(7)]
LOADS = ((300, 1), (3000, 1), (3000, 300))
"""Changes per second, and how many of them come at once."""


def fake_kalshi(port_pipe: Any, rate: int, burst: int) -> None:
    """Serves Kalshi's book protocol on a free port: snapshots, then the same deltas to every
    connection, rate a second in bursts of burst."""
    import uvloop
    import websockets

    async def main() -> None:
        """Serves until the process is ended."""
        clock, subs = 0, {}
        levels = [[f"0.{p:02d}00", "500.00"] for p in range(1, 48)]

        async def handler(ws: Any) -> None:
            """Sends the snapshots of the subscribed markets, then leaves ws to the deltas."""
            order = json.loads(await ws.recv())
            seq = 0
            for ticker in order["params"]["market_tickers"]:
                seq += 1
                websockets.broadcast([ws], json.dumps({
                    "type": "orderbook_snapshot", "sid": 1, "seq": seq,
                    "msg": {"market_ticker": ticker, "clock": clock, "yes_dollars_fp": levels,
                            "no_dollars_fp": levels}}))
            subs[ws] = seq
            try:
                await ws.wait_closed()
            finally:
                subs.pop(ws, None)

        async with websockets.serve(handler, "127.0.0.1", 0, compression=None) as server:
            port_pipe.send(next(iter(server.sockets)).getsockname()[1])
            began = time.perf_counter()
            for turn in itertools.count(1):
                await asyncio.sleep(max(0.0, began + turn * burst / rate - time.perf_counter()))
                for _ in range(burst):
                    clock += 1
                    now = time.time() * 1000
                    msg = json.dumps({
                        "market_ticker": random.choice(LOCAL_TICKERS),
                        "market_id": "9b0f6b43-5b68-4f9f-9f02-9a2d1b8ac1a1", "clock": clock,
                        "price_dollars": f"0.{random.randint(30, 47)}00",
                        "delta_fp": random.choice(("5.00", "-5.00")),
                        "side": random.choice(("yes", "no")), "ts_ms": now})
                    for ws in list(subs):
                        subs[ws] += 1
                        websockets.broadcast([ws], '{"type":"orderbook_delta","sending_ts_ms":'
                                                   f'{int(now)},"sid":1,"seq":{subs[ws]},'
                                                   f'"msg":{msg}}}')

    uvloop.run(main())


class LocalSettings(Settings):
    """Settings whose Kalshi WebSocket is the fake one."""

    local_port: int = 0

    @property
    def kalshi_ws_url(self) -> str:
        """Returns the fake exchange's address."""
        return f"ws://127.0.0.1:{self.local_port}/trade-api/ws/v2"


class NoSigner:
    """Signs nothing: the fake exchange asks for no key."""

    def headers(self, method: str, path: str) -> dict[str, str]:
        """Returns no headers."""
        return {}


def local_client(port: int, copies: int) -> KalshiClient:
    """Returns a client of the fake exchange."""
    client = KalshiClient(LocalSettings(_env_file=None, local_port=port, kalshi_key_id=None,
                                        kalshi_ws_connections=copies, kalshi_ws_stagger_s=0.05))
    client.signer = NoSigner()  # type: ignore[assignment]
    return client


async def on_loop(client: KalshiClient, copies: int, tickers: Sequence[str]) -> Any:
    """Yields books from copies connections read and merged on this very loop: what the reader
    process is there to avoid."""
    from moneymaker.orderbook import OrderBook
    from moneymaker.venues.kalshi.reader import merged_frames

    books = {t: OrderBook(client.venue, t) for t in tickers}
    queue: asyncio.Queue = asyncio.Queue()

    def frames(ids: Sequence[str], **kw: Any) -> Any:
        """Opens one connection to the fake exchange."""
        return book_frames(client.settings.kalshi_ws_url, client.signer.headers, ids,
                           silence_s=30, ping_interval_s=10, max_backoff_s=30, **kw)

    task = asyncio.create_task(merged_frames(
        tickers, copies, 0.05, ClockMerge(copies), frames,
        lambda raw, frame: queue.put_nowait(frame), lambda: None))
    try:
        while True:
            book = apply_frame(books, await queue.get())
            if book is not None:
                yield book
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def measure_local(port: int, how: str, copies: int, seconds: float) -> str:
    """Runs one way of reading the fake exchange through the monitor's own consumer and
    returns its result line."""
    from moneymaker.monitor import consume

    client = local_client(port, copies if how == "reader" else 1)
    late: list[float] = []

    def on_book(venue: str, book: Any) -> None:
        """Reads the best prices, as every update does, and how old the change was."""
        book.best_bid()
        book.best_ask()
        if book.exchange_ts is not None:
            late.append((book.updated_ts - book.exchange_ts).total_seconds() * 1000)

    def factory(ids: Sequence[str]) -> Any:
        """Returns the stream under test."""
        return on_loop(client, copies, ids) if how == "loop" else client.stream_orderbooks(ids)

    task = asyncio.create_task(consume("kalshi", factory, LOCAL_TICKERS, on_book))
    try:
        await asyncio.sleep(1.5 + 0.05 * copies)
        if how == "reader":
            await asyncio.sleep(2.5)  # its counters come every 2 s
        late.clear()
        cpu, began = time.process_time(), time.perf_counter()
        child = client.reader.cpu_s if client.reader else 0.0
        lags = await loop_lags(seconds)
        spent = time.perf_counter() - began
        cpu = time.process_time() - cpu
        child = client.reader.cpu_s - child if client.reader else 0.0
        names = {"one": "1 connection (today)", "loop": f"{copies} on the trading loop",
                 "reader": f"{copies} in the reader process"}
        if client.reader_off or not late:
            return f"  {names[how]:<27} FAILED: no merged feed"
        return (f"  {names[how]:<27} {100 * cpu / spent:5.1f}% "
                f"{100 * child / spent:7.1f}%  "
                f"{np.percentile(lags, 99):8.2f} {max(lags):8.2f}  "
                f"{np.percentile(late, 50):8.2f} {np.percentile(late, 99):8.2f} "
                f"{max(late):8.2f}")
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await client.aclose()


def run_local(copies: int, seconds: float) -> list[str]:
    """Runs the local test and returns its report. One case at a time: they measure CPU."""
    import uvloop

    out = ["                              trading  reader   loop late (ms)     change to book (ms)",
           "                                  CPU     CPU      p99      max    median      p99"
           "      max"]
    context = multiprocessing.get_context("spawn")
    for rate, burst in LOADS:
        ours, theirs = context.Pipe()
        server = context.Process(target=fake_kalshi, args=(theirs, rate, burst), daemon=True)
        server.start()
        try:
            if not ours.poll(20):
                raise RuntimeError("the fake exchange did not start")
            port = ours.recv()
            out.append(f"{rate} changes a second" + (f", {burst} at once" if burst > 1 else ""))
            for how in ("one", "loop", "reader"):
                out.append(uvloop.run(measure_local(port, how, copies, seconds)))
        finally:
            server.terminate()
            server.join()
    return out
