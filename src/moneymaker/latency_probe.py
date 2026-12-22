"""Hourly order-latency probe that keeps the paper trader's per-venue delays measured.

Each run places a batch of 1-contract $0.01 buys on each venue, one at a time, on whichever side
of a market has the dearer best ask (at least MIN_ASK), so nothing fills, cancels each, and
stores one summary row per venue: the median and mean order round trip and the paper latency
it implies (the median rounded to the nearest 5 ms). The monitor reads the newest row per
venue on each refresh.

Those orders go back to back, so they only time warm connections. One more order per venue
goes after IDLE_S seconds with no orders, while the client's keep-alive runs, and its round
trip and whether it had to open a new connection are stored in the same row (idle_ms,
idle_new_connection). It never feeds the median or paper_ms.
"""

from __future__ import annotations

import asyncio
import json
import math
import sqlite3
import statistics
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal

import structlog

from moneymaker.models import Side, Venue

log = structlog.get_logger(__name__)

PRICE = Decimal("0.01")
MIN_ASK = Decimal("0.05")
STEP_MS = 5
MAX_AGE = timedelta(hours=6)
IDLE_S = 150.0
BURST = 3
"""Orders the probe places at the same moment, as trades on different pairs can."""

SCHEMA = """
CREATE TABLE IF NOT EXISTS latency_probes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at TEXT NOT NULL,
    venue TEXT NOT NULL,
    market_id TEXT NOT NULL,
    orders INTEGER NOT NULL,
    median_ms REAL NOT NULL,
    mean_ms REAL NOT NULL,
    max_ms REAL NOT NULL,
    paper_ms INTEGER NOT NULL,
    idle_ms REAL,
    idle_new_connection INTEGER,
    cancel_median_ms REAL,
    cancel_mean_ms REAL,
    cancel_max_ms REAL,
    samples_ms TEXT,
    burst_orders INTEGER,
    burst_median_ms REAL,
    burst_max_ms REAL,
    burst_new_connections INTEGER,
    burst_samples_ms TEXT
);
CREATE INDEX IF NOT EXISTS latency_probes_at ON latency_probes (venue, at);
"""
ADDED_COLUMNS = (("idle_ms", "REAL"), ("idle_new_connection", "INTEGER"),
                 ("cancel_median_ms", "REAL"), ("cancel_mean_ms", "REAL"),
                 ("cancel_max_ms", "REAL"), ("samples_ms", "TEXT"),
                 ("burst_orders", "INTEGER"), ("burst_median_ms", "REAL"),
                 ("burst_max_ms", "REAL"), ("burst_new_connections", "INTEGER"),
                 ("burst_samples_ms", "TEXT"))
MIN_SAMPLES = 10
"""Fewer recent placement times than this and the paper trader keeps the median delay."""


def ensure_schema(db: sqlite3.Connection) -> None:
    """Creates latency_probes, adding the nullable columns an older table lacks."""
    db.executescript(SCHEMA)
    have = {r[1] for r in db.execute("PRAGMA table_info(latency_probes)")}
    for name, kind in ADDED_COLUMNS:
        if name not in have:
            db.execute(f"ALTER TABLE latency_probes ADD COLUMN {name} {kind}")
    db.commit()


def paper_ms(median_ms: float) -> int:
    """Returns median_ms rounded to the nearest multiple of 5 ms, at least 5."""
    return max(STEP_MS, math.floor(median_ms / STEP_MS + 0.5) * STEP_MS)


@dataclass(frozen=True)
class ProbeSummary:
    """One venue's batch of timed orders: placement round trips, and the cancels' round trips
    kept apart (they never feed the median or paper_ms)."""

    venue: Venue
    market_id: str
    rtts_ms: list[float]
    cancels_ms: list[float] = field(default_factory=list)

    @property
    def median_ms(self) -> float:
        return statistics.median(self.rtts_ms)

    @property
    def mean_ms(self) -> float:
        return statistics.fmean(self.rtts_ms)

    @property
    def paper_ms(self) -> int:
        return paper_ms(self.median_ms)


@dataclass(frozen=True)
class IdleResult:
    """The order placed after the connection sat idle."""

    rtt_ms: float
    new_connection: bool


def save(db: sqlite3.Connection, s: ProbeSummary, at: datetime) -> int:
    """Stores one summary row for s and returns its id."""
    ensure_schema(db)
    c = s.cancels_ms
    cancel = ((round(statistics.median(c), 1), round(statistics.fmean(c), 1), round(max(c), 1))
              if c else (None, None, None))
    samples = json.dumps([round(x, 1) for x in s.rtts_ms])
    cur = db.execute("INSERT INTO latency_probes (at, venue, market_id, orders, median_ms, "
                     "mean_ms, max_ms, paper_ms, cancel_median_ms, cancel_mean_ms, "
                     "cancel_max_ms, samples_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (at.isoformat(timespec="milliseconds"), s.venue.value, s.market_id,
                      len(s.rtts_ms), round(s.median_ms, 1), round(s.mean_ms, 1),
                      round(max(s.rtts_ms), 1), s.paper_ms, *cancel, samples))
    db.commit()
    assert cur.lastrowid is not None
    return cur.lastrowid


def save_idle(db: sqlite3.Connection, row_id: int, idle: IdleResult) -> None:
    """Adds the idle order's round trip and connection to the summary row row_id."""
    ensure_schema(db)
    db.execute("UPDATE latency_probes SET idle_ms = ?, idle_new_connection = ? WHERE id = ?",
               (round(idle.rtt_ms, 1), int(idle.new_connection), row_id))
    db.commit()


@dataclass(frozen=True)
class BurstResult:
    """Orders placed at the same moment: each one's round trip and the connections opened."""

    rtts_ms: list[float]
    new_connections: int


def save_burst(db: sqlite3.Connection, row_id: int, burst: BurstResult) -> None:
    """Adds the same-moment orders' round trips and new connections to summary row row_id."""
    ensure_schema(db)
    r = burst.rtts_ms
    db.execute("UPDATE latency_probes SET burst_orders = ?, burst_median_ms = ?, "
               "burst_max_ms = ?, burst_new_connections = ?, burst_samples_ms = ? WHERE id = ?",
               (len(r), round(statistics.median(r), 1), round(max(r), 1),
                burst.new_connections, json.dumps([round(x, 1) for x in r]), row_id))
    db.commit()


class CancelFailed(RuntimeError):
    """A probe order may still be resting; it needs cancelling by hand."""


def latest_paper_ms(db: sqlite3.Connection, now: datetime) -> dict[Venue, tuple[int, datetime]]:
    """Returns each venue's paper latency and probe time from its newest probe within MAX_AGE."""
    ensure_schema(db)
    rows = db.execute(
        "SELECT venue, paper_ms, at FROM latency_probes p WHERE at = (SELECT max(at) FROM "
        "latency_probes q WHERE q.venue = p.venue) AND at >= ?",
        ((now - MAX_AGE).isoformat(timespec="milliseconds"),)).fetchall()
    return {Venue(v): (int(ms), datetime.fromisoformat(at)) for v, ms, at in rows}


def recent_samples_ms(db: sqlite3.Connection, now: datetime) -> dict[Venue, list[float]]:
    """Returns each venue's placement round trips from its probes within MAX_AGE, oldest run
    first; venues with fewer than MIN_SAMPLES are left out."""
    ensure_schema(db)
    out: dict[Venue, list[float]] = {}
    for venue, raw in db.execute(
            "SELECT venue, samples_ms FROM latency_probes WHERE at >= ? AND samples_ms IS NOT "
            "NULL ORDER BY at", ((now - MAX_AGE).isoformat(timespec="milliseconds"),)):
        try:
            out.setdefault(Venue(venue), []).extend(float(x) for x in json.loads(raw))
        except (ValueError, TypeError):
            continue
    return {v: xs for v, xs in out.items() if len(xs) >= MIN_SAMPLES}


LIVE_TABLE = "trades"
LIVE_MAX_AGE = timedelta(days=7)
LIVE_KEEP = 200
"""Newest live orders per venue that paper draws from."""
MIN_LIVE = 20
"""With this many live orders in LIVE_MAX_AGE, paper draws its delays from them alone."""
MIN_LIVE_GAP = 5
"""With this many, their median reply minus the probes' median is the gap added to probe
times, and their median reply minus book time is the return time; fewer and the defaults
apply."""
DEFAULT_GAP_MS = {Venue.POLYMARKET_US: 0.0, Venue.KALSHI: 0.0}
"""How much slower a real IOC buy replies than a resting probe order. Measured 2026-12-22 with
real 1-contract orders: none on Kalshi; on Polymarket about 35-45 ms through POST /v1/orders but
none through /v2/orders (IOC buy reply median 49 ms, like the probe), which the bot now uses."""
DEFAULT_RETURN_MS = {Venue.POLYMARKET_US: 35.0, Venue.KALSHI: 8.0}
"""How long a venue's answer takes to come back after it acted on the order. Polymarket v2,
measured 2026-12-22: reply median 49 ms, order on the book 14 ms after sending. Kalshi: half
its ~17 ms round trip from Ashburn."""
LIVE_STAGES = ("leg1", "leg2_0", "leg2_1", "leg2_2")
"""The trade timings' buy orders; unwinds are sells and are left out."""


def live_orders_ms(db: sqlite3.Connection, now: datetime,
                   table: str = LIVE_TABLE) -> dict[Venue, list[tuple[float, float]]]:
    """Returns each venue's real IOC buys in table's trades of the last LIVE_MAX_AGE as
    (book, reply) ms after sending: the newest LIVE_KEEP per venue, oldest first.

    Only orders with a book time ({stage}_book, recorded since 2026-12-22 when orders moved to
    Polymarket's /v2 endpoint) count, so older, slower v1 orders drop out.
    """
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                      (table,)).fetchone():
        return {}
    out: dict[Venue, list[tuple[float, float]]] = {}
    since = (now - LIVE_MAX_AGE).isoformat(timespec="milliseconds")
    for (raw,) in db.execute(f"SELECT detail FROM {table} WHERE started_at >= ? "
                             "ORDER BY started_at DESC", (since,)):
        try:
            d = json.loads(raw)
            t = d.get("timings") or {}
            first = Venue(d.get("first") or Venue.POLYMARKET_US.value)
        except (ValueError, TypeError, AttributeError):
            continue
        second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
        for stage in LIVE_STAGES:
            send, ack, book = (t.get(f"{stage}_{k}") for k in ("send", "ack", "book"))
            if send is None or ack is None or book is None:
                continue
            xs = out.setdefault(first if stage == "leg1" else second, [])
            if len(xs) < LIVE_KEEP:
                xs.append((round(float(book) - float(send), 1),
                           round(float(ack) - float(send), 1)))
    return {v: xs[::-1] for v, xs in out.items()}


def live_round_trips_ms(db: sqlite3.Connection, now: datetime,
                        table: str = LIVE_TABLE) -> dict[Venue, list[float]]:
    """Returns live_orders_ms's reply times only."""
    return {v: [r for _, r in xs] for v, xs in live_orders_ms(db, now, table).items()}


def probe_medians_ms(db: sqlite3.Connection, now: datetime) -> dict[Venue, float]:
    """Returns each venue's median probe placement time over the last LIVE_MAX_AGE (the
    median of its runs' medians), to compare with live round trips from the same span."""
    ensure_schema(db)
    runs: dict[Venue, list[float]] = {}
    for venue, ms in db.execute("SELECT venue, median_ms FROM latency_probes WHERE at >= ?",
                                ((now - LIVE_MAX_AGE).isoformat(timespec="milliseconds"),)):
        try:
            runs.setdefault(Venue(venue), []).append(float(ms))
        except ValueError:
            continue
    return {v: statistics.median(xs) for v, xs in runs.items()}


@dataclass(frozen=True)
class PaperDelay:
    """One venue's simulated order delays: what paper orders draw from and where it came from.

    samples_ms are reply times; book_ms, when given, the matching send-to-book times (live
    orders only); return_ms is the reply minus book time used without them. source is "live"
    (real orders), "probe + live gap" (recent probe times plus the gap between live replies and
    probes) or "probe + default gap" (too few live orders yet).
    """

    samples_ms: tuple[float, ...]
    median_ms: float | None
    gap_ms: float
    source: str
    live_n: int
    book_ms: tuple[float, ...] = ()
    return_ms: float = 0.0


def paper_delays(db: sqlite3.Connection, now: datetime,
                 default_gap_ms: dict[Venue, float] | None = None,
                 default_return_ms: dict[Venue, float] | None = None) -> dict[Venue, PaperDelay]:
    """Returns each venue's paper delays, kept in step with the live bot's real orders.

    With MIN_LIVE or more live buys in LIVE_MAX_AGE, paper draws (book, reply) pairs from
    those. Before that it draws replies from the recent probe times (recent_samples_ms) plus a
    gap, and fills return_ms before each reply. With MIN_LIVE_GAP live orders the gap is the
    live median reply minus the probe median and return_ms the live median of reply minus
    book; with fewer, the defaults. median_ms is the live median reply, or the newest probe's
    paper_ms plus the gap (None without a recent probe). Times are at least 1 ms.
    """
    gaps = DEFAULT_GAP_MS if default_gap_ms is None else default_gap_ms
    returns = DEFAULT_RETURN_MS if default_return_ms is None else default_return_ms
    live = live_orders_ms(db, now)
    probes = recent_samples_ms(db, now)
    newest = latest_paper_ms(db, now)
    medians = probe_medians_ms(db, now)
    out: dict[Venue, PaperDelay] = {}
    for venue in Venue:
        got = live.get(venue, [])
        replies = [r for _, r in got]
        if len(got) >= MIN_LIVE_GAP and venue in medians:
            gap, source = round(statistics.median(replies) - medians[venue], 1), "probe + live gap"
        else:
            gap, source = gaps.get(venue, 0.0), "probe + default gap"
        back = (round(statistics.median([r - b for b, r in got]), 1)
                if len(got) >= MIN_LIVE_GAP else returns.get(venue, 0.0))
        if len(got) >= MIN_LIVE:
            out[venue] = PaperDelay(tuple(replies), round(statistics.median(replies), 1), gap,
                                    "live", len(got), tuple(b for b, _ in got), back)
            continue
        samples = tuple(max(1.0, round(x + gap, 1)) for x in probes.get(venue, ()))
        median = (max(1.0, newest[venue][0] + gap) if venue in newest else None)
        out[venue] = PaperDelay(samples, median, gap, source, len(got), (), back)
    return out


def last_markets(db: sqlite3.Connection) -> dict[Venue, str]:
    """Returns the market each venue's newest probe used, to try first next time."""
    ensure_schema(db)
    rows = db.execute("SELECT venue, market_id FROM latency_probes p WHERE id = "
                      "(SELECT max(id) FROM latency_probes q WHERE q.venue = p.venue)").fetchall()
    return {Venue(v): m for v, m in rows}


def candidate_ids(venue: Venue, pairs: list[tuple[str, str]], last: str | None,
                  kalshi_chosen: str | None = None) -> list[str]:
    """Orders venue's candidate markets: last run's market, then the chosen Kalshi market's
    partner (Polymarket only), then the rest; each id once."""
    rest = [k if venue is Venue.KALSHI else p for k, p in pairs]
    partner = dict(pairs).get(kalshi_chosen) if venue is Venue.POLYMARKET_US else None
    return list(dict.fromkeys(i for i in (last, partner, *rest) if i))


def candidate_pairs(db: sqlite3.Connection, now: datetime) -> list[tuple[str, str]]:
    """Returns approved pairs whose Kalshi market closes more than a day from now, soonest first.

    Long-dated markets keep the same book all hour, so a $0.01 bid stays far from the ask.
    """
    return db.execute(
        "SELECT m.kalshi_id, m.pm_id FROM matches m JOIN markets k ON k.venue = 'kalshi' AND "
        "k.market_id = m.kalshi_id WHERE m.status IN ('approved_equivalent', 'auto_approved') "
        "AND json_extract(k.snapshot, '$.close_time') > ? "
        "ORDER BY json_extract(k.snapshot, '$.close_time') LIMIT 200",
        ((now + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),)).fetchall()


def kalshi_candidates(db: sqlite3.Connection, now: datetime, shards: set[int],
                      last: str | None = None, limit: int = 200) -> list[str]:
    """Returns Kalshi markets the probe can order on: only those trading on one of shards (the
    shards holding cash, since an order can use only its market's shard), closing more than a
    day from now. Last run's market comes first when it qualifies.

    The rest take turns by event, so each read tries a different event: events of approved
    pairs first, then soonest closing. Within an event the middle of its strike ladder comes
    first, since the strikes at either end tend to have a one-sided book with no ask high
    enough to probe. Approved long-dated pairs alone are not enough: they can all sit on a
    shard with no cash while every 15-minute market, and the cash, is on another.
    """
    if not shards:
        return []
    marks = ",".join("?" * len(shards))
    cutoff = (now + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = db.execute(
        "SELECT k.market_id, json_extract(k.snapshot, '$.event_id'), "
        "json_extract(k.snapshot, '$.close_time'), EXISTS (SELECT 1 FROM matches m "
        "WHERE m.kalshi_id = k.market_id "
        "AND m.status IN ('approved_equivalent', 'auto_approved')) "
        "FROM markets k WHERE k.venue = 'kalshi' "
        "AND json_extract(k.snapshot, '$.close_time') > ? "
        f"AND json_extract(k.snapshot, '$.exchange_index') IN ({marks})",
        (cutoff, *sorted(shards))).fetchall()
    events: dict[str, list[tuple[str, str, int]]] = {}
    for market_id, event_id, close, approved in rows:
        events.setdefault(event_id or market_id, []).append((market_id, close, approved))
    ladders = []
    for members in events.values():
        members.sort()
        mid = (len(members) - 1) / 2
        order = sorted(range(len(members)), key=lambda i: (abs(i - mid), i))
        rank = (-max(a for _, _, a in members), min(c for _, c, _ in members), members[0][0])
        ladders.append((rank, [members[i][0] for i in order]))
    ladders.sort()
    turns = [m for depth in range(max((len(ms) for _, ms in ladders), default=0))
             for _, ms in ladders if depth < len(ms) for m in (ms[depth],)]
    first = [last] if last in turns else []
    return list(dict.fromkeys([*first, *turns]))[:limit]


async def pick_market(client, venue: Venue, ids: list[str], gap_s: float = 1.0,
                      tries: int = 20) -> tuple[str, Side]:
    """Returns the first market in ids, and its side with the dearer best ask, when that ask is
    at least MIN_ASK; a $0.01 bid on that side is then far from filling.

    Reads at most tries books, gap_s apart, so the search stays well inside rate limits the
    monitor shares.
    """
    from moneymaker.venue_checks import own_ask, settle

    for i, market_id in enumerate(ids[:tries]):
        if i:
            await settle(gap_s)
        try:
            book = await client.get_orderbook(market_id)
        except Exception as exc:
            log.info("latency_probe.book_failed", venue=venue.value, market=market_id,
                     error=repr(exc)[:200])
            continue
        asks = [(a, s) for s in (Side.YES, Side.NO) if (a := own_ask(book, s)) is not None]
        if asks:
            ask, side = max(asks)
            if ask >= MIN_ASK:
                return market_id, side
    raise RuntimeError(f"{venue.value}: none of {min(len(ids), tries)} candidate markets has an "
                       f"ask of {MIN_ASK} or more on either side")


async def place_and_cancel(client, venue: Venue, market_id: str, side: Side,
                           pause_s: float) -> tuple[float, bool, float]:
    """Places one resting $0.01 buy of side, cancels it, and returns its round trip in ms,
    whether the placement opened a new connection, and the cancel's round trip in ms.

    A cancel that fails raises CancelFailed at once, naming the order to cancel by hand.
    """
    from moneymaker.orders import TimeInForce
    from moneymaker.venue_checks import one_contract, settle, timed
    from moneymaker.venues.keepalive import watch_connects

    req = one_contract(venue, market_id, side, PRICE, TimeInForce.GTC)
    with watch_connects() as connects:
        ack, sample = await timed("order", lambda: client.place_order(req))
    await settle(pause_s)
    try:
        _, cancel = await timed("cancel", lambda: client.cancel_order(ack.order_id, market_id))
    except Exception as exc:
        raise CancelFailed(f"could not cancel {venue.value} order {ack.order_id} on "
                           f"{market_id}: {exc!r}; cancel it in the app") from exc
    return sample.rtt_ms, bool(connects), cancel.rtt_ms


async def probe_venue(client, venue: Venue, market_id: str, side: Side, orders: int,
                      pause_s: float = 0.5) -> ProbeSummary:
    """Places and cancels orders resting $0.01 buys of side one at a time, timing each placement
    and, separately, each cancel.

    A cancel that fails raises CancelFailed at once, naming the order to cancel by hand.
    """
    from moneymaker.venue_checks import settle

    rtts, cancels = [], []
    for _ in range(orders):
        rtt, _new, cancel_ms = await place_and_cancel(client, venue, market_id, side, pause_s)
        rtts.append(rtt)
        cancels.append(cancel_ms)
        await settle(pause_s)
    return ProbeSummary(venue, market_id, rtts, cancels)


async def burst_orders(client, venue: Venue, market_id: str, side: Side, n: int = BURST,
                       pause_s: float = 0.5) -> BurstResult:
    """Places n resting $0.01 buys of side at the same moment, as legs of trades on different
    pairs go out together, then cancels each, and returns their round trips and how many new
    connections they opened. Over HTTP/1.1 every order beyond the first warm connection
    opens one; over HTTP/2 they share it.

    Every order that was placed is cancelled, even when another failed to place. A cancel
    that fails raises CancelFailed naming the orders to cancel by hand, after trying the rest.
    """
    from moneymaker.orders import TimeInForce
    from moneymaker.venue_checks import one_contract, settle, timed
    from moneymaker.venues.keepalive import watch_connects

    async def one():
        req = one_contract(venue, market_id, side, PRICE, TimeInForce.GTC)
        with watch_connects() as connects:
            ack, sample = await timed("order", lambda: client.place_order(req))
        return ack, sample.rtt_ms, len(connects)

    results = await asyncio.gather(*(one() for _ in range(n)), return_exceptions=True)
    placed = [r for r in results if not isinstance(r, BaseException)]
    await settle(pause_s)
    stuck = []
    for ack, _, _ in placed:
        try:
            await client.cancel_order(ack.order_id, market_id)
        except Exception as exc:
            stuck.append(f"{venue.value} order {ack.order_id} on {market_id}: {exc!r}")
    if stuck:
        raise CancelFailed("could not cancel " + "; ".join(stuck) + "; cancel them in the app")
    errors = [r for r in results if isinstance(r, BaseException)]
    if errors:
        raise errors[0]
    return BurstResult([rtt for _, rtt, _ in placed], sum(c for _, _, c in placed))


async def idle_order(client, venue: Venue, market_id: str, side: Side, since: float,
                     idle_s: float = IDLE_S, pause_s: float = 0.5) -> IdleResult:
    """Waits until idle_s seconds after since (time.monotonic()), then places and cancels one
    more order and returns its round trip and whether it opened a new connection.

    The client's keep-alive should run during the wait; this order shows whether it keeps the
    connection warm. A cancel that fails raises CancelFailed, as in probe_venue.
    """
    await asyncio.sleep(max(0.0, since + idle_s - time.monotonic()))
    rtt, new, _cancel = await place_and_cancel(client, venue, market_id, side, pause_s)
    return IdleResult(rtt, new)
