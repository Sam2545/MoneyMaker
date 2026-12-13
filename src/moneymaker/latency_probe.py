"""Hourly order-latency probe that keeps the paper trader's per-venue delays measured.

Each run places a batch of 1-contract $0.01 buys on each venue, one at a time, on whichever side
of a market has the dearer best ask (at least MIN_ASK), so nothing fills, cancels each, and
stores one summary row per venue: the median and mean order round trip and the paper latency
it implies (the median rounded up to the next 50 ms). The monitor reads the newest row per
venue on each refresh.
"""

from __future__ import annotations

import math
import sqlite3
import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

import structlog

from moneymaker.models import Side, Venue

log = structlog.get_logger(__name__)

PRICE = Decimal("0.01")
MIN_ASK = Decimal("0.05")
STEP_MS = 50
MAX_AGE = timedelta(hours=6)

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
    paper_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS latency_probes_at ON latency_probes (venue, at);
"""


def paper_ms(median_ms: float) -> int:
    """Returns median_ms rounded up to the next multiple of 50 ms, at least 50."""
    return max(STEP_MS, math.ceil(median_ms / STEP_MS) * STEP_MS)


@dataclass(frozen=True)
class ProbeSummary:
    """One venue's batch of timed orders."""

    venue: Venue
    market_id: str
    rtts_ms: list[float]

    @property
    def median_ms(self) -> float:
        return statistics.median(self.rtts_ms)

    @property
    def mean_ms(self) -> float:
        return statistics.fmean(self.rtts_ms)

    @property
    def paper_ms(self) -> int:
        return paper_ms(self.median_ms)


def save(db: sqlite3.Connection, s: ProbeSummary, at: datetime) -> None:
    """Stores one summary row for s."""
    db.executescript(SCHEMA)
    db.execute("INSERT INTO latency_probes (at, venue, market_id, orders, median_ms, mean_ms, "
               "max_ms, paper_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
               (at.isoformat(timespec="milliseconds"), s.venue.value, s.market_id,
                len(s.rtts_ms), round(s.median_ms, 1), round(s.mean_ms, 1),
                round(max(s.rtts_ms), 1), s.paper_ms))
    db.commit()


class CancelFailed(RuntimeError):
    """A probe order may still be resting; it needs cancelling by hand."""


def latest_paper_ms(db: sqlite3.Connection, now: datetime) -> dict[Venue, tuple[int, datetime]]:
    """Returns each venue's paper latency and probe time from its newest probe within MAX_AGE."""
    db.executescript(SCHEMA)
    rows = db.execute(
        "SELECT venue, paper_ms, at FROM latency_probes p WHERE at = (SELECT max(at) FROM "
        "latency_probes q WHERE q.venue = p.venue) AND at >= ?",
        ((now - MAX_AGE).isoformat(timespec="milliseconds"),)).fetchall()
    return {Venue(v): (int(ms), datetime.fromisoformat(at)) for v, ms, at in rows}


def last_markets(db: sqlite3.Connection) -> dict[Venue, str]:
    """Returns the market each venue's newest probe used, to try first next time."""
    db.executescript(SCHEMA)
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


async def probe_venue(client, venue: Venue, market_id: str, side: Side, orders: int,
                      pause_s: float = 0.5) -> ProbeSummary:
    """Places and cancels orders resting $0.01 buys of side one at a time and times each placement.

    A cancel that fails raises CancelFailed at once, naming the order to cancel by hand.
    """
    from moneymaker.orders import TimeInForce
    from moneymaker.venue_checks import one_contract, settle, timed

    rtts = []
    for _ in range(orders):
        req = one_contract(venue, market_id, side, PRICE, TimeInForce.GTC)
        ack, sample = await timed("order", lambda r=req: client.place_order(r))
        rtts.append(sample.rtt_ms)
        await settle(pause_s)
        try:
            await client.cancel_order(ack.order_id, market_id)
        except Exception as exc:
            raise CancelFailed(f"could not cancel {venue.value} order {ack.order_id} on "
                               f"{market_id}: {exc!r}; cancel it in the app") from exc
        await settle(pause_s)
    return ProbeSummary(venue, market_id, rtts)
