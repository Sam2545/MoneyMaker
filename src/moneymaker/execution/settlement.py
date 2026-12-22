"""Settles paper trades against how their markets actually resolved.

A paper trade's locked_net assumes exactly one leg of each pair pays $1. That only holds when the
two markets truly resolve together; this module looks up each venue's real result once both
markets have closed and stores what the trade would actually have made in paper_settlements.

settled_net = payout on contracts still held at settlement
              - cost of those contracts (fees included) - realized_loss on any unwind.
"""

from __future__ import annotations

import asyncio
import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

import structlog

from moneymaker.models import Venue

# The trade journal's schema, so a settlement query works before the first trade is written.
JOURNAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS {table} (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    label TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    planned REAL NOT NULL,
    expected_net REAL NOT NULL,
    locked_net REAL NOT NULL,
    realized_loss REAL NOT NULL,
    unhedged REAL NOT NULL,
    detail TEXT NOT NULL
);
"""

log = structlog.get_logger(__name__)

ZERO = Decimal(0)
HELD_STATUSES = ("hedged", "partial_unwound", "unhedged", "unwound")
GIVE_UP = timedelta(days=14)
KALSHI_BATCH = 20

SETTLE_SCHEMA = """
CREATE TABLE IF NOT EXISTS {table} (
    trade_id INTEGER PRIMARY KEY,
    kalshi_result TEXT,
    pm_result TEXT,
    payout REAL NOT NULL,
    settled_net REAL NOT NULL,
    checked_at TEXT NOT NULL
);
"""
# Each trade journal that holds real or simulated positions settles into its own table.
SETTLE_TABLES = {"paper_trades": "paper_settlements", "trades": "trade_settlements",
                 "dry_trades": "dry_trade_settlements"}
SCHEMA = SETTLE_SCHEMA.format(table="paper_settlements")


def settle_table(trades: str) -> str:
    """Returns the settlement table of a trade journal, creating nothing."""
    if trades not in SETTLE_TABLES:
        raise ValueError(f"trade table {trades} is not settled")
    return SETTLE_TABLES[trades]


@dataclass(frozen=True)
class Settled:
    """One paper trade's outcome at settlement."""

    trade_id: int
    kalshi_result: str | None
    pm_result: str | None
    payout: Decimal
    settled_net: Decimal


def settle_trade(trade_id: int, detail: dict, kalshi_result: str | None,
                 pm_result: str | None) -> Settled | None:
    """Returns the trade's settled outcome, or None while a held leg's market has no result.

    Results are "yes" or "no" per venue; leg sides come from the plan, and leg1 is on
    detail["first"].
    """
    l1, l2, uw = detail["leg1"], detail["leg2"], detail["unwound"]
    n1, n2, nu = (Decimal(l1["contracts"]), Decimal(l2["contracts"]), Decimal(uw["contracts"]))
    first = Venue(detail.get("first") or Venue.POLYMARKET_US.value)
    second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
    sides = {Venue.KALSHI: detail["plan"]["kalshi"][0],
             Venue.POLYMARKET_US: detail["plan"]["pm"][0]}
    results = {Venue.KALSHI: kalshi_result, Venue.POLYMARKET_US: pm_result}
    held1, held2 = n1 - nu, n2
    payout = ZERO
    for venue, held in ((first, held1), (second, held2)):
        if held <= 0:
            continue
        if results[venue] not in ("yes", "no"):
            return None
        if results[venue] == sides[venue]:
            payout += held
    per1 = (Decimal(l1["cost"]) + Decimal(l1["fees"])) / n1 if n1 else ZERO
    realized = Decimal(str(detail.get("realized_loss") or 0))
    net = payout - held1 * per1 - (Decimal(l2["cost"]) + Decimal(l2["fees"])) - realized
    return Settled(trade_id, kalshi_result, pm_result, payout, net)


def kalshi_result(m: dict) -> str | None:
    """Returns "yes" or "no" for a finalized Kalshi market, else None."""
    if m.get("status") in ("finalized", "settled") and m.get("result") in ("yes", "no"):
        return m["result"]
    return None


def pm_result(m: dict) -> str | None:
    """Returns "yes" or "no" for a resolved PM market from its long side's final price."""
    if m.get("status") != "MARKET_STATUS_RESOLVED":
        return None
    for side in m.get("marketSides") or []:
        if side.get("long") is True:
            price = str(side.get("price"))
            return "yes" if price == "1" else "no" if price == "0" else None
    return None


async def fetch_results(kalshi, pm, kalshi_ids: set[str], pm_ids: set[str],
                        gap_s: float = 0.6) -> tuple[dict[str, str], dict[str, str]]:
    """Looks up final results, batching Kalshi and pacing PM's one-market reads by gap_s."""
    k_out: dict[str, str] = {}
    ids = sorted(kalshi_ids)
    for i in range(0, len(ids), KALSHI_BATCH):
        data = await kalshi._get("/markets", {"tickers": ",".join(ids[i:i + KALSHI_BATCH])})
        for m in data.get("markets") or []:
            if (r := kalshi_result(m)) is not None:
                k_out[m["ticker"]] = r
    p_out: dict[str, str] = {}
    for slug in sorted(pm_ids):
        data = await pm._get("/v1/markets", {"slug": slug})
        for m in data.get("markets") or []:
            if m.get("slug") == slug and (r := pm_result(m)) is not None:
                p_out[slug] = r
        await asyncio.sleep(gap_s)
    return k_out, p_out


def due_trades(db: sqlite3.Connection, now: datetime, limit: int,
               trades: str = "paper_trades") -> list[tuple]:
    """Returns unsettled trades of the trades journal whose markets have both closed, oldest
    first.

    Trades whose markets closed more than GIVE_UP ago are skipped, so a market that never
    reports a result cannot keep newer trades waiting.
    """
    settled = settle_table(trades)
    db.executescript(SETTLE_SCHEMA.format(table=settled))
    marks = ",".join("?" * len(HELD_STATUSES))
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    return db.execute(
        f"SELECT t.id, t.kalshi_id, t.pm_id, t.realized_loss, t.detail FROM {trades} t "
        f"LEFT JOIN {settled} s ON s.trade_id = t.id "
        f"LEFT JOIN markets k ON k.venue = 'kalshi' AND k.market_id = t.kalshi_id "
        f"LEFT JOIN markets p ON p.venue = 'polymarket_us' AND p.market_id = t.pm_id "
        f"WHERE s.trade_id IS NULL AND t.status IN ({marks}) "
        f"AND COALESCE(json_extract(k.snapshot, '$.close_time'), '') < ? "
        f"AND COALESCE(json_extract(p.snapshot, '$.close_time'), '') < ? "
        f"AND (max(COALESCE(json_extract(k.snapshot, '$.close_time'), ''), "
        f"COALESCE(json_extract(p.snapshot, '$.close_time'), '')) = '' OR "
        f"max(COALESCE(json_extract(k.snapshot, '$.close_time'), ''), "
        f"COALESCE(json_extract(p.snapshot, '$.close_time'), '')) >= ?) "
        f"ORDER BY t.started_at LIMIT ?",
        (*HELD_STATUSES, stamp, stamp, (now - GIVE_UP).strftime("%Y-%m-%dT%H:%M:%SZ"),
         limit)).fetchall()


async def settle_paper(db: sqlite3.Connection, kalshi, pm, now: datetime,
                       limit: int = 60, trades: str = "paper_trades") -> list[Settled]:
    """Settles up to limit closed trades of the trades journal (paper by default) against real
    results and stores each outcome in its settlement table.

    Trades whose results are not out yet stay unsettled and are tried again next time.
    """
    rows = due_trades(db, now, limit, trades)
    if not rows:
        return []
    k_res, p_res = await fetch_results(kalshi, pm, {r[1] for r in rows}, {r[2] for r in rows})
    return record_settlements(db, rows, k_res, p_res, now, trades)


async def settle_off_loop(db: sqlite3.Connection, kalshi, pm, now: datetime,
                          limit: int = 60, trades: str = "paper_trades") -> list[Settled]:
    """settle_paper with its database work (finding due trades, working out and writing their
    outcomes, and the commit's wait for the disk) on worker threads, each through its own
    connection to db's file, so only the network reads of results run on the event loop.
    Runs settle_paper itself when db is in memory."""
    path = db.execute("PRAGMA database_list").fetchone()[2]
    if not path:
        return await settle_paper(db, kalshi, pm, now, limit, trades)

    def on_own_connection(work):
        conn = sqlite3.connect(path, timeout=10.0)
        try:
            return work(conn)
        finally:
            conn.close()

    rows = await asyncio.to_thread(on_own_connection,
                                   lambda c: due_trades(c, now, limit, trades))
    if not rows:
        return []
    k_res, p_res = await fetch_results(kalshi, pm, {r[1] for r in rows}, {r[2] for r in rows})
    return await asyncio.to_thread(on_own_connection, lambda c: record_settlements(
        c, rows, k_res, p_res, now, trades))


def record_settlements(db: sqlite3.Connection, rows: list[tuple], k_res: dict[str, str],
                       p_res: dict[str, str], now: datetime,
                       trades: str = "paper_trades") -> list[Settled]:
    """Works out and stores the outcome of each due trade (due_trades rows) whose results
    are both in, and commits; returns them."""
    settled = settle_table(trades)
    done: list[Settled] = []
    for trade_id, kid, pid, realized, detail in rows:
        d = json.loads(detail)
        d["realized_loss"] = realized
        s = settle_trade(trade_id, d, k_res.get(kid), p_res.get(pid))
        if s is None:
            continue
        db.execute(f"INSERT OR REPLACE INTO {settled} VALUES (?, ?, ?, ?, ?, ?)",
                   (s.trade_id, s.kalshi_result, s.pm_result, float(s.payout),
                    float(s.settled_net), now.isoformat(timespec="milliseconds")))
        done.append(s)
        if s.payout == 0 and d["status"] == "hedged":
            log.warning("paper.hedge_broke", table=trades, trade=trade_id, kalshi=kid, pm=pid,
                        kalshi_result=s.kalshi_result, pm_result=s.pm_result)
    db.commit()
    return done


def settled_totals(db: sqlite3.Connection, start: datetime | None = None,
                   trades: str = "paper_trades") -> dict:
    """Returns settled count, settled net, the locked net those trades reported, and how many
    hedges paid nothing, for trades of the trades journal started at or after start."""
    settled = settle_table(trades)
    db.executescript(SETTLE_SCHEMA.format(table=settled))
    from moneymaker.execution.journal import SCHEMA as JOURNAL_SCHEMA

    db.executescript(JOURNAL_SCHEMA.format(table=trades))
    since = start.isoformat(timespec="milliseconds") if start else ""
    n, net, locked, broke = db.execute(
        "SELECT count(*), COALESCE(sum(s.settled_net), 0), "
        "COALESCE(sum(t.locked_net - t.realized_loss), 0), "
        "COALESCE(sum(t.status = 'hedged' AND s.payout = 0), 0) "
        f"FROM {settled} s JOIN {trades} t ON t.id = s.trade_id "
        "WHERE t.started_at >= ?", (since,)).fetchone()
    return {"settled": n, "settled_net": round(net, 4), "reported_net": round(locked, 4),
            "broken_hedges": broke}


STALE_BOOK_REASON = re.compile(r"book (?:\d+(?:\.\d+)? s old|has no update time)")
FEED_BEHIND_REASON = re.compile(r"ms behind \(limit|feed silent [\d,]+ ms|feed settling:")
HORIZON_ORDER = ("15min", "hourly", "daily", "weekly", "long")


def is_stale_refusal(reason: str | None) -> bool:
    """Returns True when a refusal was for a stale book or a feed (or the event loop) running
    behind, whose edge was likely never real."""
    return bool(reason and (STALE_BOOK_REASON.search(reason)
                            or FEED_BEHIND_REASON.search(reason)))


def venue_cash(detail: dict, kalshi_result: str | None, pm_result: str | None
               ) -> dict[Venue, Decimal]:
    """Returns how one settled trade moved cash on each venue: payouts on the contracts held
    there to settlement, minus what its legs cost with fees, plus what an unwind sold back.

    The two values sum to the trade's settled net. Leg 1 and any unwind are on detail["first"].
    """
    l1, l2, uw = detail["leg1"], detail["leg2"], detail["unwound"]
    first = Venue(detail.get("first") or Venue.POLYMARKET_US.value)
    second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
    sides = {Venue.KALSHI: detail["plan"]["kalshi"][0],
             Venue.POLYMARKET_US: detail["plan"]["pm"][0]}
    results = {Venue.KALSHI: kalshi_result, Venue.POLYMARKET_US: pm_result}
    held = {first: Decimal(l1["contracts"]) - Decimal(uw["contracts"]),
            second: Decimal(l2["contracts"])}
    cash = {first: -(Decimal(l1["cost"]) + Decimal(l1["fees"]))
            + Decimal(uw["cost"]) - Decimal(uw["fees"]),
            second: -(Decimal(l2["cost"]) + Decimal(l2["fees"]))}
    for venue in (first, second):
        if held[venue] > 0 and results[venue] == sides[venue]:
            cash[venue] += held[venue]
    return cash


def venue_flows(db: sqlite3.Connection, trades: str, since: datetime
                ) -> tuple[dict[Venue, Decimal], datetime | None, int]:
    """Returns the cash each venue gained (negative: lost) over the settled trades of the
    trades journal started at or after since, the first such trade's start, and their count."""
    settled = settle_table(trades)
    from moneymaker.execution.journal import SCHEMA as JOURNAL_SCHEMA

    db.executescript(SETTLE_SCHEMA.format(table=settled))
    db.executescript(JOURNAL_SCHEMA.format(table=trades))
    rows = db.execute(
        f"SELECT t.started_at, t.detail, s.kalshi_result, s.pm_result FROM {settled} s "
        f"JOIN {trades} t ON t.id = s.trade_id WHERE t.started_at >= ? ORDER BY t.started_at",
        (since.isoformat(timespec="milliseconds"),)).fetchall()
    flows = {Venue.KALSHI: ZERO, Venue.POLYMARKET_US: ZERO}
    for _, detail, kr, pr in rows:
        for venue, amount in venue_cash(json.loads(detail), kr, pr).items():
            flows[venue] += amount
    first = datetime.fromisoformat(rows[0][0]) if rows else None
    return flows, first, len(rows)


def cash_moved(db: sqlite3.Connection, trades: str, since: datetime
               ) -> tuple[dict[Venue, Decimal], dict[Venue, Decimal]]:
    """Returns, for the trades journal's trades started at or after since, the cash they moved
    on each venue so far and the cost of what they still hold unsettled on each venue.

    Cash moved is each trade's leg costs and fees out and unwind proceeds in, plus, once its
    markets have settled, the payout on the venue whose side won: what a real account would
    show. Dry-run adds it to the real starting balances to get its virtual cash.
    """
    settled = settle_table(trades)
    from moneymaker.execution.journal import SCHEMA as JOURNAL_SCHEMA

    db.executescript(SETTLE_SCHEMA.format(table=settled))
    db.executescript(JOURNAL_SCHEMA.format(table=trades))
    rows = db.execute(
        f"SELECT t.detail, s.trade_id, s.kalshi_result, s.pm_result FROM {trades} t "
        f"LEFT JOIN {settled} s ON s.trade_id = t.id "
        f"WHERE t.started_at >= ? AND t.status != 'refused'",
        (since.isoformat(timespec="milliseconds"),)).fetchall()
    moved = {Venue.KALSHI: ZERO, Venue.POLYMARKET_US: ZERO}
    held = {Venue.KALSHI: ZERO, Venue.POLYMARKET_US: ZERO}
    for detail, settled_id, kr, pr in rows:
        d = json.loads(detail)
        if "leg1" not in d:
            continue
        cash = venue_cash(d, kr, pr) if settled_id is not None else venue_cash(d, None, None)
        for venue, amount in cash.items():
            moved[venue] += amount
            if settled_id is None:
                held[venue] -= amount
    return moved, held
