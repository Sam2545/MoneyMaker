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

log = structlog.get_logger(__name__)

ZERO = Decimal(0)
HELD_STATUSES = ("hedged", "partial_unwound", "unhedged", "unwound")
GIVE_UP = timedelta(days=14)
KALSHI_BATCH = 20

SCHEMA = """
CREATE TABLE IF NOT EXISTS paper_settlements (
    trade_id INTEGER PRIMARY KEY,
    kalshi_result TEXT,
    pm_result TEXT,
    payout REAL NOT NULL,
    settled_net REAL NOT NULL,
    checked_at TEXT NOT NULL
);
"""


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


def due_trades(db: sqlite3.Connection, now: datetime, limit: int) -> list[tuple]:
    """Returns unsettled paper trades whose markets have both closed, oldest first.

    Trades whose markets closed more than GIVE_UP ago are skipped, so a market that never
    reports a result cannot keep newer trades waiting.
    """
    db.executescript(SCHEMA)
    marks = ",".join("?" * len(HELD_STATUSES))
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    return db.execute(
        f"SELECT t.id, t.kalshi_id, t.pm_id, t.realized_loss, t.detail FROM paper_trades t "
        f"LEFT JOIN paper_settlements s ON s.trade_id = t.id "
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
                       limit: int = 60) -> list[Settled]:
    """Settles up to limit closed paper trades against real results and stores each outcome.

    Trades whose results are not out yet stay unsettled and are tried again next time.
    """
    rows = due_trades(db, now, limit)
    if not rows:
        return []
    k_res, p_res = await fetch_results(kalshi, pm, {r[1] for r in rows}, {r[2] for r in rows})
    done: list[Settled] = []
    for trade_id, kid, pid, realized, detail in rows:
        d = json.loads(detail)
        d["realized_loss"] = realized
        s = settle_trade(trade_id, d, k_res.get(kid), p_res.get(pid))
        if s is None:
            continue
        db.execute("INSERT OR REPLACE INTO paper_settlements VALUES (?, ?, ?, ?, ?, ?)",
                   (s.trade_id, s.kalshi_result, s.pm_result, float(s.payout),
                    float(s.settled_net), now.isoformat(timespec="milliseconds")))
        done.append(s)
        if s.payout == 0 and d["status"] == "hedged":
            log.warning("paper.hedge_broke", trade=trade_id, kalshi=kid, pm=pid,
                        kalshi_result=s.kalshi_result, pm_result=s.pm_result)
    db.commit()
    return done


def settled_totals(db: sqlite3.Connection, start: datetime | None = None) -> dict:
    """Returns settled count, settled net, the locked net those trades reported, and how many
    hedges paid nothing, for trades started at or after start."""
    db.executescript(SCHEMA)
    since = start.isoformat(timespec="milliseconds") if start else ""
    n, net, locked, broke = db.execute(
        "SELECT count(*), COALESCE(sum(s.settled_net), 0), "
        "COALESCE(sum(t.locked_net - t.realized_loss), 0), "
        "COALESCE(sum(t.status = 'hedged' AND s.payout = 0), 0) "
        "FROM paper_settlements s JOIN paper_trades t ON t.id = s.trade_id "
        "WHERE t.started_at >= ?", (since,)).fetchone()
    return {"settled": n, "settled_net": round(net, 4), "reported_net": round(locked, 4),
            "broken_hedges": broke}


STALE_BOOK_REASON = re.compile(r"book (?:\d+(?:\.\d+)? s old|has no update time)")
HORIZON_ORDER = ("15min", "hourly", "daily", "weekly", "long")


def is_stale_refusal(reason: str | None) -> bool:
    """Returns True when a refusal was for a stale book, whose edge was likely never real."""
    return bool(reason and STALE_BOOK_REASON.search(reason))


def lifetime_totals(db: sqlite3.Connection) -> dict:
    """Returns paper results since the first paper trade, in total and per capital class.

    Each group holds traded count, seen (expected of trades taken plus refusals, leaving out
    stale-book refusals), taken (expected of trades taken), refused (expected of refusals),
    net (locked minus unwind losses), settled count, settled actual and hedges that paid
    nothing. Trades from before classes existed fall under "unclassed".
    """
    from moneymaker.execution.journal import SCHEMA as JOURNAL_SCHEMA

    db.executescript(JOURNAL_SCHEMA.format(table="paper_trades"))
    db.executescript(SCHEMA)
    rows = db.execute(
        "SELECT t.started_at, t.status, t.reason, t.expected_net, t.locked_net, "
        "t.realized_loss, t.detail, s.settled_net, s.payout "
        "FROM paper_trades t LEFT JOIN paper_settlements s ON s.trade_id = t.id").fetchall()

    def group() -> dict:
        return {"traded": 0, "taken": 0.0, "refused": 0.0, "net": 0.0, "settled": 0,
                "settled_net": 0.0, "broken_hedges": 0}

    total, by = group(), {}
    first = None
    for started, status, reason, exp, locked, loss, detail, s_net, payout in rows:
        first = started if first is None or started < first else first
        name = json.loads(detail).get("plan", {}).get("horizon") or "unclassed"
        for g in (total, by.setdefault(name, group())):
            if status == "refused":
                if not is_stale_refusal(reason):
                    g["refused"] += exp
                continue
            g["traded"] += 1
            g["taken"] += exp
            g["net"] += locked - loss
            if s_net is not None:
                g["settled"] += 1
                g["settled_net"] += s_net
                g["broken_hedges"] += int(status == "hedged" and payout == 0)
    order = {h: i for i, h in enumerate(HORIZON_ORDER)}
    return {"first": datetime.fromisoformat(first) if first else None, "total": total,
            "by_horizon": dict(sorted(by.items(), key=lambda kv: order.get(kv[0], 99)))}
