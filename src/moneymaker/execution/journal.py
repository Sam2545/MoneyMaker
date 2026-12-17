from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from decimal import Decimal

from moneymaker.execution.executor import PairPlan, TradeResult

SCHEMA = """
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
CREATE INDEX IF NOT EXISTS {table}_started ON {table} (started_at);
"""
TABLES = ("trades", "paper_trades", "paper_trades_shadow")


class TradeJournal:
    """Stores every pair trade in the trades (or paper_trades) table of the match database."""

    def __init__(self, db: sqlite3.Connection, table: str = "trades") -> None:
        """Creates table on db if needed; table is one of TABLES."""
        if table not in TABLES:
            raise ValueError(f"unknown trade table {table}")
        self.db, self.table = db, table
        self.db.executescript(SCHEMA.format(table=table))

    def record(self, plan: PairPlan, result: TradeResult) -> None:
        """Writes one trade and its result."""
        detail = {"plan": {
            "kalshi": [plan.kalshi.side.value, str(plan.kalshi.price)],
            "pm": [plan.pm.side.value, str(plan.pm.price)],
            "signal_age_s": plan.signal_age_s,
            "horizon": plan.horizon,
        }, **result.summary()}
        if plan.available is not None:
            detail["available"] = plan.available
        self.db.execute(
            f"INSERT INTO {self.table} (started_at, kalshi_id, pm_id, label, status, reason, "
            "planned, expected_net, locked_net, realized_loss, unhedged, detail) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (plan.detected_at.isoformat(timespec="milliseconds"),
             plan.kalshi.market.venue_market_id, plan.pm.market.venue_market_id, plan.label,
             result.status, result.reason, float(plan.contracts), float(plan.expected_net),
             float(result.locked_net), float(result.realized_loss), float(result.unhedged),
             json.dumps(detail)),
        )
        self.db.commit()

    def loss_since(self, start: datetime) -> Decimal:
        """Returns realized losses plus negative locked nets of trades started at or after start."""
        row = self.db.execute(
            "SELECT COALESCE(SUM(realized_loss + MAX(0, -locked_net)), 0) "
            f"FROM {self.table} "
            "WHERE started_at >= ?", (start.isoformat(timespec="milliseconds"),),
        ).fetchone()
        return Decimal(str(row[0]))


def summarize_trades(db: sqlite3.Connection, table: str, start: datetime) -> dict:
    """Returns counts, money and fill-quality figures for trades started at or after start.

    completion is second-leg contracts over first-leg contracts; net is locked net on hedged
    contracts minus realized unwind losses. refused_expected leaves out stale-book refusals,
    whose edges were likely never there.
    """
    import statistics

    from moneymaker.execution.settlement import is_stale_refusal

    if table not in TABLES:
        raise ValueError(f"unknown trade table {table}")
    db.executescript(SCHEMA.format(table=table))
    rows = db.execute(f"SELECT status, locked_net, realized_loss, unhedged, expected_net, "
                      f"detail, reason FROM {table} WHERE started_at >= ?",
                      (start.isoformat(timespec="milliseconds"),)).fetchall()
    by_status: dict[str, int] = {}
    leg1 = leg2 = locked = loss = expected = 0.0
    acks: dict[str, list[float]] = {"leg1_ack": [], "leg2_0_ack": []}
    by_horizon: dict[str, dict[str, float]] = {}
    for status, ln, rl, _, exp, detail, reason in rows:
        by_status[status] = by_status.get(status, 0) + 1
        locked, loss = locked + ln, loss + rl
        d = json.loads(detail)
        h = by_horizon.setdefault(d.get("plan", {}).get("horizon") or "-",
                                  {"traded": 0, "refused": 0, "net": 0.0,
                                   "refused_expected": 0.0})
        if status == "refused":
            h["refused"] += 1
            if not is_stale_refusal(reason):
                h["refused_expected"] = round(h["refused_expected"] + exp, 4)
        else:
            h["traded"] += 1
            h["net"] = round(h["net"] + ln - rl, 4)
        if status != "refused":
            expected += exp
        leg1 += float(d["leg1"]["contracts"])
        leg2 += float(d["leg2"]["contracts"])
        for k in acks:
            if k in d.get("timings", {}):
                acks[k].append(d["timings"][k])
    return {
        "trades": len(rows), "by_status": by_status,
        "locked_net": round(locked, 4), "realized_loss": round(loss, 4),
        "net": round(locked - loss, 4), "expected_net": round(expected, 4),
        "completion": round(leg2 / leg1, 4) if leg1 else None,
        "median_ack_ms": {k: round(statistics.median(v), 1) for k, v in acks.items() if v},
        "by_horizon": dict(sorted(by_horizon.items())),
    }
