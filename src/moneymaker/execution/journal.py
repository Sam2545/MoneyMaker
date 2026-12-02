from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from decimal import Decimal

from moneymaker.execution.executor import PairPlan, TradeResult

SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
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
CREATE INDEX IF NOT EXISTS trades_started ON trades (started_at);
"""


class TradeJournal:
    """Stores every pair trade in the trades table of the match database."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Creates the trades table on db if needed."""
        self.db = db
        self.db.executescript(SCHEMA)

    def record(self, plan: PairPlan, result: TradeResult) -> None:
        """Writes one trade and its result."""
        detail = {"plan": {
            "kalshi": [plan.kalshi.side.value, str(plan.kalshi.price)],
            "pm": [plan.pm.side.value, str(plan.pm.price)],
            "signal_age_s": plan.signal_age_s,
        }, **result.summary()}
        self.db.execute(
            "INSERT INTO trades (started_at, kalshi_id, pm_id, label, status, reason, planned, "
            "expected_net, locked_net, realized_loss, unhedged, detail) "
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
            "SELECT COALESCE(SUM(realized_loss + MAX(0, -locked_net)), 0) FROM trades "
            "WHERE started_at >= ?", (start.isoformat(timespec="milliseconds"),),
        ).fetchone()
        return Decimal(str(row[0]))
