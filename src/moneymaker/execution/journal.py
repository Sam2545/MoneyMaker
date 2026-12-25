from __future__ import annotations

import contextlib
import json
import sqlite3
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal

from moneymaker.execution.executor import PairPlan, TradeResult
from moneymaker.execution.gate import GATE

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
TABLES = ("trades", "dry_trades", "paper_trades", "paper_trades_shadow")


class TradeJournal:
    """Stores every pair trade in the trades (or paper_trades) table of the match database."""

    def __init__(self, db: sqlite3.Connection, table: str = "trades") -> None:
        """Creates table on db if needed; table is one of TABLES."""
        if table not in TABLES:
            raise ValueError(f"unknown trade table {table}")
        self.db, self.table = db, table
        self.db.executescript(SCHEMA.format(table=table))
        # Returns the venues' feed lag around a decision time (Monitor.feed_at), journaled in
        # each row's detail.feed. None: no feed lag.
        self.feed: Callable[[datetime], dict] | None = None

    def record(self, plan: PairPlan, result: TradeResult) -> None:
        """Writes one trade and its result."""
        self.write(self.row(plan, result))

    def write(self, row: tuple) -> None:
        """Inserts one row from row() and commits."""
        insert(self.db, self.table, row)

    def row(self, plan: PairPlan, result: TradeResult) -> tuple:
        """Returns the trade's column values, in INSERT order."""
        detail = {"plan": {
            "kalshi": [plan.kalshi.side.value, str(plan.kalshi.price)],
            "pm": [plan.pm.side.value, str(plan.pm.price)],
            "signal_age_s": plan.signal_age_s,
            "horizon": plan.horizon,
        }, **result.summary()}
        if plan.available is not None:
            detail["available"] = plan.available
        if plan.speed is not None:
            detail["speed"] = plan.speed
        if self.feed is not None:
            # A lag summary must never lose the trade's row.
            with contextlib.suppress(Exception):
                detail["feed"] = self.feed(plan.detected_at)
        return (plan.detected_at.isoformat(timespec="milliseconds"),
                plan.kalshi.market.venue_market_id, plan.pm.market.venue_market_id, plan.label,
                result.status, result.reason, float(plan.contracts), float(plan.expected_net),
                float(result.locked_net), float(result.realized_loss), float(result.unhedged),
                json.dumps(detail))

    def amend(self, plan: PairPlan, result: TradeResult, extra: dict | None = None) -> None:
        """Rewrites the row record() wrote for plan with result, adding extra to its detail."""
        update(self.db, self.table, self.amended(plan, result, extra))

    def amended(self, plan: PairPlan, result: TradeResult, extra: dict | None) -> tuple:
        """Returns amend()'s UPDATE values: the new columns, then the row's key."""
        row = self.row(plan, result)
        detail = json.loads(row[11]) | (extra or {})
        return (row[4], row[5], row[8], row[9], row[10], json.dumps(detail),
                row[0], row[1], row[2])

    def loss_since(self, start: datetime) -> Decimal:
        """Returns realized losses plus negative locked nets of trades started at or after start."""
        row = self.db.execute(
            "SELECT COALESCE(SUM(realized_loss + MAX(0, -locked_net)), 0) "
            f"FROM {self.table} "
            "WHERE started_at >= ?", (start.isoformat(timespec="milliseconds"),),
        ).fetchone()
        return Decimal(str(row[0]))


def insert(db: sqlite3.Connection, table: str, row: tuple) -> None:
    """Inserts one journal row and commits."""
    db.execute(
        f"INSERT INTO {table} (started_at, kalshi_id, pm_id, label, status, reason, planned, "
        "expected_net, locked_net, realized_loss, unhedged, detail) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", row)
    db.commit()


def update(db: sqlite3.Connection, table: str, values: tuple) -> None:
    """Rewrites one journal row's outcome from TradeJournal.amended() values and commits.

    A row is keyed by its start time and pair, as paper twins are.
    """
    db.execute(
        f"UPDATE {table} SET status = ?, reason = ?, locked_net = ?, realized_loss = ?, "
        "unhedged = ?, detail = ? WHERE started_at = ? AND kalshi_id = ? AND pm_id = ?", values)
    db.commit()


class BackgroundJournal(TradeJournal):
    """A trade journal whose inserts and commits run on a writer thread with its own
    connection, so a slow disk write never holds the event loop. For paper journals only: a
    row lands a few milliseconds after record() returns, and the last ones are flushed by
    close(). Live and dry-run journals stay synchronous, since they must be on disk (and read
    back for cash) before trading goes on. An in-memory database writes in place.
    """

    def __init__(self, db: sqlite3.Connection, table: str = "paper_trades") -> None:
        """Creates the table, then starts the writer thread on db's file."""
        import queue
        import threading

        super().__init__(db, table)
        self.path = db.execute("PRAGMA database_list").fetchone()[2]
        # A row to insert, or ("amend", values) to update one already queued or written.
        self.queue: queue.Queue[tuple | None] = queue.Queue()
        self.failed = 0
        self.thread = None
        if self.path:
            self.thread = threading.Thread(target=self._run, name=f"journal-{table}",
                                           daemon=True)
            self.thread.start()

    def write(self, row: tuple) -> None:
        """Queues the row for the writer thread, or writes it in place without one."""
        if self.thread is None:
            insert(self.db, self.table, row)
        else:
            self.queue.put(row)

    def amend(self, plan: PairPlan, result: TradeResult, extra: dict | None = None) -> None:
        """Queues a rewrite of plan's row behind its insert, or rewrites it in place."""
        values = self.amended(plan, result, extra)
        if self.thread is None:
            update(self.db, self.table, values)
        else:
            self.queue.put(("amend", values))

    def _run(self) -> None:
        """Writes queued rows until close() sends None; a failed write is logged and dropped."""
        import structlog

        log = structlog.get_logger()
        conn = sqlite3.connect(self.path, timeout=10.0)
        try:
            while (row := self.queue.get()) is not None:
                # In the live process, no write while a trade is in flight (execution/gate.py).
                GATE.wait("journal")
                try:
                    if row[0] == "amend":
                        update(conn, self.table, row[1])
                    else:
                        insert(conn, self.table, row)
                except sqlite3.Error as exc:
                    self.failed += 1
                    log.warning("journal.write_failed", table=self.table, error=repr(exc)[:200])
                finally:
                    self.queue.task_done()
        finally:
            conn.close()

    def flush(self, timeout: float = 10.0) -> None:
        """Waits until every queued row is written (for tests and shutdown)."""
        import time

        end = time.monotonic() + timeout
        while self.thread is not None and self.queue.unfinished_tasks and time.monotonic() < end:
            time.sleep(0.005)

    def close(self, timeout: float = 10.0) -> None:
        """Writes what is queued, then stops the writer thread."""
        if self.thread is not None:
            self.queue.put(None)
            self.thread.join(timeout)
            self.thread = None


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
    leg1 = leg2 = locked = loss = expected = missed_expected = 0.0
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
        if status == "no_fill":
            missed_expected += exp
        leg1 += float(d["leg1"]["contracts"])
        leg2 += float(d["leg2"]["contracts"])
        for k in acks:
            if k in d.get("timings", {}):
                acks[k].append(d["timings"][k])
    return {
        "trades": len(rows), "by_status": by_status,
        "locked_net": round(locked, 4), "realized_loss": round(loss, 4),
        "net": round(locked - loss, 4), "expected_net": round(expected, 4),
        "no_fill_expected": round(missed_expected, 4),
        "completion": round(leg2 / leg1, 4) if leg1 else None,
        "median_ack_ms": {k: round(statistics.median(v), 1) for k, v in acks.items() if v},
        "by_horizon": dict(sorted(by_horizon.items())),
    }


def twin_rows(db: sqlite3.Connection, table: str, start: datetime) -> list[dict]:
    """Returns each trade of a live or dry-run journal started at or after start beside its
    paper twin: the paper trade on the same pair decided at the same moment, or None.

    Both traders get each edge in the same monitor call, so a twin has the same pair and the
    same started_at.
    """
    if table not in ("trades", "dry_trades"):
        raise ValueError(f"{table} has no paper twins")
    for t in (table, "paper_trades"):
        db.executescript(SCHEMA.format(table=t))
    rows = db.execute(
        f"SELECT t.started_at, t.kalshi_id, t.label, t.status, t.planned, t.expected_net, "
        f"t.locked_net - t.realized_loss, t.detail, p.status, p.planned, "
        f"p.locked_net - p.realized_loss, p.detail FROM {table} t "
        f"LEFT JOIN paper_trades p ON p.kalshi_id = t.kalshi_id AND p.pm_id = t.pm_id "
        f"AND p.started_at = t.started_at WHERE t.started_at >= ? ORDER BY t.started_at",
        (start.isoformat(timespec="milliseconds"),)).fetchall()
    out = []
    for (at, kid, label, st, planned, exp, net, detail, p_st, p_planned, p_net,
         p_detail) in rows:
        d = json.loads(detail)
        pd = json.loads(p_detail) if p_detail else None
        out.append({
            "started_at": at, "kalshi_id": kid, "label": label, "status": st,
            "planned": planned, "expected": exp, "net": net,
            "filled": (Decimal(d["leg1"]["contracts"]), Decimal(d["leg2"]["contracts"])),
            "fees": Decimal(d["leg1"]["fees"]) + Decimal(d["leg2"]["fees"]),
            "paper": None if pd is None else {
                "status": p_st, "planned": p_planned, "net": p_net,
                "filled": (Decimal(pd["leg1"]["contracts"]), Decimal(pd["leg2"]["contracts"])),
                "fees": Decimal(pd["leg1"]["fees"]) + Decimal(pd["leg2"]["fees"])},
        })
    return out


# Statuses of rows that filled nothing on either venue: no position, cash or loss to track.
MOVED_NOTHING = frozenset({"refused", "no_fill"})


class LiveJournal(BackgroundJournal):
    """The live and dry-run journal. A trade that filled anything is inserted and committed on
    the caller (the event loop) before trading goes on, as positions and dry-run cash are
    rebuilt from those rows; refusals and no fills, nearly all rows, go to the writer thread,
    so their commits (which can wait on the monitor's writers for the shared database's lock)
    never hold the loop. Such a row lands a few milliseconds late, and one queued when the
    process dies is lost, which changes no position.
    """

    def write(self, row: tuple) -> None:
        """Queues a row that moved nothing; inserts any other row in place."""
        if row[4] in MOVED_NOTHING and not any(row[8:11]):
            super().write(row)
        else:
            insert(self.db, self.table, row)
