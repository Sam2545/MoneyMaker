"""Copies new local records to the online Postgres copy (Supabase), oldest first.

The local SQLite database stays the source of truth. Each table is copied by its local id,
tracked in sync_state, with inserts that skip rows already copied, so a failed or repeated
run never duplicates or loses rows. The remote account only needs INSERT.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import structlog

log = structlog.get_logger(__name__)

BATCH = 1000
FAIL_ALERT_AFTER = 3
SCHEMA = "moneymaker"
LOCAL_STATE = """
CREATE TABLE IF NOT EXISTS sync_state (
    name TEXT PRIMARY KEY,
    last_id INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated_at TEXT
);
"""


@dataclass(frozen=True)
class SyncTable:
    """A local table copied by id, with its columns and how to convert each value."""

    name: str
    columns: tuple[str, ...]
    json_columns: tuple[str, ...] = ()


OPPORTUNITY_COLUMNS = (
    "id", "kalshi_id", "pm_id", "label", "asset", "template", "started_at", "ended_at",
    "duration_s", "max_cents_per_contract", "max_contracts", "max_net", "capital_at_max",
    "annualized_at_max", "updates", "open_leg", "open_exchange_at", "open_received_at",
    "other_exchange_at", "other_received_at", "close_leg", "close_exchange_at",
    "close_received_at", "episode_uid", "session_uid", "end_reason", "censored", "horizon",
    "seconds_to_close", "open_cents", "open_contracts", "record_status",
)
TRADE_COLUMNS = (
    "id", "started_at", "kalshi_id", "pm_id", "label", "status", "reason", "planned",
    "expected_net", "locked_net", "realized_loss", "unhedged", "detail",
)
SESSION_COLUMNS = ("id", "session_uid", "started_at", "code_version", "config")
SESSION_END_COLUMNS = ("id", "session_uid", "ended_at", "status", "ticks", "dropped")
TABLES = (
    SyncTable("collector_sessions", SESSION_COLUMNS, ("config",)),
    SyncTable("collector_session_ends", SESSION_END_COLUMNS),
    SyncTable("opportunities", OPPORTUNITY_COLUMNS),
    SyncTable("paper_trades", TRADE_COLUMNS, ("detail",)),
    SyncTable("trades", TRADE_COLUMNS, ("detail",)),
)


class Remote(Protocol):
    """The part of a Postgres connection the sync uses."""

    def executemany(self, query: str, rows: Iterable[Sequence[Any]]) -> None: ...
    def commit(self) -> None: ...


def insert_sql(table: SyncTable) -> str:
    """Returns the insert that skips rows the remote already has."""
    cols = ", ".join(table.columns)
    marks = ", ".join(["%s"] * len(table.columns))
    return (f"INSERT INTO {SCHEMA}.{table.name} ({cols}) VALUES ({marks}) "
            "ON CONFLICT DO NOTHING")


def local_exists(db: sqlite3.Connection, name: str) -> bool:
    """Returns True when the local database has the table."""
    return db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                      (name,)).fetchone() is not None


def cursor(db: sqlite3.Connection, name: str) -> int:
    """Returns the highest local id already copied for name."""
    row = db.execute("SELECT last_id FROM sync_state WHERE name = ?", (name,)).fetchone()
    return row[0] if row else 0


def set_state(db: sqlite3.Connection, name: str, *, last_id: int | None = None,
              error: str | None = None) -> int:
    """Records progress or a failure for name and returns its consecutive failure count."""
    now = datetime.now(UTC).isoformat(timespec="seconds")
    db.execute("INSERT OR IGNORE INTO sync_state (name) VALUES (?)", (name,))
    if error is None:
        db.execute("UPDATE sync_state SET last_id = COALESCE(?, last_id), failures = 0, "
                   "last_error = NULL, updated_at = ? WHERE name = ?", (last_id, now, name))
    else:
        db.execute("UPDATE sync_state SET failures = failures + 1, last_error = ?, "
                   "updated_at = ? WHERE name = ?", (error[:300], now, name))
    db.commit()
    return db.execute("SELECT failures FROM sync_state WHERE name = ?", (name,)).fetchone()[0]


def convert(table: SyncTable, row: sqlite3.Row) -> tuple:
    """Returns a local row as remote values, parsing JSON columns."""
    out = []
    present = set(row.keys())
    for col in table.columns:
        value = row[col] if col in present else None
        if col in table.json_columns and isinstance(value, str):
            value = json.loads(value)
        out.append(value)
    return tuple(out)


def copy_table(db: sqlite3.Connection, remote: Remote, table: SyncTable,
               wrap_json: Callable[[Any], Any] = lambda v: v) -> int:
    """Copies rows newer than the cursor in batches and returns how many were sent."""
    if not local_exists(db, table.name):
        return 0
    sent = 0
    sql = insert_sql(table)
    while True:
        after = cursor(db, table.name)
        rows = db.execute(f"SELECT * FROM {table.name} WHERE id > ? ORDER BY id LIMIT ?",
                          (after, BATCH)).fetchall()
        if not rows:
            return sent
        values = []
        for r in rows:
            v = list(convert(table, r))
            for i, col in enumerate(table.columns):
                if col in table.json_columns and v[i] is not None:
                    v[i] = wrap_json(v[i])
            values.append(v)
        remote.executemany(sql, values)
        remote.commit()
        set_state(db, table.name, last_id=rows[-1]["id"])
        sent += len(rows)


def copy_status(db: sqlite3.Connection, remote: Remote, status_path: Path) -> int:
    """Copies the current status file once per change, keyed by its modification time."""
    if not status_path.exists():
        return 0
    stamp = int(status_path.stat().st_mtime)
    if stamp <= cursor(db, "status_log"):
        return 0
    recorded = datetime.fromtimestamp(stamp, UTC)
    remote.executemany(f"INSERT INTO {SCHEMA}.status_log (recorded_at, status) VALUES (%s, %s) "
                       "ON CONFLICT DO NOTHING", [(recorded, status_path.read_text().strip())])
    remote.commit()
    set_state(db, "status_log", last_id=stamp)
    return 1


def run_sync(db: sqlite3.Connection, remote: Remote, status_path: Path,
             wrap_json: Callable[[Any], Any] = lambda v: v) -> dict[str, int]:
    """Copies every table and the status, returning rows sent per table."""
    db.row_factory = sqlite3.Row
    db.executescript(LOCAL_STATE)
    sent = {t.name: copy_table(db, remote, t, wrap_json) for t in TABLES}
    sent["status_log"] = copy_status(db, remote, status_path)
    return sent


def record_failure(db: sqlite3.Connection, error: str) -> int:
    """Counts a failed run and returns how many runs in a row have failed."""
    db.executescript(LOCAL_STATE)
    return set_state(db, "_run", error=error)


def record_success(db: sqlite3.Connection) -> None:
    """Resets the failed-run count."""
    db.executescript(LOCAL_STATE)
    set_state(db, "_run")
