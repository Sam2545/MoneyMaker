"""Copies new local records to the online Postgres copy (Supabase), oldest first.

The local SQLite database stays the source of truth. Each table is copied by its local id,
tracked in sync_state, with inserts that skip rows already copied, so a failed or repeated
run never duplicates or loses rows. The remote account only needs INSERT.

Local ids restart when the database is recreated, so every remote row is keyed by
(source_uid, id): source_uid is a random id stored in the database the first time it is
synced, and a recreated database gets a new one. A marker file outside the database records
the source and cursors of the last good run; if the database's cursors are behind it (a
backup was restored), the database gets a new source_uid, so rows written after the restore
cannot collide with rows the lost copy already sent.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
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
CREATE TABLE IF NOT EXISTS sync_source (
    uid TEXT NOT NULL,
    created_at TEXT NOT NULL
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
    """Returns the insert, led by source_uid, that skips rows the remote already has."""
    cols = ", ".join(("source_uid", *table.columns))
    marks = ", ".join(["%s"] * (len(table.columns) + 1))
    return (f"INSERT INTO {SCHEMA}.{table.name} ({cols}) VALUES ({marks}) "
            "ON CONFLICT DO NOTHING")


def local_exists(db: sqlite3.Connection, name: str) -> bool:
    """Returns True when the local database has the table."""
    return db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                      (name,)).fetchone() is not None


def source_uid(db: sqlite3.Connection) -> str:
    """Returns this database's sync source id, creating it on first use."""
    row = db.execute("SELECT uid FROM sync_source").fetchone()
    if row:
        return row[0]
    return new_source(db)


def new_source(db: sqlite3.Connection) -> str:
    """Gives this database a new sync source id and returns it."""
    uid = uuid.uuid4().hex
    now = datetime.now(UTC).isoformat(timespec="seconds")
    with db:
        db.execute("DELETE FROM sync_source")
        db.execute("INSERT INTO sync_source (uid, created_at) VALUES (?, ?)", (uid, now))
    return uid


def cursors(db: sqlite3.Connection) -> dict[str, int]:
    """Returns every table's copied-up-to id."""
    return {name: last for name, last in db.execute(
        "SELECT name, last_id FROM sync_state WHERE name NOT LIKE '\\_%' ESCAPE '\\'")}


def check_rollback(db: sqlite3.Connection, marker: Path | None) -> str:
    """Returns the source id to sync under, starting a new one if the database rolled back.

    The database rolled back when it has the marker's source id but a cursor behind the
    marker's: rows past that cursor were sent by a copy that no longer exists.
    """
    uid = source_uid(db)
    if marker is None or not marker.exists():
        return uid
    try:
        saved = json.loads(marker.read_text())
    except (OSError, ValueError):
        return uid
    if saved.get("source_uid") != uid:
        return uid
    mine = cursors(db)
    behind = [n for n, last in saved.get("cursors", {}).items() if mine.get(n, 0) < last]
    if not behind:
        return uid
    fresh = new_source(db)
    log.warning("sync.rolled_back", old_source=uid, new_source=fresh, tables=behind)
    return fresh


def write_marker(db: sqlite3.Connection, marker: Path | None, uid: str) -> None:
    """Records the source id and cursors of a successful run outside the database."""
    if marker is None:
        return
    tmp = marker.with_suffix(".tmp")
    tmp.write_text(json.dumps({"source_uid": uid, "cursors": cursors(db)}, sort_keys=True))
    tmp.replace(marker)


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


def copy_table(db: sqlite3.Connection, remote: Remote, table: SyncTable, source: str,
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
            values.append([source, *v])
        remote.executemany(sql, values)
        remote.commit()
        set_state(db, table.name, last_id=rows[-1]["id"])
        sent += len(rows)


def copy_status(db: sqlite3.Connection, remote: Remote, status_path: Path, source: str) -> int:
    """Copies the current status file once per change, keyed by its modification time."""
    if not status_path.exists():
        return 0
    stamp = int(status_path.stat().st_mtime)
    if stamp <= cursor(db, "status_log"):
        return 0
    recorded = datetime.fromtimestamp(stamp, UTC)
    remote.executemany(f"INSERT INTO {SCHEMA}.status_log (source_uid, recorded_at, status) "
                       "VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                       [(source, recorded, status_path.read_text().strip())])
    remote.commit()
    set_state(db, "status_log", last_id=stamp)
    return 1


def run_sync(db: sqlite3.Connection, remote: Remote, status_path: Path,
             wrap_json: Callable[[Any], Any] = lambda v: v,
             marker: Path | None = None) -> dict[str, int]:
    """Copies every table and the status, returning rows sent per table.

    marker is the file outside the database that detects a restored backup; see the module
    docstring.
    """
    db.row_factory = sqlite3.Row
    db.executescript(LOCAL_STATE)
    source = check_rollback(db, marker)
    sent = {t.name: copy_table(db, remote, t, source, wrap_json) for t in TABLES}
    sent["status_log"] = copy_status(db, remote, status_path, source)
    write_marker(db, marker, source)
    return sent


def record_failure(db: sqlite3.Connection, error: str) -> int:
    """Counts a failed run and returns how many runs in a row have failed."""
    db.executescript(LOCAL_STATE)
    return set_state(db, "_run", error=error)


def record_success(db: sqlite3.Connection) -> None:
    """Resets the failed-run count."""
    db.executescript(LOCAL_STATE)
    set_state(db, "_run")
