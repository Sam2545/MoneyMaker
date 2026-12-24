"""Pulls the server's research tables into the mini's research database and checks the copy.

The mini keeps everything it pulls. Each pull asks the server (export_script.py, sent over ssh)
for the rows of every append table above the mini's highest id, the changed rows of the tables
that are updated in place, and the server's row count and id range per append table. The rows
are merged into RESEARCH_DB and the copy is checked: for every append table, the mini must hold
exactly as many rows in the server's id range as the server does. Rows the server deleted later
(pruning) stay on the mini, outside the range the server still reports, so the check holds
after pruning too. See docs/RESEARCH.md section 2.1.
"""
from __future__ import annotations

import base64
import gzip
import json
import shlex
import shutil
import sqlite3
import subprocess
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

EXPORT_SCRIPT = Path(__file__).with_name("export_script.py")

# Rows are only ever inserted, with autoincrement ids handed out under SQLite's write lock.
APPEND_TABLES = (
    "collector_sessions", "collector_session_ends", "pair_snapshots", "pair_ticks", "mark_pairs",
    "pair_marks",
    "episode_recordings", "opportunities", "episode_paths", "paper_trades",
    "paper_trades_shadow", "latency_probes", "monitor_heartbeats", "survival_fits",
    "survival_predictions", "trades",
)
# Rows change after insert and carry updated_at.
SINCE_TABLES = ("matches", "markets")
# Small tables whose rows change in place without a timestamp to follow.
WHOLE_TABLES = ("paper_settlements",)

PULLS_SCHEMA = """
CREATE TABLE IF NOT EXISTS research_pulls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,          -- running | ok | failed
    bytes INTEGER,
    rows TEXT,                     -- JSON: table -> rows received
    error TEXT
)
"""

Transport = Callable[[dict, Path], None]


class PullError(RuntimeError):
    """A pull that could not finish or whose copy failed the completeness check."""


@dataclass
class PullResult:
    """What one pull received and whether the copy checked out."""

    rows: dict[str, int] = field(default_factory=dict)
    bytes: int = 0
    mismatches: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        """Returns True when every append table's copy matched the server."""
        return not self.mismatches


def quote(name: str) -> str:
    """Returns name as a quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def open_db(path: Path) -> sqlite3.Connection:
    """Opens (creating if needed) the research database in WAL mode with the pull log table."""
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=60)
    db.execute("PRAGMA journal_mode = WAL")
    db.execute("PRAGMA busy_timeout = 60000")
    db.execute(PULLS_SCHEMA)
    db.commit()
    return db


def has_table(db: sqlite3.Connection, table: str, schema: str = "main") -> bool:
    """Returns True when schema holds a table named table."""
    return db.execute(f"SELECT 1 FROM {schema}.sqlite_master WHERE type = 'table' AND name = ?",
                      (table,)).fetchone() is not None


def columns(db: sqlite3.Connection, table: str, schema: str = "main") -> list[tuple[str, str]]:
    """Returns (name, declared type) of each column of schema.table."""
    return [(r[1], r[2]) for r in db.execute(f"PRAGMA {schema}.table_info({quote(table)})")]


def build_request(db: sqlite3.Connection, *, stats_only: bool = False) -> dict:
    """Returns the export request: each append table's highest local id, each updated table's
    newest local updated_at, and the tables pulled whole."""
    append = {}
    for t in APPEND_TABLES:
        append[t] = (db.execute(f"SELECT COALESCE(MAX(id), 0) FROM {quote(t)}").fetchone()[0]
                     if has_table(db, t) else 0)
    since = {}
    for t in SINCE_TABLES:
        newest = f"SELECT COALESCE(MAX(updated_at), '') FROM {quote(t)}"
        since[t] = db.execute(newest).fetchone()[0] if has_table(db, t) else ""
    return {"append": append, "since": since, "whole": list(WHOLE_TABLES),
            "stats_only": stats_only}


def ssh_transport(host: str, server_db: str, user: str = "moneymaker",
                  timeout_s: float = 1800) -> Transport:
    """Returns a transport that runs the export script on host over ssh as user and writes the
    gzipped result to a local path."""
    def run(request: dict, dest: Path) -> None:
        payload = base64.b64encode(json.dumps(request).encode()).decode()
        remote = (f"sudo -n -u {shlex.quote(user)} python3 - "
                  f"{shlex.quote(server_db)} {shlex.quote(payload)}")
        cmd = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", host, remote]
        with EXPORT_SCRIPT.open("rb") as script, dest.open("wb") as out:
            proc = subprocess.run(cmd, stdin=script, stdout=out, stderr=subprocess.PIPE,
                                  timeout=timeout_s, check=False)
        if proc.returncode != 0:
            err = proc.stderr.decode(errors="replace").strip()[-500:]
            raise PullError(f"export on {host} exited {proc.returncode}: {err}")
    return run


def local_transport(server_db: Path, python: str) -> Transport:
    """Returns a transport that runs the export script locally on server_db (tests, or a
    database copied by hand)."""
    def run(request: dict, dest: Path) -> None:
        payload = base64.b64encode(json.dumps(request).encode()).decode()
        with dest.open("wb") as out:
            proc = subprocess.run([python, str(EXPORT_SCRIPT), str(server_db), payload],
                                  stdout=out, stderr=subprocess.PIPE, check=False)
        if proc.returncode != 0:
            raise PullError(proc.stderr.decode(errors="replace").strip()[-500:])
    return run


def merge(db: sqlite3.Connection, export_path: Path) -> dict:
    """Merges the exported database into db and returns its _export metadata.

    New tables are created from the server's schema and its indexes; columns the server added
    are added here first. Append tables insert rows whose id is new; the others replace rows
    by primary key. Runs in one transaction.
    """
    db.execute("ATTACH DATABASE ? AS exp", (str(export_path),))
    try:
        meta = json.loads(db.execute("SELECT meta FROM exp._export").fetchone()[0])
        tables = [r[0] for r in db.execute(
            "SELECT name FROM exp.sqlite_master WHERE type = 'table' AND name <> '_export'")]
        db.execute("BEGIN")
        for table in tables:
            if not has_table(db, table):
                sql = db.execute("SELECT sql FROM exp.sqlite_master WHERE type = 'table' "
                                 "AND name = ?", (table,)).fetchone()[0]
                db.execute(sql)
            else:
                have = {c for c, _ in columns(db, table)}
                for col, decl in columns(db, table, "exp"):
                    if col not in have:
                        db.execute(f"ALTER TABLE {quote(table)} ADD COLUMN {quote(col)} {decl}")
            for (sql,) in db.execute("SELECT sql FROM exp.sqlite_master WHERE type = 'index' "
                                     "AND tbl_name = ? AND sql IS NOT NULL", (table,)).fetchall():
                db.execute(sql.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1)
                           .replace("CREATE UNIQUE INDEX", "CREATE UNIQUE INDEX IF NOT EXISTS", 1))
            names = ", ".join(quote(c) for c, _ in columns(db, table, "exp"))
            verb = "INSERT OR IGNORE" if table in APPEND_TABLES else "INSERT OR REPLACE"
            db.execute(f"{verb} INTO main.{quote(table)} ({names}) "
                       f"SELECT {names} FROM exp.{quote(table)}")
        db.execute("COMMIT")
    except Exception:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    finally:
        db.execute("DETACH DATABASE exp")
    return meta


def check_copy(db: sqlite3.Connection, server: dict[str, dict]) -> list[str]:
    """Returns one line per append table whose copy differs from the server's stats.

    The server reports its row count and id range; the mini must hold the same number of rows
    in that range, and must not hold ids above the server's highest (the server's ids going
    backwards means its database was replaced, and new rows would be silently skipped).
    """
    bad = []
    for table, s in server.items():
        if not has_table(db, table):
            if s["count"]:
                bad.append(f"{table}: missing here, server has {s['count']} rows")
            continue
        local_max = db.execute(f"SELECT MAX(id) FROM {quote(table)}").fetchone()[0]
        if s["max_id"] is not None and local_max is not None and local_max > s["max_id"]:
            bad.append(f"{table}: local max id {local_max} above server's {s['max_id']} "
                       "(server database replaced?)")
            continue
        if not s["count"]:
            continue
        n = db.execute(f"SELECT COUNT(*) FROM {quote(table)} WHERE id BETWEEN ? AND ?",
                       (s["min_id"], s["max_id"])).fetchone()[0]
        if n != s["count"]:
            bad.append(f"{table}: {n} rows in ids {s['min_id']}-{s['max_id']}, "
                       f"server has {s['count']}")
    return bad


def pull(db: sqlite3.Connection, transport: Transport, *, check_only: bool = False,
         now: Callable[[], datetime] = lambda: datetime.now(UTC)) -> PullResult:
    """Runs one pull (or, with check_only, only the completeness check) and logs it in
    research_pulls. Raises PullError when the export fails or the copy does not match."""
    started = now().isoformat()
    log_id = None
    if not check_only:
        log_id = db.execute("INSERT INTO research_pulls (started_at, status) VALUES (?, 'running')",
                            (started,)).lastrowid
        db.commit()
    result = PullResult()
    tmp = Path(tempfile.mkdtemp(prefix="mm-pull-"))
    try:
        gz_path, db_path = tmp / "export.db.gz", tmp / "export.db"
        transport(build_request(db, stats_only=check_only), gz_path)
        result.bytes = gz_path.stat().st_size
        with gzip.open(gz_path, "rb") as src, db_path.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        if check_only:
            exp = sqlite3.connect(db_path)
            meta = json.loads(exp.execute("SELECT meta FROM _export").fetchone()[0])
            exp.close()
        else:
            meta = merge(db, db_path)
        result.rows = meta.get("exported", {})
        result.missing = meta.get("missing", [])
        result.mismatches = check_copy(db, meta.get("append", {}))
        if result.mismatches:
            raise PullError("copy does not match the server: " + "; ".join(result.mismatches))
    except Exception as exc:
        if log_id is not None:
            db.execute("UPDATE research_pulls SET finished_at = ?, status = 'failed', bytes = ?, "
                       "rows = ?, error = ? WHERE id = ?",
                       (now().isoformat(), result.bytes, json.dumps(result.rows),
                        str(exc)[:1000], log_id))
            db.commit()
        if isinstance(exc, PullError):
            raise
        raise PullError(f"{type(exc).__name__}: {exc}") from exc
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    if log_id is not None:
        db.execute("UPDATE research_pulls SET finished_at = ?, status = 'ok', bytes = ?, rows = ? "
                   "WHERE id = ?", (now().isoformat(), result.bytes, json.dumps(result.rows),
                                    log_id))
        db.commit()
    return result


def failures_in_a_row(db: sqlite3.Connection) -> int:
    """Returns how many of the latest finished pulls failed, counting back to the last success."""
    n = 0
    for (status,) in db.execute("SELECT status FROM research_pulls WHERE status <> 'running' "
                                "ORDER BY id DESC"):
        if status != "failed":
            break
        n += 1
    return n


def summary_lines(db: sqlite3.Connection, result: PullResult) -> list[str]:
    """Returns the printed summary of a pull: rows received and held per table."""
    lines = [f"pulled {result.bytes / 1e6:.1f} MB compressed; copy matches the server"]
    width = max(len(t) for t in (*APPEND_TABLES, *SINCE_TABLES, *WHOLE_TABLES))
    for t in (*APPEND_TABLES, *SINCE_TABLES, *WHOLE_TABLES):
        held = (db.execute(f"SELECT COUNT(*) FROM {quote(t)}").fetchone()[0]
                if has_table(db, t) else 0)
        lines.append(f"  {t:<{width}}  +{result.rows.get(t, 0):>9,}  held {held:>11,}")
    if result.missing:
        lines.append("  not on the server: " + ", ".join(result.missing))
    return lines
