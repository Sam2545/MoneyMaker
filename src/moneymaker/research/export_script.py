"""Exports new rows of the research tables from the server database, as one gzipped SQLite file.

This file runs on the server under its system Python, sent over ssh as `python3 - DB REQUEST`,
so it uses only the standard library and imports nothing from moneymaker.

REQUEST is base64 JSON:
    {"append": {table: last_id, ...},      rows with id > last_id
     "since": {table: last_updated_at},     rows with updated_at >= the value (upserted)
     "whole": [table, ...],                 every row (small tables that change in place)
     "stats_only": false}                   true: only the stats, counted up to each last_id

Everything is read in one read transaction, so all tables come from the same moment. The file
gets a table _export with one JSON row: the time, and for each append table the server's row
count, lowest and highest id, which the mini uses to check its copy is complete. The gzipped
file is written to stdout.
"""
from __future__ import annotations

import base64
import gzip
import json
import os
import shutil
import sqlite3
import sys
import tempfile
from datetime import UTC, datetime

BATCH = 5000


def quote(name: str) -> str:
    """Returns name as a quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def export(src_path: str, request: dict, out_path: str) -> dict:
    """Writes the requested rows of src_path into a new database at out_path; returns the stats."""
    src = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=60)
    src.execute("PRAGMA busy_timeout = 60000")
    out = sqlite3.connect(out_path)
    stats_only = bool(request.get("stats_only"))
    meta: dict = {"exported_at": datetime.now(UTC).isoformat(), "append": {}, "missing": []}
    src.execute("BEGIN")
    try:
        schema = dict(src.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND sql IS NOT NULL"))
        indexes = src.execute(
            "SELECT tbl_name, sql FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL"
        ).fetchall()
        jobs: list[tuple[str, str, tuple]] = []
        for table, last_id in request.get("append", {}).items():
            if table not in schema:
                meta["missing"].append(table)
                continue
            # A stats-only check compares the ids the mini already holds, not rows written since.
            cap = int(last_id) if stats_only else None
            n, lo, hi = src.execute(
                f"SELECT COUNT(*), MIN(id), MAX(id) FROM {quote(table)} WHERE ? IS NULL OR id <= ?",
                (cap, cap)).fetchone()
            meta["append"][table] = {"count": n, "min_id": lo, "max_id": hi}
            jobs.append((table, "WHERE id > ? ORDER BY id", (int(last_id),)))
        for table, since in request.get("since", {}).items():
            if table not in schema:
                meta["missing"].append(table)
                continue
            jobs.append((table, "WHERE updated_at >= ?", (since or "",)))
        for table in request.get("whole", []):
            if table not in schema:
                meta["missing"].append(table)
                continue
            jobs.append((table, "", ()))
        meta["exported"] = {}
        for table, where, args in jobs:
            out.execute(schema[table])
            for tbl, sql in indexes:
                if tbl == table:
                    out.execute(sql)
            if stats_only:
                continue
            cols = [r[1] for r in src.execute(f"PRAGMA table_info({quote(table)})")]
            names = ", ".join(quote(c) for c in cols)
            insert = (f"INSERT INTO {quote(table)} ({names}) "
                      f"VALUES ({', '.join('?' for _ in cols)})")
            cur = src.execute(f"SELECT {names} FROM {quote(table)} {where}", args)
            count = 0
            while rows := cur.fetchmany(BATCH):
                out.executemany(insert, rows)
                count += len(rows)
            meta["exported"][table] = count
    finally:
        src.execute("COMMIT")
        src.close()
    out.execute("CREATE TABLE _export (meta TEXT NOT NULL)")
    out.execute("INSERT INTO _export VALUES (?)", (json.dumps(meta),))
    out.commit()
    out.close()
    return meta


def main(argv: list[str]) -> int:
    """Exports per argv (DB, base64 REQUEST) and writes the gzipped file to stdout."""
    if len(argv) != 3:
        sys.stderr.write("usage: export_script.py DB REQUEST\n")
        return 2
    request = json.loads(base64.b64decode(argv[2]))
    fd, tmp = tempfile.mkstemp(prefix="mm-research-", suffix=".db")
    os.close(fd)
    os.unlink(tmp)
    try:
        export(argv[1], request, tmp)
        with open(tmp, "rb") as f, gzip.GzipFile(fileobj=sys.stdout.buffer, mode="wb") as gz:
            shutil.copyfileobj(f, gz)
        sys.stdout.buffer.flush()
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
