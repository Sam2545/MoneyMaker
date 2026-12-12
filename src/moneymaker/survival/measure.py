"""Measurements that gate the survival rollout: monitor overhead and recording storage."""

from __future__ import annotations

import sqlite3
import statistics
from datetime import datetime
from typing import Any

MAX_BOOK_US_P99 = 50.0
MAX_LOOP_LAG_MS_P99 = 1.0
MIN_MINUTES = 30
BENCH_METRICS = ("book_us_p50", "book_us_p95", "book_us_p99", "loop_lag_ms_p95",
                 "loop_lag_ms_p99")
RECORDING_TABLES = ("episode_ticks", "episode_recordings", "pair_snapshots")


def bench_summary(db: sqlite3.Connection, since: str) -> dict[str, Any]:
    """Compares monitor cost per minute with recording on and off since an ISO time.

    Each metric is the median over minutes of that minute's value. The engine passes when
    it has at least MIN_MINUTES of each and adds at most MAX_BOOK_US_P99 us to book handling
    p99 and MAX_LOOP_LAG_MS_P99 ms to loop lag p99.
    """
    db.row_factory = sqlite3.Row
    rows = db.execute("SELECT * FROM monitor_heartbeats WHERE at >= ? AND updates > 0",
                      (since,)).fetchall()
    groups: dict[str, dict[str, Any]] = {}
    for name, flag in (("on", 1), ("off", 0)):
        sel = [r for r in rows if r["survival_active"] == flag]
        g: dict[str, Any] = {"minutes": len(sel)}
        for m in BENCH_METRICS:
            vals = [r[m] for r in sel if r[m] is not None]
            g[m] = round(statistics.median(vals), 2) if vals else None
        sel_us = [r["survival_us_p99"] for r in sel if r["survival_us_p99"] is not None]
        g["survival_us_p99"] = round(statistics.median(sel_us), 2) if sel_us else None
        g["dropped"] = max((r["survival_dropped"] or 0 for r in sel), default=0)
        groups[name] = g
    on, off = groups["on"], groups["off"]
    delta = {m: None if on[m] is None or off[m] is None else round(on[m] - off[m], 2)
             for m in BENCH_METRICS}
    enough = on["minutes"] >= MIN_MINUTES and off["minutes"] >= MIN_MINUTES
    passed = (enough and delta["book_us_p99"] is not None
              and delta["book_us_p99"] <= MAX_BOOK_US_P99
              and delta["loop_lag_ms_p99"] is not None
              and delta["loop_lag_ms_p99"] <= MAX_LOOP_LAG_MS_P99)
    return {"on": on, "off": off, "delta": delta, "enough": enough, "passed": passed}


def render_bench(s: dict[str, Any]) -> str:
    """Returns the bench comparison as an aligned text table."""
    lines = [f"{'metric':<18}{'off':>10}{'on':>10}{'on - off':>10}"]
    for m in BENCH_METRICS:
        lines.append(f"{m:<18}{fmt(s['off'][m]):>10}{fmt(s['on'][m]):>10}"
                     f"{fmt(s['delta'][m]):>10}")
    lines.append(f"{'minutes':<18}{s['off']['minutes']:>10}{s['on']['minutes']:>10}")
    lines.append(f"recorder p99 per evaluation: {fmt(s['on']['survival_us_p99'])} us; "
                 f"ticks dropped: {s['on']['dropped']}")
    if not s["enough"]:
        verdict = f"not enough data (need {MIN_MINUTES} minutes each)"
    else:
        verdict = "PASS" if s["passed"] else "FAIL"
    lines.append(f"verdict: {verdict} (limits: book p99 +{MAX_BOOK_US_P99:g} us, "
                 f"loop lag p99 +{MAX_LOOP_LAG_MS_P99:g} ms)")
    return "\n".join(lines)


def fmt(v: float | None) -> str:
    """Returns v with two decimals, or - when missing."""
    return "-" if v is None else f"{v:.2f}"


def table_bytes(db: sqlite3.Connection) -> dict[str, int] | None:
    """Returns bytes on disk per table, its indexes included, or None without dbstat."""
    try:
        pages = db.execute("SELECT name, SUM(pgsize) FROM dbstat GROUP BY name").fetchall()
    except sqlite3.OperationalError:
        return None
    owner = {name: tbl for name, tbl in db.execute(
        "SELECT name, tbl_name FROM sqlite_master WHERE type IN ('table', 'index')")}
    out: dict[str, int] = {}
    for name, size in pages:
        table = owner.get(name, name)
        out[table] = out.get(table, 0) + int(size or 0)
    return out


def storage_summary(db: sqlite3.Connection, days: float = 30.0) -> dict[str, Any]:
    """Returns rows, bytes, the recorded span and a days-long projection per recording table."""
    sizes = table_bytes(db) or {}
    first, last = db.execute("SELECT MIN(received_at), MAX(received_at) FROM episode_ticks"
                             ).fetchone()
    span_days = 0.0
    if first and last:
        span_days = (datetime.fromisoformat(last) - datetime.fromisoformat(first)
                     ).total_seconds() / 86400
    tables = {}
    for t in RECORDING_TABLES:
        rows = db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        size = sizes.get(t)
        per_day = size / span_days if size is not None and span_days > 0 else None
        tables[t] = {"rows": rows, "bytes": size,
                     "bytes_per_row": round(size / rows, 1) if size and rows else None,
                     "projected_bytes": None if per_day is None else int(per_day * days)}
    return {"span_days": round(span_days, 3), "days": days, "dbstat": bool(sizes),
            "tables": tables}


def render_storage(s: dict[str, Any]) -> str:
    """Returns the storage summary as text."""
    lines = [f"recorded span: {s['span_days']} days"
             + ("" if s["dbstat"] else " (this SQLite has no dbstat; bytes unavailable)")]
    projected = f"MB in {s['days']:g} d"
    lines.append(f"{'table':<20}{'rows':>12}{'MB':>10}{'B/row':>10}{projected:>14}")
    for t, v in s["tables"].items():
        mb = "-" if v["bytes"] is None else f"{v['bytes'] / 1e6:.2f}"
        proj = "-" if v["projected_bytes"] is None else f"{v['projected_bytes'] / 1e6:.1f}"
        bpr = "-" if v["bytes_per_row"] is None else f"{v['bytes_per_row']:.0f}"
        lines.append(f"{t:<20}{v['rows']:>12}{mb:>10}{bpr:>10}{proj:>14}")
    return "\n".join(lines)
