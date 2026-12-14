"""Measurements that gate the survival rollout: monitor overhead and recording storage."""

from __future__ import annotations

import sqlite3
import statistics
from datetime import datetime
from typing import Any

MAX_BOOK_US_P99 = 50.0
MAX_LOOP_LAG_MS_P99 = 1.0
MAX_FEED_LAG_MS_P95 = 5.0
MAX_LONG_RATIO = 1.2
LONG_S = 0.35
MIN_MINUTES = 30
BENCH_METRICS = ("book_us_p50", "book_us_p95", "book_us_p99", "loop_lag_ms_p95",
                 "loop_lag_ms_p99", "k_lag_ms_p50", "k_lag_ms_p95", "pm_lag_ms_p50",
                 "pm_lag_ms_p95", "listen_ms", "gc_ms")
FEED_LAGS = ("k_lag_ms_p95", "pm_lag_ms_p95")
LONG_SQL = (
    "SELECT record_status <> 'not_recorded', COUNT(*), SUM(duration_s >= ?) "
    "FROM opportunities WHERE horizon = '15min' AND started_at >= ? GROUP BY 1"
)
RECORDING_TABLES = {"pair_ticks": "received_at", "episode_ticks": "received_at",
                    "episode_recordings": "started_at", "pair_snapshots": "seen_at",
                    "episode_paths": "started_at"}


def bench_summary(db: sqlite3.Connection, since: str) -> dict[str, Any]:
    """Compares monitor cost per minute with recording on and off since an ISO time.

    Each metric is the median over minutes of that minute's value. The engine passes when
    it has at least MIN_MINUTES of each and adds at most MAX_BOOK_US_P99 us to book handling
    p99 and MAX_LOOP_LAG_MS_P99 ms to loop lag p99, MAX_FEED_LAG_MS_P95 ms to either venue's
    feed lag p95, and the share of 15-minute episodes lasting LONG_S or more with recording on
    is at most MAX_LONG_RATIO times the share with it off. Feed lag and episode length are
    what recording distorted before: a slower loop reads its sockets late, and episodes look
    longer than they were.
    """
    db.row_factory = sqlite3.Row
    rows = db.execute("SELECT * FROM monitor_heartbeats WHERE at >= ? AND updates > 0",
                      (since,)).fetchall()
    have = set(rows[0].keys()) if rows else set()
    groups: dict[str, dict[str, Any]] = {}
    for name, flag in (("on", 1), ("off", 0)):
        sel = [r for r in rows if r["survival_active"] == flag]
        g: dict[str, Any] = {"minutes": len(sel)}
        for m in BENCH_METRICS:
            vals = [r[m] for r in sel if m in have and r[m] is not None]
            g[m] = round(statistics.median(vals), 2) if vals else None
        sel_us = [r["survival_us_p99"] for r in sel if r["survival_us_p99"] is not None]
        g["survival_us_p99"] = round(statistics.median(sel_us), 2) if sel_us else None
        g["dropped"] = max((r["survival_dropped"] or 0 for r in sel), default=0)
        g["episodes"], g["long_share"] = 0, None
        groups[name] = g
    for on_flag, n, long in db.execute(LONG_SQL, (LONG_S, since)):
        g = groups["on" if on_flag else "off"]
        g["episodes"], g["long_share"] = n, round(long / n, 4) if n else None
    on, off = groups["on"], groups["off"]
    delta = {m: None if on[m] is None or off[m] is None else round(on[m] - off[m], 2)
             for m in BENCH_METRICS}
    enough = on["minutes"] >= MIN_MINUTES and off["minutes"] >= MIN_MINUTES
    ratio = (None if not on["long_share"] or not off["long_share"]
             else round(on["long_share"] / off["long_share"], 2))
    checks = {
        "book_us_p99": within(delta["book_us_p99"], MAX_BOOK_US_P99),
        "loop_lag_ms_p99": within(delta["loop_lag_ms_p99"], MAX_LOOP_LAG_MS_P99),
        **{m: within(delta[m], MAX_FEED_LAG_MS_P95) for m in FEED_LAGS},
        "long_ratio": within(ratio, MAX_LONG_RATIO),
    }
    passed = enough and all(checks.values())
    return {"on": on, "off": off, "delta": delta, "long_ratio": ratio, "checks": checks,
            "enough": enough, "passed": passed}


def within(value: float | None, limit: float) -> bool:
    """Returns True when value is known and at most limit."""
    return value is not None and value <= limit


def render_bench(s: dict[str, Any]) -> str:
    """Returns the bench comparison as an aligned text table."""
    lines = [f"{'metric':<18}{'off':>10}{'on':>10}{'on - off':>10}"]
    for m in BENCH_METRICS:
        lines.append(f"{m:<18}{fmt(s['off'][m]):>10}{fmt(s['on'][m]):>10}"
                     f"{fmt(s['delta'][m]):>10}")
    lines.append(f"{'minutes':<18}{s['off']['minutes']:>10}{s['on']['minutes']:>10}")
    lines.append(f"recorder p99 per evaluation: {fmt(s['on']['survival_us_p99'])} us; "
                 f"ticks dropped: {s['on']['dropped']}")
    lines.append(f"15-min episodes lasting {LONG_S:g}s+: off {pct(s['off']['long_share'])} "
                 f"of {s['off']['episodes']}, on {pct(s['on']['long_share'])} of "
                 f"{s['on']['episodes']} (ratio {fmt(s['long_ratio'])})")
    if not s["enough"]:
        verdict = f"not enough data (need {MIN_MINUTES} minutes each)"
    else:
        failed = [k for k, ok in s["checks"].items() if not ok]
        verdict = "PASS" if s["passed"] else "FAIL: " + ", ".join(failed)
    lines.append(f"verdict: {verdict} (limits: book p99 +{MAX_BOOK_US_P99:g} us, "
                 f"loop lag p99 +{MAX_LOOP_LAG_MS_P99:g} ms, feed lag p95 "
                 f"+{MAX_FEED_LAG_MS_P95:g} ms, long-episode ratio {MAX_LONG_RATIO:g})")
    return "\n".join(lines)


def pct(v: float | None) -> str:
    """Returns a share as a percentage, or - when missing."""
    return "-" if v is None else f"{v:.1%}"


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
    """Returns rows, bytes, the recorded span and a days-long projection per recording table.

    Each table is projected over its own span, so a table that replaced another one is not
    diluted by the older table's history.
    """
    sizes = table_bytes(db) or {}
    tables = {}
    for t, column in RECORDING_TABLES.items():
        rows, first, last = db.execute(
            f"SELECT COUNT(*), MIN({column}), MAX({column}) FROM {t}").fetchone()
        span = 0.0
        if first and last:
            span = (datetime.fromisoformat(last) - datetime.fromisoformat(first)
                    ).total_seconds() / 86400
        size = sizes.get(t)
        per_day = size / span if size is not None and span > 0 else None
        tables[t] = {"rows": rows, "bytes": size, "span_days": round(span, 3),
                     "bytes_per_row": round(size / rows, 1) if size and rows else None,
                     "projected_bytes": None if per_day is None else int(per_day * days)}
    return {"days": days, "dbstat": bool(sizes), "tables": tables}


def render_storage(s: dict[str, Any]) -> str:
    """Returns the storage summary as text."""
    lines = [] if s["dbstat"] else ["(this SQLite has no dbstat; bytes unavailable)"]
    projected = f"MB in {s['days']:g} d"
    lines.append(f"{'table':<20}{'rows':>12}{'MB':>10}{'B/row':>10}{'days':>8}{projected:>14}")
    for t, v in s["tables"].items():
        mb = "-" if v["bytes"] is None else f"{v['bytes'] / 1e6:.2f}"
        proj = "-" if v["projected_bytes"] is None else f"{v['projected_bytes'] / 1e6:.1f}"
        bpr = "-" if v["bytes_per_row"] is None else f"{v['bytes_per_row']:.0f}"
        lines.append(f"{t:<20}{v['rows']:>12}{mb:>10}{bpr:>10}{v['span_days']:>8.2f}{proj:>14}")
    return "\n".join(lines)
