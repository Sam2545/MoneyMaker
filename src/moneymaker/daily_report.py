"""Builds the once-a-day paper trading summary sent to the phone.

It covers the trades made in the 24 hours before `end`: what those that have settled actually
made and how many are still pending, what was locked against what was expected, results per
capital class, why trades were refused, the health of the feeds and the latency probe, and a
few suggestions when a rule or a fault stands out.
"""

from __future__ import annotations

import json
import re
import sqlite3
import statistics
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from moneymaker.execution.settlement import (
    FEED_BEHIND_REASON,
    HORIZON_ORDER,
    STALE_BOOK_REASON,
    is_stale_refusal,
)

WINDOW = timedelta(hours=24)
PROBES_EXPECTED = 24
LOG_DIR = Path("data/logs")
VENUE_LABELS = {"kalshi": "Kalshi", "pm": "PM", "polymarket_us": "PM"}

# (category, pattern) in match order; the first match names a refusal's reason.
REFUSAL_KINDS = (
    ("stale book", STALE_BOOK_REASON),
    ("feed behind", FEED_BEHIND_REASON),
    ("per-market trade cap", re.compile(r"already traded \d+ times")),
    ("per-market $ cap", re.compile(r"market cap is full")),
    ("30/60 s rule", re.compile(r"traded less than \d+ s ago")),
    ("budget", re.compile(r"budget is full")),
    ("edge < 1¢", re.compile(r"^edge .* is below")),
    ("long-dated", re.compile(r"trades are not taken")),
    ("sized to 0", re.compile(r"sized to 0")),
)
# Refusal kinds whose edges were likely never real, left out of the expected total.
UNCOUNTED = ("stale book", "feed behind")
# Refusal kinds a raised limit would let through, and so worth a suggestion.
TUNABLE = ("per-market trade cap", "per-market $ cap", "30/60 s rule", "budget")
LOG_LINE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) .*?(monitor\.feed_stale|"
                      r"monitor\.feed_resumed|monitor\.session|kalshi\.ws_error)\b(.*)$")


def refusal_kind(reason: str | None) -> str:
    """Returns the category a refusal reason falls under, or "other"."""
    for name, pattern in REFUSAL_KINDS:
        if reason and pattern.search(reason):
            return name
    return "other"


@dataclass
class FeedDrop:
    """A stretch with no book updates from one venue."""

    venue: str
    start: datetime
    end: datetime | None

    def seconds(self, until: datetime) -> float:
        """Returns how long the drop lasted, up to until when it never ended."""
        return ((self.end or until) - self.start).total_seconds()


@dataclass
class Health:
    """Feed drops and venue errors read from the monitor logs for the window."""

    drops: list[FeedDrop] = field(default_factory=list)
    ws_errors: int = 0


def read_health(log_dir: Path, start: datetime, end: datetime) -> Health:
    """Returns feed drops and Kalshi socket errors logged between start and end.

    A drop still open when the monitor starts a new session ended with the old session: the
    silence was the shutdown, not the venue.

    Monitor logs are stamped in naive local time; each stamp is read as this machine's local
    time.
    """
    health, open_drops = Health(), {}
    day = start.astimezone().date()
    while day <= end.astimezone().date():
        path = log_dir / f"monitor-{day.isoformat()}.log"
        day += timedelta(days=1)
        if not path.exists():
            continue
        with path.open(errors="replace") as f:
            for line in f:
                m = LOG_LINE.match(line)
                if not m:
                    continue
                at = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").astimezone()
                if not start <= at < end:
                    continue
                event, rest = m.group(2), m.group(3)
                venue_m = re.search(r"venue=(\w+)", rest)
                venue = venue_m.group(1) if venue_m else "?"
                if event == "kalshi.ws_error":
                    health.ws_errors += 1
                elif event == "monitor.session":
                    for drop in open_drops.values():
                        drop.end = drop.start
                        health.drops.append(drop)
                    open_drops.clear()
                elif event == "monitor.feed_stale":
                    silent = re.search(r"silent_s=([\d.]+)", rest)
                    began = at - timedelta(seconds=float(silent.group(1)) if silent else 0)
                    open_drops.setdefault(venue, FeedDrop(venue, began, None))
                elif venue in open_drops:
                    drop = open_drops.pop(venue)
                    drop.end = at
                    health.drops.append(drop)
    health.drops.extend(open_drops.values())
    health.drops.sort(key=lambda d: d.start)
    return health


def query(db: sqlite3.Connection, sql: str, args: tuple = ()) -> list[tuple]:
    """Returns the rows of sql, or none when a table it reads does not exist yet."""
    try:
        return db.execute(sql, args).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return []
        raise


def money(x: float) -> str:
    """Formats dollars with a sign, e.g. +$4.64 or -$3.59."""
    return f"{'-' if x < -0.005 else '+'}${abs(x):,.2f}"


def ts(at: datetime) -> str:
    """Returns the ISO form trade tables use for comparisons."""
    return at.isoformat(timespec="milliseconds")


def open_read_only(path: Path | str) -> sqlite3.Connection:
    """Opens the database read-only, so the report never writes or takes a write lock that the
    monitor would wait on."""
    db = sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro", uri=True, timeout=5)
    db.execute("PRAGMA query_only = ON")
    return db


def build(db: sqlite3.Connection, end: datetime, *, log_dir: Path = LOG_DIR,
          blocked_series: tuple[str, ...] = ()) -> tuple[str, str]:
    """Returns the notification title and body for the 24 hours before end (aware UTC).

    It only reads: tables that do not exist yet count as empty.
    """
    start = end - WINDOW
    lo, hi = ts(start), ts(end)
    trades = query(db, "SELECT kalshi_id, status, reason, expected_net, locked_net, "
                   "realized_loss, unhedged, detail, started_at FROM paper_trades "
                   "WHERE started_at >= ? AND started_at < ?", (lo, hi))
    settled = query(db, "SELECT t.kalshi_id, t.status, t.detail, s.settled_net, s.payout "
                    "FROM paper_settlements s JOIN paper_trades t ON t.id = s.trade_id "
                    "WHERE t.started_at >= ? AND t.started_at < ?", (lo, hi))
    health = read_health(log_dir, start, end)

    def horizon(detail: str) -> str:
        return json.loads(detail).get("plan", {}).get("horizon") or "unclassed"

    # Trades made in the window that have settled since.
    s_net = sum(r[3] for r in settled)
    broken = [r for r in settled if r[1] == "hedged" and r[4] == 0]
    # Trades made in the window.
    done = [r for r in trades if r[1] != "refused"]
    refused = [r for r in trades if r[1] == "refused"]
    net = sum(r[4] - r[5] for r in done)
    expected = sum(r[3] for r in done)
    capture = net / expected if expected > 0 else None
    unwinds = [r for r in done if r[5] > 0]

    title = (f"MoneyMaker daily · {end.astimezone():%b %d}: settled {money(s_net)}"
             if settled else f"MoneyMaker daily · {end.astimezone():%b %d}: nothing settled")
    out = [f"{start.astimezone():%b %d %-I:%M%p} → {end.astimezone():%b %d %-I:%M%p %Z}", ""]

    pending = sum(1 for r in trades if r[1] != "refused") - len(settled)
    wait = f" · {pending} pending" if pending > 0 else ""
    out.append(f"SETTLED {money(s_net)} on {len(settled)} trades{wait} · "
               f"{len(broken)} broken hedges")
    cap = f" → {capture:.0%} captured" if capture is not None else ""
    out.append(f"Locked {money(net)} on {len(done)} trades · expected ${expected:,.2f}{cap}")
    first = query(db, "SELECT MIN(started_at) FROM paper_trades")
    if first and first[0][0]:
        all_net = query(db, "SELECT COALESCE(SUM(settled_net), 0) FROM paper_settlements")
        line = (f"All-time settled {money(all_net[0][0] if all_net else 0.0)} since "
                f"{datetime.fromisoformat(first[0][0]):%b %d}")
        if blocked_series:
            pattern = " AND ".join("t.kalshi_id NOT LIKE ?" for _ in blocked_series)
            row = query(db, "SELECT COALESCE(SUM(s.settled_net), 0) FROM paper_settlements s "
                        f"JOIN paper_trades t ON t.id = s.trade_id WHERE {pattern}",
                        tuple(f"{s}-%" for s in blocked_series))
            if row:
                line += f" (without blocked series {money(row[0][0])})"
        out.append(line)

    out += ["", "BY CLASS"]
    classes: dict[str, dict] = {}
    for r in done:
        c = classes.setdefault(horizon(r[7]), {"traded": 0, "net": 0.0, "settled": 0.0, "n": 0})
        c["traded"] += 1
        c["net"] += r[4] - r[5]
    for r in settled:
        c = classes.setdefault(horizon(r[2]), {"traded": 0, "net": 0.0, "settled": 0.0, "n": 0})
        c["settled"] += r[3]
        c["n"] += 1
    order = {h: i for i, h in enumerate(HORIZON_ORDER)}
    for name, c in sorted(classes.items(), key=lambda kv: order.get(kv[0], 99)):
        out.append(f" {name}: {c['traded']} traded · net {money(c['net'])} · "
                   f"settled {money(c['settled'])} on {c['n']}")
    if not classes:
        out.append(" no trades")

    kinds: dict[str, list] = {}
    for r in refused:
        kinds.setdefault(refusal_kind(r[2]), []).append(r)
    counted = sum(r[3] for r in refused if not is_stale_refusal(r[2]))
    out += ["", f"REFUSED {len(refused)} · ${counted:,.2f} expected"]
    ranked = sorted(kinds.items(), key=lambda kv: -sum(r[3] for r in kv[1]))
    for i, (name, rows) in enumerate(ranked):
        total = sum(r[3] for r in rows)
        note = " (not counted)" if name in UNCOUNTED else ""
        top = ""
        if i == 0 and len(rows) >= 5:
            market, n = Counter(r[0] for r in rows).most_common(1)[0]
            top = f" ← {market} ({n}x)"
        out.append(f" {name}: {len(rows)} · ${total:,.2f}{note}{top}")

    out += ["", "HEALTH"]
    long_drops = [d for d in health.drops if d.seconds(end) >= 60]
    if long_drops:
        for d in long_drops[:3]:
            until = f"{d.end.astimezone():%H:%M}" if d.end else "unresolved"
            out.append(f"⚠️ {VENUE_LABELS.get(d.venue, d.venue)} feed down "
                       f"{d.start.astimezone():%H:%M}-{until} ({d.seconds(end) / 60:.0f} min)")
    short = len(health.drops) - len(long_drops)
    out.append(f"Feed gaps under 1 min: {short} · Kalshi socket errors: {health.ws_errors}")
    probe_parts = []
    probes = query(db, "SELECT venue, median_ms FROM latency_probes WHERE at >= ? AND at < ?",
                   (lo, hi))
    for venue in ("polymarket_us", "kalshi"):
        meds = [m for v, m in probes if v == venue]
        med = f"{statistics.median(meds):.0f} ms" if meds else "no data"
        probe_parts.append(f"{VENUE_LABELS[venue]} {med} ({len(meds)}/{PROBES_EXPECTED})")
    out.append("Latency " + " · ".join(probe_parts))
    loss = sum(r[5] for r in done)
    max_unhedged = max((r[6] for r in done), default=0.0)
    out.append(f"Unwinds {len(unwinds)} (-${loss:,.2f}) · max unhedged ${max_unhedged:,.2f}")
    sessions = query(db, "SELECT session_uid FROM monitor_heartbeats GROUP BY session_uid "
                     "HAVING MIN(at) >= ? AND MIN(at) < ?", (lo, hi))
    out.append(f"Monitor restarts: {len(sessions)}")

    tips = suggestions(kinds, capture, len(done), broken, probes, health, end, refused)
    if tips:
        out += ["", *tips]
    return title, "\n".join(out)


def suggestions(kinds: dict[str, list], capture: float | None, traded: int, broken: list,
                probes: list, health: Health, end: datetime, refused: list) -> list[str]:
    """Returns up to three lines pointing at a limit that bound often or a fault to check."""
    tips = []
    if broken:
        series = sorted({r[0].split("-", 1)[0] for r in broken})
        tips.append(f"⚠️ {len(broken)} hedges paid nothing ({', '.join(series)}) → check the "
                    f"pair rules for those series")
    if traded == 0 and not refused:
        tips.append("⚠️ No paper trades or refusals in 24h → is the monitor trading?")
    drops = [d for d in health.drops if d.seconds(end) >= 60]
    for name in TUNABLE:
        rows = kinds.get(name, [])
        total = sum(r[3] for r in rows)
        if len(rows) < 10 or total < 2:
            continue
        market, n = Counter(r[0] for r in rows).most_common(1)[0]
        where = f", mostly {market}" if n * 2 >= len(rows) else ""
        during = sum(1 for r in rows if any(
            d.start <= datetime.fromisoformat(r[8]) <= (d.end or end) for d in drops))
        doubt = f" (but {during} were during a feed drop)" if during else ""
        tips.append(f"💡 {name} blocked {len(rows)} trades (${total:,.2f}{where}) → consider "
                    f"raising{doubt}")
    if capture is not None and traded >= 5 and capture < 0.7:
        tips.append(f"💡 Captured only {capture:.0%} of expected → slippage from delay; check "
                    f"latency and book depth")
    stale = kinds.get("stale book", [])
    if len(stale) >= 10:
        tips.append(f"⚠️ {len(stale)} trades blocked by stale books → feed reliability")
    short = [f"{VENUE_LABELS[v]} {n}/{PROBES_EXPECTED}" for v in ("polymarket_us", "kalshi")
             if (n := sum(1 for pv, _ in probes if pv == v)) < PROBES_EXPECTED - 4]
    if short:
        tips.append(f"⚠️ Latency probe ran only {', '.join(short)} → check "
                    f"data/logs/latency-probe-*.log")
    return tips[:3]
