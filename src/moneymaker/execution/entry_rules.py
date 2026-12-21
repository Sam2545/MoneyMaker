"""Which entry rule each paper trader ran under, read from the monitor sessions' settings.

Each monitor session stores its settings in collector_sessions. Consecutive sessions with the
same rule make one period, and a trade belongs to the period it started in, so results can be
told apart by the rule that made them. Sessions from before the shadow trader's age was stored
get that age inferred from the youngest signal its trades acted on, marked "inferred".
"""

from __future__ import annotations

import json
import math
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from moneymaker.execution.settlement import HELD_STATUSES

PACIFIC = ZoneInfo("America/Los_Angeles")
TABLES = {"main": "paper_trades", "shadow": "paper_trades_shadow"}
UNRECORDED = "unrecorded"


def rule_text(early: float, late: float | None = 0.0, late_window_s: float | None = 300.0) -> str:
    """Returns an entry rule as text: "0.15 s", or "0.04 s, 0.15 s in last 5 min"."""
    if late and late > 0:
        return f"{early:g} s, {late:g} s in last {(late_window_s or 300.0) / 60:g} min"
    return f"{early:g} s"


def pt(at: datetime | str, fmt: str = "%b %d %-I:%M %p") -> str:
    """Returns a time (aware datetime or stored ISO text) in Pacific time, e.g. Dec 21 10:16 AM."""
    if isinstance(at, str):
        at = datetime.fromisoformat(at)
    return at.astimezone(PACIFIC).strftime(fmt)


@dataclass(frozen=True)
class Period:
    """A stretch over which one trader ran one entry rule; end None means it still runs."""

    trader: str
    rule: str
    start: str
    end: str | None

    def span(self) -> str:
        """Returns the period's dates in Pacific time."""
        return f"{pt(self.start)} → {pt(self.end) if self.end else 'now'} PT"


def session_rule(config: dict, trader: str) -> str | None:
    """Returns the rule a session's settings give trader, None when it did not trade, or
    UNRECORDED for a shadow age the session did not store."""
    if config.get("auto_trading") not in ("paper", "dry-run", "live"):
        return None
    if trader == "main":
        early = config.get("paper_min_signal_age_s")
        if early is None:
            return UNRECORDED
        return rule_text(float(early), config.get("paper_late_min_signal_age_s"),
                         config.get("paper_late_window_s"))
    if "paper_shadow_min_signal_age_s" not in config:
        return UNRECORDED
    age = config["paper_shadow_min_signal_age_s"] or 0
    return rule_text(float(age)) if age > 0 else None


def _rows(db: sqlite3.Connection, sql: str, args: tuple = ()) -> list[tuple]:
    try:
        return db.execute(sql, args).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return []
        raise


def _inferred(db: sqlite3.Connection, table: str, start: str, end: str | None) -> str | None:
    """Returns the rule a trader's own rows between start and end point to, or None without
    rows: the youngest signal it acted on, rounded down to 0.01 s."""
    row = _rows(db, f"SELECT MIN(json_extract(detail, '$.plan.signal_age_s')) FROM {table} "
                "WHERE started_at >= ? AND (? IS NULL OR started_at < ?)", (start, end, end))
    youngest = row[0][0] if row else None
    if youngest is None:
        return None
    return f"{math.floor(youngest * 100 + 1e-6) / 100:g} s (inferred)"


def periods(db: sqlite3.Connection, trader: str) -> list[Period]:
    """Returns trader's periods, oldest first, from the stored sessions' settings.

    A run of sessions that did not store trader's rule becomes one period with the rule its
    trades point to, starting at the first of those sessions that has a trade.
    """
    sessions = [(at, json.loads(cfg or "{}")) for at, cfg in _rows(
        db, "SELECT started_at, config FROM collector_sessions ORDER BY started_at")]
    table = TABLES[trader]
    spans: list[tuple[str, str | None, str | None]] = []   # start, end, rule
    for i, (start, config) in enumerate(sessions):
        end = sessions[i + 1][0] if i + 1 < len(sessions) else None
        spans.append((start, end, session_rule(config, trader)))
    resolved: list[tuple[str, str | None, str | None]] = []
    i = 0
    while i < len(spans):
        if spans[i][2] != UNRECORDED:
            resolved.append(spans[i])
            i += 1
            continue
        j = i
        while j < len(spans) and spans[j][2] == UNRECORDED:
            j += 1
        run = spans[i:j]
        end = run[-1][1]
        traded = [s for s, e, _ in run if _inferred(db, table, s, e) is not None]
        if traded:
            resolved.append((traded[0], end, _inferred(db, table, traded[0], end)))
        i = j
    out: list[Period] = []
    for start, end, rule in resolved:
        if rule is None:
            continue
        if out and out[-1].rule == rule and out[-1].end == start:
            out[-1] = Period(trader, rule, out[-1].start, end)
        else:
            out.append(Period(trader, rule, start, end))
    return out


def periods_until(db: sqlite3.Connection, trader: str, at: str) -> list[Period]:
    """Returns trader's periods that had started by at (stored ISO time), the one running
    then left open."""
    out = [p for p in periods(db, trader) if p.start < at]
    if out and out[-1].end is not None and out[-1].end > at:
        out[-1] = Period(trader, out[-1].rule, out[-1].start, None)
    return out


def current_rule(db: sqlite3.Connection, trader: str, at: str | None = None) -> str | None:
    """Returns trader's rule at at (default: in the newest session), or None when it is off."""
    ps = periods(db, trader) if at is None else periods_until(db, trader, at)
    return ps[-1].rule if ps and ps[-1].end is None else None


@dataclass
class Results:
    """One trader's results over a span: trades that went out (not refused), locked net, and
    for the main trader what has settled and what is still waiting to."""

    traded: int = 0
    locked: float = 0.0
    expected: float = 0.0
    one_sided: int = 0
    settled: int = 0
    settled_net: float = 0.0
    pending: int = 0


def results(db: sqlite3.Connection, trader: str, start: str, end: str | None) -> Results:
    """Returns trader's results for trades started in [start, end)."""
    table = TABLES[trader]
    r = Results()
    for _status, locked, loss, expected in _rows(
            db, f"SELECT status, locked_net, realized_loss, expected_net FROM {table} "
            "WHERE started_at >= ? AND (? IS NULL OR started_at < ?) AND status != 'refused'",
            (start, end, end)):
        r.traded += 1
        r.locked += locked - loss
        r.expected += expected
        r.one_sided += loss > 0
    if trader == "main":
        marks = ",".join("?" * len(HELD_STATUSES))
        row = _rows(db, "SELECT COUNT(s.trade_id), COALESCE(SUM(s.settled_net), 0), "
                    "COUNT(*) - COUNT(s.trade_id) FROM paper_trades t LEFT JOIN "
                    "paper_settlements s ON s.trade_id = t.id WHERE t.started_at >= ? AND "
                    f"(? IS NULL OR t.started_at < ?) AND t.status IN ({marks})",
                    (start, end, end, *HELD_STATUSES))
        if row:
            r.settled, r.settled_net, r.pending = row[0][0], row[0][1], row[0][2]
    return r
