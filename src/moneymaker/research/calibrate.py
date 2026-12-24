"""Calibrates the replay's and paper's PM fill on the live trader's own attempts.

Paper and the replay fill the PM leg against the book as it stood (on PM's clock) when the
order arrived. Live fills far less: in Dec 22-24, 4.6% of the live attempts the tape covers
filled, while the replay of the same attempts at their own timing filled 29%. Faster traders
take a stale PM quote before our order reaches it, inside one of PM's ~100 ms feed batches.

The model for that is one number, the PM fill delay: the order meets the book that much after
it arrived. Each live buy with a book time (the venue's execution stamp) and a taped episode is
replayed at every delay on a grid, with its own send-to-book time, planned size and limit
rules. Counts are kept separately for entries mid-window and in the last 3 minutes (where stale
quotes linger and fills are common). The chosen delay is the smallest whose predicted fills the
live fills cannot reject in either stratum: |predicted - live| within Z (90%, Poisson) of the
square root of predicted. Past the point where the phantom fills are gone the curve is flat and
only noise tells delays apart, so the least squared difference would wander to the grid's end;
it is the fallback when no delay passes. It needs MIN_ATTEMPTS compared attempts and MIN_FILLS
live fills; otherwise no delay is chosen.

The replay (replay, research-search, research-stress) uses the newest chosen delay by default;
paper uses PAPER_PM_FILL_DELAY_MS in its PM clock check, set by hand from this.
"""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from moneymaker.research.check import find_episode
from moneymaker.research.replay import EdgeCache, ExecParams, Timing, simulate
from moneymaker.research.runs import LATE_S
from moneymaker.research.tape import Episode, load_episodes, ts

DELAYS_MS = tuple(range(0, 201, 10))
MIN_ATTEMPTS = 50
MIN_FILLS = 5
Z = 1.645
DEFAULT_K_S = 0.019
STRATA = ("mid", "late")

SCHEMA = """
CREATE TABLE IF NOT EXISTS calibration_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    window_since TEXT NOT NULL, window_until TEXT NOT NULL,
    attempts INTEGER NOT NULL,      -- live buys read
    compared INTEGER NOT NULL,      -- of them, replayed on the tape
    live_fills INTEGER NOT NULL,    -- compared attempts whose PM leg filled live
    delay_ms REAL,                  -- chosen PM fill delay; NULL: not enough data
    verdict TEXT,
    curve TEXT,                     -- JSON: [{delay_ms, mid: {...}, late: {...}}]
    skipped TEXT                    -- JSON: reason -> attempts not compared
);
"""


@dataclass(frozen=True)
class Attempt:
    """One live first-leg buy: when it was decided, its pair, size, fill and send-to-book ms."""

    started_at: str
    kalshi_id: str
    pm_id: str
    planned: float
    filled: bool
    book_ms: float | None
    k_s: float | None = None


def attempt_from_row(started_at: str, kalshi_id: str, pm_id: str, planned: float,
                     detail: str) -> Attempt:
    """Returns the attempt a journal row records."""
    d = json.loads(detail or "{}")
    t = d.get("timings", {})
    k = (t["leg2_0_ack"] - t["leg2_0_send"]) / 1000 if "leg2_0_ack" in t else None
    filled = float((d.get("leg1") or {}).get("contracts") or 0) > 0
    return Attempt(started_at, kalshi_id, pm_id, planned, filled, t.get("leg1_book"), k)


def live_attempts(db: sqlite3.Connection, since: str, until: str) -> list[Attempt]:
    """Returns the live trades table's attempts in [since, until): every trade that sent a first
    leg (not refused), oldest first. Empty when the table is missing."""
    try:
        rows = db.execute(
            "SELECT started_at, kalshi_id, pm_id, planned, detail FROM trades "
            "WHERE started_at >= ? AND started_at < ? AND status != 'refused' ORDER BY id",
            (since, until)).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return []
        raise
    return [attempt_from_row(*r) for r in rows]


@dataclass
class Count:
    """Attempts in one stratum at one delay: how many, how many filled live and predicted."""

    attempts: int = 0
    live: int = 0
    predicted: int = 0
    both: int = 0


@dataclass
class Point:
    """Every stratum's counts at one delay."""

    delay_ms: float
    strata: dict[str, Count] = field(default_factory=lambda: {s: Count() for s in STRATA})

    def consistent(self, z: float = Z) -> bool:
        """Returns True when every stratum's predicted fills are within z Poisson standard
        deviations of its live fills."""
        return all(abs(c.predicted - c.live) <= z * max(c.predicted, 1) ** 0.5
                   for c in self.strata.values() if c.attempts)

    @property
    def error(self) -> float:
        """Returns the squared difference of predicted and live fills, summed over strata."""
        return sum((c.predicted - c.live) ** 2 for c in self.strata.values())

    def total(self, attr: str) -> int:
        """Returns attr summed over strata."""
        return sum(getattr(c, attr) for c in self.strata.values())


@dataclass
class Calibration:
    """A calibration run: the curve over delays, the chosen delay and the attempts left out."""

    since: str
    until: str
    attempts: int
    curve: list[Point]
    skipped: dict[str, int]
    delay_ms: float | None
    verdict: str

    @property
    def compared(self) -> int:
        """Returns how many attempts were replayed."""
        return self.curve[0].total("attempts") if self.curve else 0

    @property
    def live_fills(self) -> int:
        """Returns how many replayed attempts filled live."""
        return self.curve[0].total("live") if self.curve else 0


def stratum(ep: Episode, t: float) -> str:
    """Returns "late" for an entry under LATE_S before its pair closes, else "mid"."""
    close = ep.pair.close
    return "late" if close is not None and close - t < LATE_S else "mid"


def calibrate(db: sqlite3.Connection, since: str, until: str,
              attempts: Iterable[Attempt] | None = None,
              delays_ms: tuple[float, ...] = DELAYS_MS) -> Calibration:
    """Replays the window's live attempts at every delay and chooses the PM fill delay.

    attempts defaults to live_attempts(db, since, until); the tape comes from db.
    """
    attempts = list(live_attempts(db, since, until) if attempts is None else attempts)
    skipped: dict[str, int] = {}
    cases = []
    if attempts:
        by_pair: dict[tuple[str, str], list[Episode]] = {}
        for e in load_episodes(db, since, until):
            by_pair.setdefault((e.pair.kalshi_id, e.pair.pm_id), []).append(e)
        cache = EdgeCache()
        for a in attempts:
            why = None
            t = ts(a.started_at)
            ep = find_episode(by_pair.get((a.kalshi_id, a.pm_id), []), t)
            if a.book_ms is None:
                why = "no venue book time"
            elif ep is None:
                why = "no tape (episode not recorded)"
            else:
                i = ep.tape.first_at_or_after(t - 0.0005)
                edge = cache.get(ep, i) if i < len(ep.tape.states) else None
                if edge is None or edge.contracts < 1:
                    why = "no edge on tape"
            if why:
                skipped[why] = skipped.get(why, 0) + 1
                continue
            cases.append((a, ep, i, edge, stratum(ep, ep.tape.states[i].t)))
    curve = []
    for delay in delays_ms:
        point = Point(delay)
        for a, ep, i, edge, where in cases:
            out = simulate(ep, ep.tape.states[i], edge, ExecParams(max_contracts=a.planned),
                           Timing(2 * a.book_ms / 1000, a.k_s or DEFAULT_K_S, 0.0, 0.0,
                                  "exchange", delay / 1000))
            c = point.strata[where]
            predicted = out.leg1_contracts > 0
            c.attempts += 1
            c.live += a.filled
            c.predicted += predicted
            c.both += a.filled and predicted
        curve.append(point)
    cal = Calibration(since, until, len(attempts), curve, skipped, None, "")
    if cal.compared < MIN_ATTEMPTS or cal.live_fills < MIN_FILLS:
        cal.verdict = (f"not enough live attempts: {cal.compared} compared with "
                       f"{cal.live_fills} fills (need {MIN_ATTEMPTS} and {MIN_FILLS})")
        return cal
    best = next((p for p in curve if p.consistent()), None)
    rule = "smallest consistent with live"
    if best is None:
        best, rule = min(curve, key=lambda p: (p.error, p.delay_ms)), "least squared error"
    zero = curve[0]
    cal.delay_ms = best.delay_ms
    cal.verdict = (f"PM fill delay {best.delay_ms:.0f} ms: predicts {best.total('predicted')} "
                   f"fills against {best.total('live')} live of {best.total('attempts')} "
                   f"(at 0 ms: {zero.total('predicted')}; {rule})")
    return cal


def save(db: sqlite3.Connection, c: Calibration) -> int:
    """Stores the calibration and returns its id."""
    db.executescript(SCHEMA)
    curve = [{"delay_ms": p.delay_ms, **{s: asdict(n) for s, n in p.strata.items()}}
             for p in c.curve]
    run_id = db.execute(
        "INSERT INTO calibration_runs (created_at, window_since, window_until, attempts, "
        "compared, live_fills, delay_ms, verdict, curve, skipped) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (datetime.now(UTC).isoformat(), c.since, c.until, c.attempts, c.compared, c.live_fills,
         c.delay_ms, c.verdict, json.dumps(curve), json.dumps(c.skipped))).lastrowid
    db.commit()
    return run_id


def latest_delay_ms(db: sqlite3.Connection) -> float | None:
    """Returns the newest calibration's chosen delay, or None when there is none."""
    try:
        row = db.execute("SELECT delay_ms FROM calibration_runs WHERE delay_ms IS NOT NULL "
                         "ORDER BY id DESC LIMIT 1").fetchone()
    except sqlite3.OperationalError:
        return None
    return row[0] if row else None


def resolve_delay(db: sqlite3.Connection, value: str | float | None) -> float:
    """Returns the PM fill delay in ms a research command should use: value as a number, or for
    "calibrated" (and None) the newest calibration's, 0 when there is none."""
    if value is None or value == "calibrated":
        found = latest_delay_ms(db)
        return 0.0 if found is None else float(found)
    return float(value)


def summary_lines(c: Calibration) -> list[str]:
    """Returns the printed calibration: the curve by stratum and the verdict."""
    lines = [f"PM fill calibration on live attempts {c.since[:16]} to {c.until[:16]} UTC: "
             f"{c.attempts} attempts, {c.compared} on tape, {c.live_fills} filled live"]
    if c.skipped:
        lines.append("not compared: " + ", ".join(f"{k} {v}" for k, v in sorted(c.skipped.items())))
    lines.append(f"{'delay':>6}  {'mid: live/pred/both':>20}  {'last 3 min: live/pred/both':>27}"
                 f"  {'error':>6}")
    for p in c.curve:
        m, late = p.strata["mid"], p.strata["late"]
        mark = " <" if c.delay_ms is not None and p.delay_ms == c.delay_ms else ""
        lines.append(f"{p.delay_ms:5.0f}ms  {m.live:>6}/{m.predicted}/{m.both} of {m.attempts:<4}"
                     f"  {late.live:>11}/{late.predicted}/{late.both} of {late.attempts:<4}"
                     f"  {p.error:6.0f}{mark}")
    lines.append(c.verdict)
    return lines
