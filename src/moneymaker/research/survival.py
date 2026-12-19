"""Kaplan-Meier survival of 15-minute episodes from the research database.

Uses every episode on a 15-minute up/down series (KX...15M, the markets the recorder and the
replay cover) in the window, recorded or not, so no sampling weights are needed. Hourly and
range markets in their last 30 minutes also fall in the 15min horizon class but are left out;
they last far longer and are not traded at these ages. Duration is ended minus started; an
episode counts as terminated when the opportunity itself ended (edge or depth gone, market
closed) and as censored otherwise.
Curves are fitted for all episodes and per stratum, one dimension at a time
(survival/strata.py), on a 0.01 s grid.
"""
from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime

from moneymaker.research.tape import TERMINATIONS, ts
from moneymaker.survival import km
from moneymaker.survival.strata import strata

STEP = 0.01
T_MAX = 2.0
SHOW = (0.02, 0.05, 0.10, 0.15, 0.25, 0.50, 1.00)

SCHEMA = """
CREATE TABLE IF NOT EXISTS survival_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    window_since TEXT NOT NULL, window_until TEXT NOT NULL,
    step REAL NOT NULL,
    curves TEXT NOT NULL        -- JSON: stratum -> km.Curve.to_json()
);
"""


def asset_of(kalshi_id: str) -> str | None:
    """Returns the asset of a 15-minute Kalshi ticker (KXBTC15M-... -> btc), or None."""
    m = re.match(r"KX([A-Z]+)15M-", kalshi_id)
    return m.group(1).lower() if m else None


@dataclass
class SurvivalFit:
    """Curves per stratum for one window."""

    since: str
    until: str
    curves: dict[str, km.Curve]


def fit(db: sqlite3.Connection, since: str, until: str) -> SurvivalFit:
    """Fits every stratum's curve from the window's 15-minute episodes."""
    groups: dict[str, list[tuple[float, bool]]] = {}
    for k, start, end, reason, cents, stc, opener in db.execute(
            "SELECT kalshi_id, started_at, ended_at, end_reason, open_cents, seconds_to_close, "
            "open_leg FROM opportunities WHERE horizon = '15min' AND end_reason IS NOT NULL "
            "AND started_at >= ? AND started_at < ?", (since, until)):
        asset = asset_of(k)
        if asset is None:
            continue
        point = (max(ts(end) - ts(start), 0.0), reason in TERMINATIONS)
        for key in strata(cents, stc, asset, opener).values():
            groups.setdefault(key, []).append(point)
    return SurvivalFit(since, until, {key: km.fit(points, STEP, T_MAX)
                                      for key, points in sorted(groups.items())})


def save(db: sqlite3.Connection, f: SurvivalFit) -> int:
    """Stores the fit and returns its id."""
    db.executescript(SCHEMA)
    run_id = db.execute(
        "INSERT INTO survival_runs (created_at, window_since, window_until, step, curves) "
        "VALUES (?, ?, ?, ?, ?)",
        (datetime.now(UTC).isoformat(), f.since, f.until, STEP,
         json.dumps({k: c.to_json() for k, c in f.curves.items()}))).lastrowid
    db.commit()
    return run_id


def summary_lines(f: SurvivalFit) -> list[str]:
    """Returns each stratum's size and S(t) at a few ages (share still alive)."""
    head = "".join(f"{f'S({t:g})':>9}" for t in SHOW)
    lines = [f"survival of 15-minute episodes {f.since[:16]} to {f.until[:16]} UTC "
             "(share still open at each age)", f"{'stratum':<16}{'n':>7}{head}"]
    for key, c in f.curves.items():
        lines.append(f"{key:<16}{c.n:>7}" + "".join(f"{c.survival(t):9.3f}" for t in SHOW))
    return lines
