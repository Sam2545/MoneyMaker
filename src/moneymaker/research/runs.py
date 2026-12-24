"""Runs a replay over a window, summarizes it, and stores it in the research database.

Every run gets a replay_runs row (strategy and settings, timing models, window, recorded hours,
code version, dataset cutoff, paper check) and one replay_results row per episode
(docs/RESEARCH.md 3.3 and 4.2).
"""
from __future__ import annotations

import json
import sqlite3
import subprocess
from dataclasses import dataclass, fields
from datetime import UTC, datetime
from pathlib import Path

from moneymaker.research import feedgate
from moneymaker.research.check import CheckResult, paper_check
from moneymaker.research.latency import Latencies, LatencyModel, ProbeRuns, quantile
from moneymaker.research.replay import (
    DEFAULT_FILL_MODEL,
    DecisionState,
    EpisodeResult,
    Outcome,
    RunConfig,
    run,
)
from moneymaker.research.tape import Episode, feed_lags, load_episodes, ts

STATE_COLS = [f.name for f in fields(DecisionState) if f.name != "episode_uid"]
OUTCOME_COLS = [f.name for f in fields(Outcome) if f.name != "outcome"]
RESULT_COLS = ["run_id", "episode_uid", "weight", "entered", "outcome", *STATE_COLS,
               "lat_pm_ms", "lat_k_ms", "fill_lag_pm_ms", "fill_lag_k_ms", *OUTCOME_COLS,
               "profit", "both_filled", "one_sided", "paper_trade_id"]
TRADED = ("hedged", "partial", "unwound")
LATE_S = 180.0

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS replay_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    strategy TEXT NOT NULL,
    params TEXT NOT NULL,
    latency TEXT NOT NULL,
    fill_model TEXT NOT NULL,
    lag_pm_ms REAL, lag_k_ms REAL,
    max_age REAL, seed INTEGER,
    window_since TEXT NOT NULL, window_until TEXT NOT NULL,
    recorded_hours REAL,
    code_version TEXT,
    dataset_cutoff INTEGER,
    episodes INTEGER,
    summary TEXT,
    paper_check TEXT,
    status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS replay_results ({", ".join(RESULT_COLS)});
CREATE INDEX IF NOT EXISTS replay_results_run ON replay_results (run_id);
"""


@dataclass
class ReplayRun:
    """A finished run: its results, the paper check and the numbers to print."""

    results: list[EpisodeResult]
    check: CheckResult | None
    hours: float
    latency: LatencyModel
    config: RunConfig
    since: str
    until: str
    run_id: int | None = None


def code_version() -> str | None:
    """Returns the checkout's short commit, marked -dirty with local changes."""
    try:
        return subprocess.run(["git", "describe", "--always", "--dirty"], capture_output=True,
                              text=True, check=True, cwd=Path(__file__).parent).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def recorded_hours(db: sqlite3.Connection, since: str, until: str) -> float:
    """Returns hours the recorder was on in the window, from the minute heartbeats."""
    n = db.execute("SELECT COUNT(*) FROM monitor_heartbeats WHERE survival_active = 1 "
                   "AND at >= ? AND at < ?", (since, until)).fetchone()[0]
    return n / 60


def tape_lags(episodes: list[Episode], q: float, gate=None) -> tuple[float, float]:
    """Returns the q quantile of taped (PM, Kalshi) feed lags, in seconds, floored at 0. With a
    gate, only lags read while it was open: a trade it lets through never meets the others."""
    if gate is not None:
        k, pm = gate.open_lags("kalshi"), gate.open_lags("pm")
    else:
        k, pm = feed_lags(episodes)
    return max(quantile(pm, q), 0.0), max(quantile(k, q), 0.0)


def replay_window(db: sqlite3.Connection, strategy, *, since: str, until: str,
                  latency: LatencyModel, fill_model: str = DEFAULT_FILL_MODEL, lag_q: float = 0.5,
                  max_age: float = 1.0, seed: int = 1, check: bool = True,
                  feed_gate: bool = True, max_pm_book_ms: float | None = None,
                  pm_fill_delay_ms: float = 0.0) -> ReplayRun:
    """Loads the window's episodes, replays them under strategy and checks against paper.
    feed_gate refuses entries while the live trader would count a feed as behind;
    max_pm_book_ms refuses them while the PM book is older than that on PM's clock;
    pm_fill_delay_ms reads each PM fill that much after the order arrived (calibrate.py)."""
    episodes = load_episodes(db, since, until)
    gate = feedgate.build(episodes, feedgate.GateLimits.from_settings()) if feed_gate else None
    lag_pm, lag_k = tape_lags(episodes, lag_q, gate)
    config = RunConfig(fill_model, lag_pm, lag_k, max_age, seed, gate, max_pm_book_ms,
                       pm_fill_delay_ms / 1000)
    lat = Latencies(latency, ProbeRuns.load(db), ts(since), ts(until))
    results = run(episodes, strategy, lat.draw, config)
    return ReplayRun(results, paper_check(db, episodes, since, until) if check else None,
                     recorded_hours(db, since, until), latency, config, since, until)


def totals(results: list[EpisodeResult], *, skip_late: bool = False) -> dict:
    """Returns weighted counts and money over results; skip_late leaves out trades entered
    under LATE_S before close (stale quotes there make paper profit look better than it is)."""
    out = {"episodes": 0.0, "entered": 0.0, "traded": 0.0, "hedged": 0.0, "one_sided": 0.0,
           "no_fill": 0.0, "refused": 0.0, "unknown": 0.0, "feed_behind": 0.0, "pm_stale": 0.0,
           "net": 0.0,
           "expected": 0.0,
           "unwind_loss": 0.0, "contracts": 0.0}
    for r in results:
        w = r.episode.weight
        late = (skip_late and r.state is not None and r.state.seconds_to_close is not None
                and r.state.seconds_to_close < LATE_S)
        out["episodes"] += w
        if r.outcome in ("unknown", "feed_behind", "pm_stale"):
            out[r.outcome] += w
        if not r.entered or late:
            continue
        out["entered"] += w
        res = r.result
        if r.outcome in out:
            out[r.outcome] += w
        if r.outcome in TRADED:
            out["traded"] += w
            out["one_sided"] += w * res.one_sided
            out["net"] += w * res.profit
            out["expected"] += w * res.expected_net
            out["unwind_loss"] += w * res.unwind_loss
            out["contracts"] += w * res.leg2_contracts
    return out


def fill_label(c: RunConfig) -> str:
    """Returns the run's fill model with its PM fill delay, e.g. "exchange+80ms"."""
    ms = c.pm_fill_delay_s * 1000
    return f"{c.fill_model}+{ms:.0f}ms" if ms > 0 else c.fill_model


def summary_lines(rr: ReplayRun, strategy) -> list[str]:
    """Returns the printed summary of a run."""
    c = rr.config
    lines = [f"replay {strategy.name} {json.dumps(strategy.params())}",
             f"window {rr.since[:16]} to {rr.until[:16]} UTC, recorder on {rr.hours:.1f} h; "
             f"latency {rr.latency.label()}, fill {fill_label(c)} (feed lag PM "
             f"{c.lag_pm_s * 1000:.0f} / Kalshi {c.lag_k_s * 1000:.0f} ms)"
             + (f", PM book gate {c.max_pm_book_ms:.0f} ms" if c.max_pm_book_ms is not None
                else "")]
    per_day = 24 / rr.hours if rr.hours else 0.0
    for name, t in (("all trades", totals(rr.results)),
                    ("excl. last 3 min", totals(rr.results, skip_late=True))):
        traded = t["traded"] or 1
        lines.append(
            f"{name:>17}: {t['traded']:6.0f} traded of {t['entered']:6.0f} entered "
            f"({t['episodes']:,.0f} episodes) | hedged {100 * t['hedged'] / traded:3.0f}% "
            f"one-sided {t['one_sided']:3.0f} no-fill {t['no_fill']:5.0f} | net ${t['net']:8.2f} "
            f"exp ${t['expected']:7.2f} unwind ${t['unwind_loss']:6.2f} | "
            f"${t['net'] * per_day:7.2f}/day")
    unknown = totals(rr.results)["unknown"]
    if unknown:
        lines.append(f"{unknown:,.0f} weighted episodes unknown (censored or recording too short)")
    if rr.check is not None:
        s = rr.check.summary()
        if s["compared"]:
            lines.append(
                f"paper check: {s['agree']}/{s['compared']} outcomes agree "
                f"({100 * s['agreement']:.0f}%), paper net ${s['paper_net']:.2f} vs replay "
                f"${s['replay_net']:.2f}" + ("  ** CHECK FAILED **" if s["failed"] else "")
                + (f"; {s['trades'] - s['compared']} had no tape" if s["trades"] > s["compared"]
                   else ""))
        else:
            lines.append(f"paper check: no paper trades with tape ({s['trades']} in window)")
    return lines


def save(db: sqlite3.Connection, rr: ReplayRun, strategy) -> int:
    """Stores the run and its per-episode rows; returns the run id."""
    db.executescript(SCHEMA)
    have = {r[1] for r in db.execute("PRAGMA table_info(replay_results)")}
    for col in RESULT_COLS:
        if col not in have:
            db.execute(f"ALTER TABLE replay_results ADD COLUMN {col}")
    cutoff = db.execute("SELECT MAX(id) FROM pair_ticks").fetchone()[0]
    check = rr.check.summary() if rr.check else None
    status = "check_failed" if check and check["failed"] else "ok"
    c = rr.config
    run_id = db.execute(
        "INSERT INTO replay_runs (created_at, strategy, params, latency, fill_model, lag_pm_ms, "
        "lag_k_ms, max_age, seed, window_since, window_until, recorded_hours, code_version, "
        "dataset_cutoff, episodes, summary, paper_check, status) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (datetime.now(UTC).isoformat(), strategy.name, json.dumps(strategy.params()),
         rr.latency.label(), fill_label(c), c.lag_pm_s * 1000, c.lag_k_s * 1000, c.max_age,
         c.seed, rr.since, rr.until, rr.hours, code_version(), cutoff, len(rr.results),
         json.dumps(totals(rr.results)), json.dumps(check), status)).lastrowid
    linked = rr.check.paper_trade_by_episode() if rr.check else {}
    rows = []
    for r in rr.results:
        row = {"run_id": run_id, "episode_uid": r.episode.uid, "weight": r.episode.weight,
               "entered": int(r.entered), "outcome": r.outcome,
               "paper_trade_id": linked.get(r.episode.uid)}
        if r.state is not None:
            row.update({k: v for k, v in r.state.features().items() if k != "episode_uid"})
        if r.timing is not None:
            row.update(lat_pm_ms=r.timing.pm_s * 1000, lat_k_ms=r.timing.k_s * 1000,
                       fill_lag_pm_ms=r.timing.lag_pm_s * 1000,
                       fill_lag_k_ms=r.timing.lag_k_s * 1000)
        if r.result is not None:
            o = r.result
            row.update({k: getattr(o, k) for k in OUTCOME_COLS})
            row.update(profit=o.profit, both_filled=int(o.both_filled),
                       one_sided=int(o.one_sided))
        rows.append(tuple(row.get(k) for k in RESULT_COLS))
    db.executemany(f"INSERT INTO replay_results ({', '.join(RESULT_COLS)}) "
                   f"VALUES ({', '.join('?' for _ in RESULT_COLS)})", rows)
    db.commit()
    return run_id
