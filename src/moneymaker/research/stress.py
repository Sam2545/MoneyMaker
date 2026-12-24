"""Stress tests of current profitability (docs/RESEARCH.md 7).

Replays the window under the current entry age and the newest search's a* in each scenario, and
reports $/recorded day (leaving out trades under 3 minutes before close), trades, hedge rate,
one-sided fills and the worst trade. Also: the worst UTC day and hour of the base run, the
highest fixed PM round trip that still makes money, and the peak capital held (a hedged pair's
cost stays locked until its market closes).
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from moneymaker.research import feedgate
from moneymaker.research.latency import Latencies, LatencyModel, ProbeRuns, quantile
from moneymaker.research.replay import (
    DEFAULT_FILL_MODEL,
    EdgeCache,
    EpisodeResult,
    ExecParams,
    RunConfig,
    run,
)
from moneymaker.research.runs import LATE_S, TRADED, recorded_hours, tape_lags, totals
from moneymaker.research.strategies import (
    EntrySpec,
    entry_max_age,
    entry_record,
    entry_strategy,
    entry_text,
)
from moneymaker.research.tape import Episode, load_episodes, ts, utc_text

BREAKEVEN_PM_MS = tuple(range(25, 625, 25))

SCHEMA = """
CREATE TABLE IF NOT EXISTS stress_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    window_since TEXT NOT NULL, window_until TEXT NOT NULL,
    hours REAL,
    ages TEXT NOT NULL,
    results TEXT NOT NULL       -- JSON: see StressResult
);
"""


@dataclass(frozen=True)
class Scenario:
    """One stress setting."""

    name: str
    latency: str = "probe"
    lag_q: float = 0.5
    exec_changes: tuple[tuple[str, object], ...] = ()
    fee_scale: float = 1.0
    feed_gate: bool = True


SCENARIOS = (
    Scenario("base (probe latency, median feed lag)"),
    Scenario("feed gate off", feed_gate=False),
    Scenario("probe p90 latency", latency="p90"),
    Scenario("probe p99 latency", latency="p99"),
    Scenario("cold connection", latency="idle"),
    Scenario("PM feed lag p90", lag_q=0.9),
    Scenario("PM feed lag p99", lag_q=0.99),
    Scenario("books 25% fillable", exec_changes=(("depth_fraction", 0.25),)),
    Scenario("books 10% fillable", exec_changes=(("depth_fraction", 0.10),)),
    Scenario("hedge leg top level gone", exec_changes=(("drop_hedge_top", True),)),
    Scenario("fees +20%", fee_scale=1.2),
    Scenario("worst unwind (lowest bid in 2 s)", exec_changes=(("worst_unwind", True),)),
)


def scale_fees(episodes: list[Episode], scale: float) -> list[Episode]:
    """Returns the episodes with both venues' fee rates multiplied by scale."""
    if scale == 1.0:
        return episodes
    return [replace(e, pair=replace(e.pair, k_rate=e.pair.k_rate * scale,
                                    pm_rate=e.pair.pm_rate * scale)) for e in episodes]


def counted(r: EpisodeResult) -> bool:
    """Returns True for a trade outside the last 3 minutes before close."""
    stc = r.state.seconds_to_close if r.state else None
    return r.entered and r.outcome in TRADED and (stc is None or stc >= LATE_S)


def scenario_row(results: list[EpisodeResult], hours: float) -> dict:
    """Returns one scenario's numbers per recorded day."""
    t = totals(results, skip_late=True)
    profits = [r.result.profit for r in results if counted(r)]
    traded = t["traded"] or 1
    return {"per_day": t["net"] * 24 / hours if hours else 0.0, "trades": t["traded"],
            "hedged_pct": 100 * t["hedged"] / traded, "one_sided": t["one_sided"],
            "feed_behind": t["feed_behind"],
            "unwind_loss": t["unwind_loss"], "worst_trade": min(profits, default=0.0)}


def worst_periods(results: list[EpisodeResult]) -> dict:
    """Returns the worst UTC day and hour by net of the counted trades."""
    days: dict[str, float] = {}
    hours: dict[str, float] = {}
    for r in results:
        if counted(r):
            text = utc_text(r.state.t)
            w = r.episode.weight * r.result.profit
            days[text[:10]] = days.get(text[:10], 0.0) + w
            hours[text[:13]] = hours.get(text[:13], 0.0) + w
    day = min(days.items(), key=lambda x: x[1], default=(None, 0.0))
    hour = min(hours.items(), key=lambda x: x[1], default=(None, 0.0))
    return {"worst_day": day[0], "worst_day_net": day[1], "worst_hour": hour[0],
            "worst_hour_net": hour[1]}


def peak_capital(results: list[EpisodeResult]) -> float:
    """Returns the most cash held at once by hedged contracts, each held until its market
    closes (unhedged contracts are sold back at once and not counted)."""
    events = []
    for r in results:
        if not counted(r) or r.result.leg2_contracts <= 0 or r.episode.pair.close is None:
            continue
        o = r.result
        price = (o.pm_fill_price or 0) + (o.k_fill_price or 0)
        cost = r.episode.weight * o.leg2_contracts * price
        events += [(r.state.t, cost), (r.episode.pair.close, -cost)]
    held = peak = 0.0
    for _, change in sorted(events):
        held += change
        peak = max(peak, held)
    return peak


@dataclass
class StressResult:
    """All scenarios for each age, plus the base run's extras."""

    since: str
    until: str
    hours: float
    ages: dict[str, EntrySpec]
    table: dict[str, dict[str, dict]]
    extras: dict[str, dict]
    pm_fill_delay_ms: float = 0.0


def stress(db: sqlite3.Connection, since: str, until: str, ages: dict[str, EntrySpec],
           seed: int = 1, pm_fill_delay_ms: float = 0.0) -> StressResult:
    """Runs every scenario for each named entry: a fixed age (e.g. current and a*) or an
    age schedule, with every PM fill read pm_fill_delay_ms after the order arrived."""
    delay = pm_fill_delay_ms / 1000
    episodes = load_episodes(db, since, until)
    probes = ProbeRuns.load(db)
    hours = recorded_hours(db, since, until)
    gate = feedgate.build(episodes, feedgate.GateLimits.from_settings())
    lags = {(q, g): tape_lags(episodes, q, gate if g else None)
            for q in {s.lag_q for s in SCENARIOS} | {0.5} for g in (True, False)}
    table: dict[str, dict[str, dict]] = {}
    extras: dict[str, dict] = {}
    for label, age in ages.items():
        table[label] = {}
        for sc in SCENARIOS:
            eps = scale_fees(episodes, sc.fee_scale)
            lag_pm, lag_k = lags[(sc.lag_q, sc.feed_gate)]
            try:
                lat = Latencies(LatencyModel.parse(sc.latency), probes, ts(since), ts(until))
            except ValueError as exc:
                table[label][sc.name] = {"error": str(exc)}
                continue
            params = replace(ExecParams(), **dict(sc.exec_changes))
            results = run(eps, entry_strategy(age, params), lat.draw,
                          RunConfig(DEFAULT_FILL_MODEL, lag_pm, lag_k,
                                    max(entry_max_age(age), 1.0), seed,
                                    gate if sc.feed_gate else None, pm_fill_delay_s=delay))
            table[label][sc.name] = scenario_row(results, hours)
            if sc is SCENARIOS[0]:
                extras[label] = {**worst_periods(results), "peak_capital": peak_capital(results)}
        lag_pm, lag_k = lags[(0.5, True)]
        k_ms = quantile(probes.samples("kalshi", ts(since), ts(until)), 0.5) * 1000
        cache = EdgeCache()
        breakeven = None
        for pm_ms in BREAKEVEN_PM_MS:
            lat = Latencies(LatencyModel.parse(f"{pm_ms},{k_ms}"), probes, ts(since), ts(until))
            results = run(episodes, entry_strategy(age), lat.draw,
                          RunConfig(DEFAULT_FILL_MODEL, lag_pm, lag_k,
                                    max(entry_max_age(age), 1.0), seed,
                                    gate, pm_fill_delay_s=delay), cache)
            if scenario_row(results, hours)["per_day"] > 0:
                breakeven = pm_ms
        extras.setdefault(label, {})["breakeven_pm_ms"] = breakeven
    return StressResult(since, until, hours, ages, table, extras, pm_fill_delay_ms)


def save(db: sqlite3.Connection, r: StressResult) -> int:
    """Stores the stress run and returns its id."""
    db.executescript(SCHEMA)
    run_id = db.execute(
        "INSERT INTO stress_runs (created_at, window_since, window_until, hours, ages, results) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (datetime.now(UTC).isoformat(), r.since, r.until, r.hours,
         json.dumps({k: entry_record(v) for k, v in r.ages.items()}),
         json.dumps({"table": r.table, "extras": r.extras,
                     "pm_fill_delay_ms": r.pm_fill_delay_ms}))).lastrowid
    db.commit()
    return run_id


def summary_lines(r: StressResult) -> list[str]:
    """Returns the stress table per age and the extras."""
    lines = [f"stress tests {r.since[:16]} to {r.until[:16]} UTC, recorder on {r.hours:.1f} h "
             f"(excl. last 3 min; $ per recorded day; PM fill delay {r.pm_fill_delay_ms:.0f} ms)"]
    for label, age in r.ages.items():
        lines.append(f"-- {label}: entry at {entry_text(age)}")
        lines.append(f"{'scenario':<36}{'$/day':>8}{'trades':>8}{'hedged':>8}{'1-sided':>8}"
                     f"{'worst $':>9}{'held':>6}")
        for name, row in r.table[label].items():
            if "error" in row:
                lines.append(f"{name:<36}  {row['error']}")
                continue
            lines.append(f"{name:<36}{row['per_day']:8.2f}{row['trades']:8.0f}"
                         f"{row['hedged_pct']:7.0f}%{row['one_sided']:8.0f}"
                         f"{row['worst_trade']:9.2f}{row.get('feed_behind', 0):6.0f}")
        x = r.extras.get(label, {})
        be = x.get("breakeven_pm_ms")
        lines.append(f"worst day {x.get('worst_day')} ${x.get('worst_day_net', 0):.2f}, worst hour "
                     f"{x.get('worst_hour')} ${x.get('worst_hour_net', 0):.2f}; peak capital "
                     f"${x.get('peak_capital', 0):.2f}; still profitable up to PM round trip "
                     + (f"at least {be} ms (the most tested)" if be == BREAKEVEN_PM_MS[-1]
                        else f"{be} ms" if be else "none tested (unprofitable at 25 ms)"))
    return lines
