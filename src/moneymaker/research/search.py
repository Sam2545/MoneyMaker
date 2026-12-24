"""Entry-age search on a 0.01 s grid with block-bootstrap intervals (docs/RESEARCH.md 6.1).

Every episode in the window is replayed once per grid age with fixed_age; each run draws the same
latencies per episode, so differences between ages come from the age, not the draw. That gives
a profit matrix (episodes x ages) from which everything else is sums:

- V(a): weighted profit per recorded day, leaving out trades entered under 3 minutes before
  close unless include_late.
- V_low / V_high: every unknown outcome counted as the p95 unwind loss / the median traded
  profit, to show how much the missing data could move V.
- Intervals: 2,000 bootstrap repetitions resampling whole blocks of episodes that share a
  market close time (BTC, ETH and SOL windows closing together are correlated).
- a*: the age whose lowest 5th percentile within +-smooth_s is highest, chosen on the oldest
  70% of recorded time. On the newest 30%, a* counts as supported only if the 5th percentile of
  V(a*) - V(current) is above 0 under both V and V_low.
"""
from __future__ import annotations

import json
import math
import sqlite3
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime

import numpy as np

from moneymaker.research import feedgate
from moneymaker.research.latency import Latencies, LatencyModel, ProbeRuns
from moneymaker.research.replay import (
    DEFAULT_FILL_MODEL,
    EdgeCache,
    ExecParams,
    RunConfig,
    run,
)
from moneymaker.research.runs import LATE_S, TRADED, code_version, recorded_hours, tape_lags
from moneymaker.research.strategies import FixedAge
from moneymaker.research.tape import Episode, load_episodes, ts, utc_text

AGES = tuple(round(i * 0.01, 2) for i in range(101))
DEFAULT_CURRENT_AGE = 0.15

SCHEMA = """
CREATE TABLE IF NOT EXISTS search_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    window_since TEXT NOT NULL, window_until TEXT NOT NULL,
    train_until TEXT NOT NULL,
    hours REAL, train_hours REAL, test_hours REAL,
    config TEXT NOT NULL,
    current_age REAL,
    a_star REAL,
    region TEXT,
    supported INTEGER,
    verdict TEXT,
    test_overlap_h REAL,
    curve TEXT,            -- JSON: AgeRow per grid age, whole window
    train_curve TEXT,      -- JSON: AgeRow per grid age, oldest 70%
    test_curve TEXT,       -- JSON: AgeRow per grid age, newest 30%
    code_version TEXT,
    dataset_cutoff INTEGER
);
"""


@dataclass(frozen=True)
class SearchConfig:
    """Search settings."""

    smooth_s: float = 0.03
    bootstrap: int = 2000
    train_share: float = 0.7
    include_late: bool = False
    seed: int = 1
    latency: str = "probe"
    feed_gate: bool = True
    pm_fill_delay_ms: float = 0.0     # calibrate.py's competition delay on each PM fill
    # Every age waits for this net edge (cents) past its age, as PAPER_WAIT_MIN_EDGE does; None
    # follows the paper trader's current rule (current_wait_cents), 0 enters at the age.
    wait_cents: float | None = None


@dataclass
class Matrix:
    """Per-episode, per-age weighted results of the grid replay."""

    episodes: list[Episode]
    ages: tuple[float, ...]
    profit: np.ndarray
    unknown: np.ndarray
    traded: np.ndarray
    one_sided: np.ndarray
    unwind_loss: np.ndarray
    blocks: np.ndarray
    starts: np.ndarray

    def rows(self, mask: np.ndarray) -> Matrix:
        """Returns the matrix restricted to the episodes in mask."""
        return Matrix([e for e, m in zip(self.episodes, mask, strict=True) if m], self.ages,
                      self.profit[mask], self.unknown[mask], self.traded[mask],
                      self.one_sided[mask], self.unwind_loss[mask], self.blocks[mask],
                      self.starts[mask])


@dataclass(frozen=True)
class AgeRow:
    """One grid age's results over a set of episodes, money in $ per recorded day."""

    age: float
    trades: float
    one_sided: float
    unknown: float
    v: float
    v_lo: float
    v_hi: float
    v_low: float
    v_high: float
    d_lo: float
    d_hi: float
    d_low_lo: float


def profit_matrix(episodes: list[Episode], ages: tuple[float, ...], draw, config: RunConfig,
                  exec_params: ExecParams, include_late: bool, wait_cents: float = 0.0) -> Matrix:
    """Replays every episode at every age (each waiting for wait_cents, when set) and returns
    the weighted results."""
    shape = (len(episodes), len(ages))
    m = {k: np.zeros(shape) for k in ("profit", "unknown", "traded", "one_sided", "unwind_loss")}
    cache = EdgeCache()
    for j, age in enumerate(ages):
        strategy = FixedAge(age, exec_params, min_cents=wait_cents)
        for i, r in enumerate(run(episodes, strategy, draw, config, cache)):
            w = r.episode.weight
            if r.outcome == "unknown":
                m["unknown"][i, j] = w
            if not r.entered or r.outcome not in TRADED:
                continue
            stc = r.state.seconds_to_close if r.state else None
            if not include_late and stc is not None and stc < LATE_S:
                continue
            m["profit"][i, j] = w * r.result.profit
            m["traded"][i, j] = w
            m["one_sided"][i, j] = w * r.result.one_sided
            m["unwind_loss"][i, j] = w * r.result.unwind_loss
    closes: dict[float, int] = {}
    blocks = np.array([closes.setdefault(e.pair.close if e.pair.close is not None
                                         else e.start // 900 * 900, len(closes))
                       for e in episodes], dtype=int)
    return Matrix(episodes, ages, blocks=blocks, starts=np.array([e.start for e in episodes]),
                  **m)


def bootstrap_sums(values: np.ndarray, blocks: np.ndarray, reps: int, seed: int) -> np.ndarray:
    """Returns reps block-bootstrap totals of values (episodes x ages) as (reps x ages)."""
    if len(values) == 0:
        return np.zeros((reps, values.shape[1]))
    ids, inverse = np.unique(blocks, return_inverse=True)
    per_block = np.zeros((len(ids), values.shape[1]))
    np.add.at(per_block, inverse, values)
    rng = np.random.default_rng(seed)
    counts = rng.multinomial(len(ids), np.full(len(ids), 1 / len(ids)), size=reps)
    return counts @ per_block


def curve(m: Matrix, hours: float, current: int, cfg: SearchConfig) -> list[AgeRow]:
    """Returns each age's V, intervals and difference from the current age, per recorded day."""
    if hours <= 0:
        return []
    scale = 24 / hours
    weights = np.array([e.weight for e in m.episodes])[:, None] if m.episodes else np.zeros((0, 1))
    with np.errstate(divide="ignore", invalid="ignore"):
        losses = (m.unwind_loss / weights)[m.unwind_loss > 0]
        profits = (m.profit / weights)[m.traded > 0]
    p95_loss = float(np.quantile(losses, 0.95)) if losses.size else 0.0
    median_profit = float(np.median(profits)) if profits.size else 0.0
    low = m.profit - m.unknown * p95_loss
    boot = bootstrap_sums(m.profit, m.blocks, cfg.bootstrap, cfg.seed) * scale
    boot_low = bootstrap_sums(low, m.blocks, cfg.bootstrap, cfg.seed) * scale
    diff = boot - boot[:, [current]]
    diff_low = boot_low - boot_low[:, [current]]
    total, unknown = m.profit.sum(0), m.unknown.sum(0)
    rows = []
    for j, age in enumerate(m.ages):
        rows.append(AgeRow(
            age=age, trades=float(m.traded[:, j].sum()), one_sided=float(m.one_sided[:, j].sum()),
            unknown=float(unknown[j]), v=float(total[j] * scale),
            v_lo=float(np.quantile(boot[:, j], 0.05)), v_hi=float(np.quantile(boot[:, j], 0.95)),
            v_low=float((total[j] - unknown[j] * p95_loss) * scale),
            v_high=float((total[j] + unknown[j] * median_profit) * scale),
            d_lo=float(np.quantile(diff[:, j], 0.05)), d_hi=float(np.quantile(diff[:, j], 0.95)),
            d_low_lo=float(np.quantile(diff_low[:, j], 0.05))))
    return rows


def choose(rows: list[AgeRow], smooth_s: float) -> tuple[float, float, float] | None:
    """Returns (a*, region start, region end): the age whose lowest v_lo within +-smooth_s is
    highest (the lower age on ties), or None without rows."""
    best = None
    for r in rows:
        near = [x for x in rows if abs(x.age - r.age) <= smooth_s + 1e-9]
        score = min(x.v_lo for x in near)
        if best is None or score > best[0] + 1e-12:
            best = (score, r.age, min(x.age for x in near), max(x.age for x in near))
    return None if best is None else best[1:]


@dataclass
class SearchResult:
    """A finished search."""

    since: str
    until: str
    train_until: str
    hours: float
    train_hours: float
    test_hours: float
    current_age: float
    full: list[AgeRow]
    train: list[AgeRow]
    test: list[AgeRow]
    a_star: float | None
    region: tuple[float, float] | None
    supported: bool
    verdict: str
    config: SearchConfig
    lag_pm_s: float
    lag_k_s: float


def current_age(db: sqlite3.Connection) -> float:
    """Returns the paper trader's entry age from the newest collector session's settings."""
    row = db.execute("SELECT config FROM collector_sessions ORDER BY id DESC LIMIT 1").fetchone()
    if row:
        age = json.loads(row[0] or "{}").get("paper_min_signal_age_s")
        if age is not None:
            return float(age)
    return DEFAULT_CURRENT_AGE


def newest_config(db: sqlite3.Connection) -> dict:
    """Returns the newest collector session's settings."""
    row = db.execute("SELECT config FROM collector_sessions ORDER BY id DESC LIMIT 1").fetchone()
    return json.loads(row[0] or "{}") if row else {}


def current_wait_cents(db: sqlite3.Connection) -> float:
    """Returns the edge the paper trader waits for past its age (PAPER_WAIT_MIN_EDGE), in
    cents, or 0 when it enters at its age."""
    from moneymaker.research.strategies import WAIT_CENTS

    return WAIT_CENTS if newest_config(db).get("paper_wait_min_edge") else 0.0


def current_entry(db: sqlite3.Connection):
    """Returns the paper trader's entry rule from the newest collector session's settings: its
    age, or an AgeSchedule when a late entry age is set or it waits for the minimum edge."""
    from moneymaker.research.strategies import AgeSchedule, with_wait

    early = current_age(db)
    config = newest_config(db)
    late = config.get("paper_late_min_signal_age_s") or 0.0
    entry = (AgeSchedule(early, float(late), float(config.get("paper_late_window_s") or 300.0))
             if late > 0 else early)
    return with_wait(entry, current_wait_cents(db))


def split_time(db: sqlite3.Connection, since: str, until: str, share: float) -> str:
    """Returns the time by which share of the window's recorded minutes had passed."""
    ats = [r[0] for r in db.execute(
        "SELECT at FROM monitor_heartbeats WHERE survival_active = 1 AND at >= ? AND at < ? "
        "ORDER BY at", (since, until))]
    if not ats:
        return utc_text(ts(since) + share * (ts(until) - ts(since)))
    return ats[min(len(ats) - 1, int(share * len(ats)))]


def search(db: sqlite3.Connection, since: str, until: str, cfg: SearchConfig,
           current: float | None = None, exec_params: ExecParams | None = None) -> SearchResult:
    """Runs the grid replay over the window and returns the curves, a* and the test verdict."""
    current = current_age(db) if current is None else current
    if cfg.wait_cents is None:
        cfg = replace(cfg, wait_cents=current_wait_cents(db))
    ages = tuple(sorted(set(AGES) | {round(current, 2)}))
    cur = ages.index(round(current, 2))
    episodes = load_episodes(db, since, until)
    gate = feedgate.build(episodes, feedgate.GateLimits.from_settings()) if cfg.feed_gate else None
    lag_pm, lag_k = tape_lags(episodes, 0.5, gate)
    # A waiting entry may come at any age while the episode lasts, as it does live.
    max_age = math.inf if cfg.wait_cents else max(ages)
    run_config = RunConfig(DEFAULT_FILL_MODEL, lag_pm, lag_k, max_age, cfg.seed, gate,
                           pm_fill_delay_s=cfg.pm_fill_delay_ms / 1000)
    lat = Latencies(LatencyModel.parse(cfg.latency), ProbeRuns.load(db), ts(since), ts(until))
    m = profit_matrix(episodes, ages, lat.draw, run_config, exec_params or ExecParams(),
                      cfg.include_late, cfg.wait_cents)
    split = split_time(db, since, until, cfg.train_share)
    hours = recorded_hours(db, since, until)
    train_h, test_h = recorded_hours(db, since, split), recorded_hours(db, split, until)
    train_mask = m.starts < ts(split)
    full = curve(m, hours, cur, cfg)
    train = curve(m.rows(train_mask), train_h, cur, cfg)
    test = curve(m.rows(~train_mask), test_h, cur, cfg)
    pick = choose(train, cfg.smooth_s)
    supported, verdict = False, "not enough data"
    a_star = region = None
    if pick is not None:
        a_star, lo, hi = pick
        region = (lo, hi)
        if not test:
            verdict = "no test data yet"
        elif abs(a_star - current) < 1e-9:
            verdict = f"keep {current:.2f} s: it is the best on the training days"
        else:
            row = next(r for r in test if abs(r.age - a_star) < 1e-9)
            supported = row.d_lo > 0 and row.d_low_lo > 0
            verdict = (f"{'supported' if supported else 'not supported'}: on the test days "
                       f"{a_star:.2f} s minus {current:.2f} s is ${row.d_lo:+.2f} to "
                       f"${row.d_hi:+.2f}/day (90%), ${row.d_low_lo:+.2f} at worst with "
                       "unknowns as losses")
    return SearchResult(since, until, split, hours, train_h, test_h, current, full, train, test,
                        a_star, region, supported, verdict, cfg, lag_pm, lag_k)


def save(db: sqlite3.Connection, r: SearchResult) -> int:
    """Stores the search; test_overlap_h is how many hours of its test window earlier searches
    already tested on (a test window used before is weaker evidence)."""
    db.executescript(SCHEMA)
    overlap = 0.0
    for prev_since, prev_until in db.execute("SELECT train_until, window_until FROM search_runs"):
        lo, hi = max(ts(prev_since), ts(r.train_until)), min(ts(prev_until), ts(r.until))
        overlap = max(overlap, (hi - lo) / 3600) if hi > lo else overlap
    cutoff = db.execute("SELECT MAX(id) FROM pair_ticks").fetchone()[0]
    rows = lambda rs: json.dumps([asdict(x) for x in rs])  # noqa: E731
    run_id = db.execute(
        "INSERT INTO search_runs (created_at, window_since, window_until, train_until, hours, "
        "train_hours, test_hours, config, current_age, a_star, region, supported, verdict, "
        "test_overlap_h, curve, train_curve, test_curve, code_version, dataset_cutoff) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (datetime.now(UTC).isoformat(), r.since, r.until, r.train_until, r.hours, r.train_hours,
         r.test_hours, json.dumps({**asdict(r.config), "lag_pm_ms": r.lag_pm_s * 1000,
                                   "lag_k_ms": r.lag_k_s * 1000}),
         r.current_age, r.a_star, json.dumps(r.region), int(r.supported), r.verdict, overlap,
         rows(r.full), rows(r.train), rows(r.test), code_version(), cutoff)).lastrowid
    db.commit()
    return run_id


def latest_a_star(db: sqlite3.Connection) -> float | None:
    """Returns the newest search's a*, or None before any search."""
    try:
        row = db.execute("SELECT a_star FROM search_runs ORDER BY id DESC LIMIT 1").fetchone()
    except sqlite3.OperationalError:
        return None
    return row[0] if row else None


def summary_lines(r: SearchResult) -> list[str]:
    """Returns the printed search: the whole-window curve, a* and the test verdict."""
    late = "incl." if r.config.include_late else "excl."
    gate = "" if r.config.feed_gate else ", feed gate off"
    lines = [f"entry-age search {r.since[:16]} to {r.until[:16]} UTC, recorder on {r.hours:.1f} h "
             f"({late} last 3 min; latency {r.config.latency}, PM fill lag "
             f"{r.lag_pm_s * 1000:.0f} ms, PM fill delay {r.config.pm_fill_delay_ms:.0f} ms{gate}"
             + (f", each age waits for a {r.config.wait_cents:g} c edge"
                if r.config.wait_cents else "") + ")",
             f"{'age':>5} {'trades':>7} {'1-sided':>7} {'$/day':>7}  {'90% range':>17}  "
             f"{'vs current (90%)':>19}"]
    star = r.a_star
    for row in r.full:
        a = row.age
        if a > 0.30 + 1e-9 and round(a * 100) % 5:
            continue
        mark = (" <- current" if abs(a - r.current_age) < 1e-9 else "") + \
            (" <- a* (training days)" if star is not None and abs(a - star) < 1e-9 else "")
        lines.append(f"{a:5.2f} {row.trades:7.0f} {row.one_sided:7.0f} {row.v:7.2f}  "
                     f"[{row.v_lo:6.2f}, {row.v_hi:6.2f}]  [{row.d_lo:+7.2f}, {row.d_hi:+7.2f}]"
                     f"{mark}")
    if star is not None:
        lines.append(f"a* = {star:.2f} s, chosen on {r.train_hours:.1f} h before "
                     f"{r.train_until[:16]} UTC, region {r.region[0]:.2f}-{r.region[1]:.2f} s")
    lines.append(f"test ({r.test_hours:.1f} h after): {r.verdict}")
    return lines
