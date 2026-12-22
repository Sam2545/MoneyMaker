"""Live survival predictions for open 15-minute episodes, scored when their outcome is known.

Fits run in a worker thread from closed episodes in the opportunities table plus the
episodes open at fit time (censored at their current age). Each prediction uses the fit
current when it is made, so it never sees its own outcome. Nothing here trades.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import sqlite3
import uuid
from collections.abc import Callable, Iterable
from concurrent.futures import BrokenExecutor, ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from multiprocessing import get_context
from pathlib import Path
from typing import Any

import structlog

from moneymaker.edge import Edge
from moneymaker.opportunities import CENSORINGS, Episode, iso
from moneymaker.survival.km import Curve, fit, steps
from moneymaker.survival.recorder import HORIZON, TickWriter
from moneymaker.survival.strata import ALL, DIMENSIONS, strata

log = structlog.get_logger(__name__)

REFIT_NICE = 10
"""How much lower the refit process's CPU priority is than the trading process's."""
SAMPLE_AGES = (0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0, 1.5, 2.0, 3.0, 4.0, 5.0)
FIT_SQL = (
    "SELECT duration_s, censored, open_cents, seconds_to_close, asset, open_leg "
    "FROM opportunities WHERE horizon = ? AND end_reason IS NOT NULL "
    "AND started_at >= ? AND started_at < ?"
)
FIT_ROW_SQL = (
    "INSERT INTO survival_fits (fit_uid, session_uid, fit_at, window_start, window_end, "
    "stratum, parent, n_episodes, n_terminated, n_censored, n_open, grid_step_s, curve) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
PREDICTION_COLUMNS = (
    "fit_uid", "session_uid", "episode_uid", "predicted_at", "sample_age_s", "age_s",
    "horizon_s", "all_c", "all_se", "all_at_risk", "edge_stratum", "edge_c", "left_stratum",
    "left_c", "asset_stratum", "asset_c", "opener_stratum", "opener_c", "entry_cents",
    "entry_contracts", "arrival_cents", "outcome", "resolved_at",
)
PREDICTION_SQL = (f"INSERT INTO survival_predictions ({', '.join(PREDICTION_COLUMNS)}) "
                  f"VALUES ({', '.join('?' * len(PREDICTION_COLUMNS))})")


@dataclass(frozen=True)
class EngineConfig:
    """Grid, latencies, fit window and the at-risk floor below which a group falls back."""

    step: float = 0.01
    max_age_s: float = 5.0
    pm_latency_s: float = 0.25
    kalshi_latency_s: float = 0.10
    fit_days: float = 7.0
    min_at_risk: int = 30
    refit_min: float = 60.0
    flush_s: float = 1.0
    sample_ages: tuple[float, ...] = SAMPLE_AGES
    valid_since: datetime | None = None

    @property
    def horizons(self) -> tuple[float, float]:
        """Returns the PM-leg and both-legs horizons, rounded up to the grid."""
        l1 = steps(self.pm_latency_s, self.step) * self.step
        l2 = steps(self.pm_latency_s + self.kalshi_latency_s, self.step) * self.step
        return round(l1, 6), round(l2, 6)

    @property
    def t_max(self) -> float:
        """Returns the last grid age a fit covers: the largest age plus both legs and unwind."""
        return self.max_age_s + 2 * self.pm_latency_s + self.kalshi_latency_s


@dataclass
class Fit:
    """The curves of one refit, by stratum key, and the id predictions cite."""

    uid: str
    curves: dict[str, Curve]


@dataclass
class Pending:
    """A prediction waiting for its horizon to pass."""

    values: dict[str, Any]
    target: datetime


@dataclass
class Track:
    """An open 15-minute episode being scored."""

    uid: str
    started_at: datetime
    keys: dict[str, str]
    next_sample: int = 0
    last_cents: float | None = None
    pending: list[Pending] = field(default_factory=list)


def load_durations(db: sqlite3.Connection, start: str, end: str
                   ) -> list[tuple[float, bool, dict[str, str]]]:
    """Returns (duration, terminated, strata) for closed 15-minute episodes started in a window."""
    out = []
    for duration, censored, cents, left, asset, opener in db.execute(
            FIT_SQL, (HORIZON, start, end)):
        out.append((duration, not censored, strata(cents, left, asset, opener)))
    return out


def fit_strata(episodes: Iterable[tuple[float, bool, dict[str, str]]], step: float,
               t_max: float) -> tuple[dict[str, Curve], dict[str, tuple[int, int]]]:
    """Fits one curve per stratum key; returns the curves and (terminated, censored) counts."""
    groups: dict[str, list[tuple[float, bool]]] = {}
    for duration, terminated, keys in episodes:
        for key in keys.values():
            groups.setdefault(key, []).append((duration, terminated))
    curves = {k: fit(v, step, t_max) for k, v in groups.items()}
    counts = {k: (sum(t for _, t in v), sum(not t for _, t in v)) for k, v in groups.items()}
    return curves, counts


def compute_fit(path: Path | str, now: datetime, config: EngineConfig,
                open_now: list[tuple[float, dict[str, str]]], session_uid: str
                ) -> tuple[Fit, list[tuple[str, tuple]]]:
    """Fits every stratum from the database at path; returns the fit and its rows to store.

    open_now holds (age, strata) of episodes open at now, included as censored. The window
    is the last fit_days, starting no earlier than config.valid_since.
    """
    start = now - timedelta(days=config.fit_days)
    if config.valid_since is not None and config.valid_since > start:
        start = config.valid_since
    db = sqlite3.connect(str(path), timeout=5.0)
    try:
        closed = load_durations(db, iso(start), iso(now))
    finally:
        db.close()
    episodes = closed + [(age, False, keys) for age, keys in open_now]
    curves, counts = fit_strata(episodes, config.step, config.t_max)
    uid = uuid.uuid4().hex
    open_counts: dict[str, int] = {}
    for _, keys in open_now:
        for key in keys.values():
            open_counts[key] = open_counts.get(key, 0) + 1
    rows = [(FIT_ROW_SQL, (
        uid, session_uid, iso(now), iso(start), iso(now), key, None if key == ALL else ALL,
        curve.n, counts[key][0], counts[key][1], open_counts.get(key, 0), config.step,
        json.dumps(curve.to_json(), separators=(",", ":")))) for key, curve in curves.items()]
    return Fit(uid, curves), rows


@dataclass
class SurvivalEngine:
    """Predicts, for each open 15-minute episode at fixed sample ages, the chance it lasts
    each order horizon, and records the outcome once the horizon has passed.

    A prediction is made only at the latest sample age an episode has reached when it is
    evaluated, at its actual age, so it never uses knowledge that it survived past a sample.
    A group whose at-risk count is under min_at_risk anywhere in the window falls back to
    the all-episode curve.
    """

    session_uid: str
    db_path: Path | str
    writer: TickWriter
    config: EngineConfig = field(default_factory=EngineConfig)
    active: bool = True
    # Refit in a separate process (the monitor) rather than a worker thread (tests, tools).
    processes: bool = False
    pool: ProcessPoolExecutor | None = None
    current: Fit | None = None
    tracks: dict[str, Track] = field(default_factory=dict)
    rows: list[tuple[str, tuple]] = field(default_factory=list)
    predictions: int = 0
    refits: int = 0
    next_refit: float = 0.0

    def on_evaluate(self, pair, edge: Edge | None, kb, pb, trigger: str | None,
                    now: datetime, episode: Episode | None) -> None:
        """Resolves due predictions of the pair's open episode and makes the next one."""
        if not self.active or episode is None or episode.horizon != HORIZON:
            return
        track = self.tracks.get(episode.uid)
        if track is None:
            opener = episode.open_leg.venue if episode.open_leg else None
            track = Track(episode.uid, episode.started_at,
                          strata(episode.open_cents, episode.seconds_to_close, episode.asset,
                                 opener))
            self.tracks[episode.uid] = track
        self._resolve_due(track, now)
        cents = float(edge.net_per_contract) * 100 if edge is not None else None
        track.last_cents = cents
        age = (now - track.started_at).total_seconds()
        ages = self.config.sample_ages
        reached = track.next_sample
        while reached < len(ages) and ages[reached] <= age + 1e-9:
            reached += 1
        if reached == track.next_sample:
            return
        track.next_sample = reached
        if self.current is not None and edge is not None:
            self._predict(track, ages[reached - 1], age, now, cents, float(edge.contracts))

    def _predict(self, track: Track, sample: float, age: float, now: datetime,
                 cents: float | None, contracts: float) -> None:
        """Queues one pending prediction per horizon for track at its actual age."""
        assert self.current is not None
        base = self.current.curves.get(ALL)
        if base is None:
            return
        for horizon in self.config.horizons:
            got = base.conditional(age, horizon)
            if got is None:
                continue
            c, se, at_risk = got
            values: dict[str, Any] = {
                "fit_uid": self.current.uid, "session_uid": self.session_uid,
                "episode_uid": track.uid, "predicted_at": iso(now), "sample_age_s": sample,
                "age_s": round(age, 4), "horizon_s": horizon, "all_c": round(c, 6),
                "all_se": None if math.isinf(se) else round(se, 6), "all_at_risk": at_risk,
                "entry_cents": cents, "entry_contracts": contracts,
            }
            for dim in DIMENSIONS:
                key, value = self._grouped(track.keys[dim], age, horizon, c)
                values[f"{dim}_stratum"], values[f"{dim}_c"] = key, round(value, 6)
            track.pending.append(Pending(values, now + timedelta(seconds=horizon)))
            self.predictions += 1

    def _grouped(self, key: str, age: float, horizon: float, fallback: float
                 ) -> tuple[str, float]:
        """Returns the stratum used and its C, falling back to all when it is too thin."""
        assert self.current is not None
        curve = self.current.curves.get(key)
        got = curve.conditional(age, horizon) if curve is not None else None
        if got is None or got[2] < self.config.min_at_risk:
            return ALL, fallback
        return key, got[0]

    def _resolve_due(self, track: Track, now: datetime) -> None:
        """Resolves track's predictions whose horizon passed while its episode stayed open."""
        keep = []
        for p in track.pending:
            if p.target < now:
                self._finish(p, "survived", track.last_cents, now)
            else:
                keep.append(p)
        track.pending = keep

    def on_close(self, episode: Episode) -> None:
        """Resolves every prediction of a closed episode against when and why it ended."""
        track = self.tracks.pop(episode.uid, None)
        if track is None or episode.ended_at is None:
            return
        lapsed = "censored" if episode.end_reason in CENSORINGS else "terminated"
        for p in track.pending:
            if p.target < episode.ended_at:
                self._finish(p, "survived", track.last_cents, episode.ended_at)
            else:
                self._finish(p, lapsed, None, episode.ended_at)

    def tick(self, now: datetime) -> None:
        """Resolves predictions whose horizon passed with no book update since."""
        for track in self.tracks.values():
            self._resolve_due(track, now)

    def _finish(self, p: Pending, outcome: str, arrival: float | None, at: datetime) -> None:
        """Queues a resolved prediction row."""
        v = dict(p.values, arrival_cents=arrival, outcome=outcome, resolved_at=iso(at))
        self.rows.append((PREDICTION_SQL, tuple(v.get(c) for c in PREDICTION_COLUMNS)))

    def set_active(self, active: bool, now: datetime) -> None:
        """Turns scoring on or off; turning it off resolves pending predictions as unknown."""
        if self.active and not active:
            self._abandon(now)
        self.active = active

    def _abandon(self, now: datetime) -> None:
        """Resolves every pending prediction as unknown and forgets open episodes."""
        for track in self.tracks.values():
            for p in track.pending:
                self._finish(p, "unknown", None, now)
        self.tracks.clear()

    def _pool(self) -> ProcessPoolExecutor:
        """Returns the refit worker process, starting it on first use."""
        if self.pool is None:
            self.pool = ProcessPoolExecutor(max_workers=1, mp_context=get_context("spawn"),
                                            initializer=os.nice, initargs=(REFIT_NICE,))
        return self.pool

    def close_pool(self) -> None:
        """Stops the refit worker process, if one was started."""
        if self.pool is not None:
            self.pool.shutdown(wait=False, cancel_futures=True)
            self.pool = None

    async def refit(self, now: datetime, open_episodes: Iterable[Episode]) -> None:
        """Fits every stratum and makes it the current fit.

        With processes, the fit runs in a separate low-priority process: its Python work
        then cannot hold the trading process's interpreter lock, which a worker thread does
        (refits stalled the event loop 50-65 ms). Otherwise in a worker thread.
        """
        open_now = [((now - e.started_at).total_seconds(),
                     strata(e.open_cents, e.seconds_to_close, e.asset,
                            e.open_leg.venue if e.open_leg else None))
                    for e in open_episodes if e.horizon == HORIZON]
        args = (self.db_path, now, self.config, open_now, self.session_uid)
        try:
            if self.processes:
                new, rows = await asyncio.get_running_loop().run_in_executor(
                    self._pool(), compute_fit, *args)
            else:
                new, rows = await asyncio.to_thread(compute_fit, *args)
        except Exception as exc:
            log.warning("survival.refit_failed", error=repr(exc)[:300])
            if isinstance(exc, BrokenExecutor):
                self.close_pool()
            return
        self.current = new
        self.refits += 1
        self.rows.extend(rows)
        base = new.curves.get(ALL)
        log.info("survival.refit", fit=new.uid, strata=len(new.curves),
                 episodes=base.n if base else 0)

    async def run(self, open_episodes: Callable[[], Iterable[Episode]],
                  clock: Callable[[], datetime]) -> None:
        """Refits every refit_min minutes and flushes every flush_s, until cancelled."""
        loop = asyncio.get_running_loop()
        while True:
            if loop.time() >= self.next_refit:
                self.next_refit = loop.time() + self.config.refit_min * 60
                await self.refit(clock(), list(open_episodes()))
            await self.flush()
            await asyncio.sleep(self.config.flush_s)

    async def flush(self) -> None:
        """Writes queued fit and prediction rows through the worker thread."""
        if not self.rows:
            return
        rows, self.rows = self.rows, []
        try:
            await asyncio.to_thread(self.writer.write, [], rows)
        except Exception as exc:
            log.warning("survival.engine_write_failed", rows=len(rows), error=repr(exc)[:300])

    async def stop(self, now: datetime) -> None:
        """Resolves pending predictions as unknown, flushes, and closes the writer."""
        self._abandon(now)
        self.close_pool()
        await self.flush()
        self.writer.close()

    def heartbeat(self) -> dict[str, Any]:
        """Returns the engine's counters for the heartbeat log."""
        return {"survival_predictions": self.predictions, "survival_refits": self.refits,
                "survival_scoring": len(self.tracks)}
