"""Order latency and feed lag for replays (docs/RESEARCH.md 3.1).

Order round trips come from the hourly latency probes (latency_probes.samples_ms): `probe` draws
one of the samples of the latest probe run at or before the trade (as live paper trading does),
`quantile` uses one quantile of every sample in the window, and `fixed` uses given numbers.
Feed lag (how far our view of a book trails the exchange) is a quantile of the taped lags.
"""
from __future__ import annotations

import bisect
import json
import random
import sqlite3
from dataclasses import dataclass, field

from moneymaker.research.tape import ts, utc_text

VENUES = ("kalshi", "polymarket_us")


def quantile(values: list[float], q: float) -> float:
    """Returns the q quantile of values (nearest rank), or 0 for no values."""
    if not values:
        return 0.0
    v = sorted(values)
    return v[min(len(v) - 1, max(0, round(q * (len(v) - 1))))]


@dataclass
class ProbeRuns:
    """Each venue's probe runs in time order, as (time, samples in seconds)."""

    runs: dict[str, list[tuple[float, list[float]]]] = field(default_factory=dict)
    idle: dict[str, list[tuple[float, float]]] = field(default_factory=dict)

    @classmethod
    def load(cls, db: sqlite3.Connection) -> ProbeRuns:
        """Reads every probe run; a run without samples counts as one sample at its median."""
        out = cls({v: [] for v in VENUES}, {v: [] for v in VENUES})
        cols = {r[1] for r in db.execute("PRAGMA table_info(latency_probes)")}
        idle_col = "idle_ms" if "idle_ms" in cols else "NULL"
        for at, venue, median, samples, idle in db.execute(
                f"SELECT at, venue, median_ms, samples_ms, {idle_col} FROM latency_probes "
                "ORDER BY at"):
            if venue not in out.runs:
                continue
            ms = json.loads(samples) if samples else [median]
            out.runs[venue].append((ts(at), [m / 1000 for m in ms]))
            if idle is not None:
                out.idle[venue].append((ts(at), idle / 1000))
        return out

    def idle_samples(self, venue: str, since: float, until: float) -> list[float]:
        """Returns the cold-connection round trips (each probe's order after 150 s idle) in
        [since, until], or all of them if none fall there."""
        rows = self.idle.get(venue) or []
        inside = [s for at, s in rows if since <= at <= until]
        return inside or [s for _, s in rows]

    def run_at(self, venue: str, t: float) -> list[float]:
        """Returns the samples of the latest run at or before t (the earliest run if none)."""
        runs = self.runs.get(venue) or []
        if not runs:
            raise ValueError(f"no latency probes for {venue}")
        i = bisect.bisect_right([r[0] for r in runs], t) - 1
        return runs[max(i, 0)][1]

    def samples(self, venue: str, since: float, until: float) -> list[float]:
        """Returns every sample from runs in [since, until], or all of them if none fall there."""
        runs = self.runs.get(venue) or []
        inside = [s for at, ss in runs if since <= at <= until for s in ss]
        return inside or [s for _, ss in runs for s in ss]


@dataclass(frozen=True)
class LatencyModel:
    """How each replayed trade gets its PM and Kalshi round trips, in seconds.

    mode: probe (a random sample of the probe run before the trade), quantile (q of all samples
    in the window), idle (the median cold-connection round trip in the window), or fixed
    (pm_s, k_s).
    """

    mode: str = "probe"
    q: float = 0.5
    pm_s: float = 0.07
    k_s: float = 0.015

    @classmethod
    def parse(cls, text: str) -> LatencyModel:
        """Parses `probe`, `p50`/`p90`/`p99`, or `PM_MS,K_MS` (fixed milliseconds)."""
        if text in ("probe", "idle"):
            return cls(text)
        if text.startswith("p") and text[1:].isdigit():
            return cls("quantile", q=int(text[1:]) / 100)
        pm, k = (float(x) / 1000 for x in text.split(","))
        return cls("fixed", pm_s=pm, k_s=k)

    def label(self) -> str:
        """Returns the model as written on the command line."""
        if self.mode in ("probe", "idle"):
            return self.mode
        if self.mode == "quantile":
            return f"p{round(self.q * 100)}"
        return f"{self.pm_s * 1000:g},{self.k_s * 1000:g}"


@dataclass
class Latencies:
    """Draws (pm_s, k_s) for trades under a LatencyModel."""

    model: LatencyModel
    probes: ProbeRuns
    since: float
    until: float
    _fixed: tuple[float, float] | None = None

    def __post_init__(self) -> None:
        """Works out the fixed pair for the quantile and fixed modes."""
        if self.model.mode == "fixed":
            self._fixed = (self.model.pm_s, self.model.k_s)
        elif self.model.mode == "quantile":
            pm = self.probes.samples("polymarket_us", self.since, self.until)
            k = self.probes.samples("kalshi", self.since, self.until)
            self._fixed = (quantile(pm, self.model.q), quantile(k, self.model.q))
        elif self.model.mode == "idle":
            pm = self.probes.idle_samples("polymarket_us", self.since, self.until)
            k = self.probes.idle_samples("kalshi", self.since, self.until)
            if not pm or not k:
                raise ValueError("no idle (cold connection) probe times recorded")
            self._fixed = (quantile(pm, 0.5), quantile(k, 0.5))

    def draw(self, t: float, rng: random.Random) -> tuple[float, float]:
        """Returns (pm_s, k_s) for a trade decided at t."""
        if self._fixed is not None:
            return self._fixed
        return (rng.choice(self.probes.run_at("polymarket_us", t)),
                rng.choice(self.probes.run_at("kalshi", t)))


def window_text(since: float, until: float) -> str:
    """Returns a window as UTC text, for printing."""
    return f"{utc_text(since)[:16]} to {utc_text(until)[:16]} UTC"
