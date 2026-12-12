"""Kaplan-Meier survival of episode durations on a fixed grid, with at-risk counts."""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

EPS = 1e-9


def steps(seconds: float, step: float) -> int:
    """Returns seconds as a whole number of grid steps, rounding up."""
    return max(0, math.ceil(seconds / step - EPS))


@dataclass(frozen=True)
class Curve:
    """Kaplan-Meier estimate of P(duration >= t) at t = j * step for j = 0 .. len(s) - 1.

    at_risk[j] counts episodes with duration >= t_j; terminated[j] and censored[j] count
    those ending in [t_j, t_j+1) by a termination or a censoring. greenwood[j] is the
    running sum of d / (n (n - d)) over intervals before j.
    """

    step: float
    at_risk: tuple[int, ...]
    terminated: tuple[int, ...]
    censored: tuple[int, ...]
    s: tuple[float, ...]
    greenwood: tuple[float, ...]

    @property
    def n(self) -> int:
        """Returns the number of episodes in the fit."""
        return self.at_risk[0] if self.at_risk else 0

    def survival(self, t: float) -> float:
        """Returns S(t), with t rounded up to the grid and held at the last point beyond it."""
        return self.s[min(steps(t, self.step), len(self.s) - 1)]

    def conditional(self, age: float, horizon: float) -> tuple[float, float, int] | None:
        """Returns (C, standard error, smallest at-risk count) for surviving horizon past age.

        C = S(age + horizon) / S(age) with both rounded up to the grid. Returns None when
        age + horizon is past the grid or nobody was at risk at age.
        """
        i, k = steps(age, self.step), steps(horizon, self.step)
        if i + k >= len(self.s) or self.s[i] <= 0:
            return None
        c = self.s[i + k] / self.s[i]
        var = self.greenwood[i + k] - self.greenwood[i]
        se = c * math.sqrt(var) if math.isfinite(var) else math.inf
        return c, se, min(self.at_risk[i:i + k + 1])

    def to_json(self) -> dict[str, object]:
        """Returns the counts that reproduce the curve, trimmed after the last episode."""
        last = max((j for j, n in enumerate(self.at_risk) if n), default=-1) + 1
        return {"step": self.step, "at_risk": list(self.at_risk[:last]),
                "terminated": list(self.terminated[:last]),
                "censored": list(self.censored[:last])}


def from_counts(step: float, at_risk: list[int], terminated: list[int], censored: list[int],
                points: int | None = None) -> Curve:
    """Rebuilds a curve from stored counts, padding to points with nobody at risk."""
    points = max(points or 0, len(at_risk))
    pad = points - len(at_risk)
    at_risk = list(at_risk) + [0] * pad
    terminated = list(terminated) + [0] * pad
    censored = list(censored) + [0] * pad
    return _curve(step, at_risk, terminated, censored)


def _curve(step: float, at_risk: list[int], ends_t: list[int], ends_c: list[int]) -> Curve:
    """Returns the curve for per-interval at-risk, termination and censoring counts."""
    points = len(at_risk)
    s = [1.0] * points
    gw = [0.0] * points
    for j in range(points - 1):
        n, d = at_risk[j], ends_t[j]
        s[j + 1] = s[j] * (1 - d / n) if n else s[j]
        if n and d:
            gw[j + 1] = gw[j] + (d / (n * (n - d)) if n > d else math.inf)
        else:
            gw[j + 1] = gw[j]
    return Curve(step, tuple(at_risk), tuple(ends_t), tuple(ends_c), tuple(s), tuple(gw))


def fit(durations: Iterable[tuple[float, bool]], step: float, t_max: float) -> Curve:
    """Fits Kaplan-Meier on a grid from (duration seconds, terminated) pairs up to t_max."""
    points = steps(t_max, step) + 1
    ends_t = [0] * points
    ends_c = [0] * points
    beyond = 0
    for duration, terminated in durations:
        j = max(0, math.floor(duration / step + EPS))
        if j >= points:
            beyond += 1
        elif terminated:
            ends_t[j] += 1
        else:
            ends_c[j] += 1
    at_risk = [0] * points
    running = beyond
    for j in range(points - 1, -1, -1):
        running += ends_t[j] + ends_c[j]
        at_risk[j] = running
    return _curve(step, at_risk, ends_t, ends_c)
