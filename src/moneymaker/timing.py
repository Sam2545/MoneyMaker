from __future__ import annotations

import random
import time

RESERVOIR_SIZE = 4096
"""Samples kept per interval: enough for a steady 99th percentile, cheap to sort."""


class Reservoir(list):
    """A list that keeps a uniform random sample of at most size of the values appended.

    Per-update timings run to 90,000 a minute in busy markets; keeping and sorting them all
    for each heartbeat percentile held the event loop 150 ms or more. Past size, each new
    value replaces a random kept one with probability size / seen (Algorithm R), so the kept
    values stay an unbiased sample and percentiles of it estimate those of everything seen.
    """

    def __init__(self, size: int = RESERVOIR_SIZE, rng: random.Random | None = None) -> None:
        """Starts empty, keeping at most size values."""
        super().__init__()
        self.size = size
        self.seen = 0
        self._rng = rng or random.Random()

    def append(self, value: float) -> None:  # type: ignore[override]
        """Counts value and keeps it while there is room, else replaces a kept one at random."""
        self.seen += 1
        if len(self) < self.size:
            super().append(value)
            return
        j = int(self._rng.random() * self.seen)  # randrange costs 4x as much per update
        if j < self.size:
            self[j] = value


class Stopwatch:
    """Records wall-clock milliseconds between successive laps."""

    def __init__(self) -> None:
        """Starts timing now."""
        self.laps: dict[str, float] = {}
        self._last = time.perf_counter()

    def lap(self, name: str) -> float:
        """Records the milliseconds since the previous lap under name and returns them."""
        now = time.perf_counter()
        ms = round((now - self._last) * 1000, 1)
        self.laps[name] = ms
        self._last = now
        return ms
