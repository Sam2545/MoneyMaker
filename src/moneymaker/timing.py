from __future__ import annotations

import time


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
