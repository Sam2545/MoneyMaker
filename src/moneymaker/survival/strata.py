"""Groups of episodes that get their own survival curve, one dimension at a time."""

from __future__ import annotations

ALL = "all"
DIMENSIONS = ("edge", "left", "asset", "opener")


def edge_bucket(cents: float | None) -> str:
    """Returns the opening edge bucket in cents per contract."""
    if cents is None:
        return "unknown"
    if cents < 1:
        return "0-1c"
    if cents < 2:
        return "1-2c"
    return "2-5c" if cents < 5 else "5c+"


def left_bucket(seconds: float | None) -> str:
    """Returns the time-to-close bucket at open."""
    if seconds is None:
        return "unknown"
    if seconds < 300:
        return "0-5m"
    return "5-10m" if seconds < 600 else "10m+"


def strata(open_cents: float | None, seconds_to_close: float | None, asset: str | None,
           opener: str | None) -> dict[str, str]:
    """Returns the stratum key of an episode in each dimension, plus all."""
    return {
        ALL: ALL,
        "edge": f"edge:{edge_bucket(open_cents)}",
        "left": f"left:{left_bucket(seconds_to_close)}",
        "asset": f"asset:{asset or 'unknown'}",
        "opener": f"opener:{opener or 'unknown'}",
    }
