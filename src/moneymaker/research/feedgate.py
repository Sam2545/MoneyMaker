"""The paper trader's feed gate, rebuilt from the tape (monitor.Monitor.behind).

Live, a venue's feed counts as behind while its newest newly stamped message was read more than
the lag limit late (PAPER_MAX_*_FEED_LAG_MS), and for a cooldown after each breach
(monitor.FeedCooldown, PAPER_FEED_COOLDOWN_*); trades are refused meanwhile. Here every taped
state whose exchange stamp changed is one message of its venue, run through the same
FeedCooldown, so the replay refuses an entry exactly when those messages say the live trader
would have.

Limits of the rebuild: the tape covers recorded episodes only (survival_record_age_s around
each), so a breach between recordings, or in the first moments of one, is not seen; the
silence limit cannot be checked (a quiet tape is not a quiet feed). The gate therefore refuses
at most as often as the live one.
"""
from __future__ import annotations

import bisect
from dataclasses import dataclass, field
from datetime import UTC, datetime

from moneymaker.monitor import BACKLOG_MAX_MS, FeedCooldown
from moneymaker.research.tape import Episode


@dataclass(frozen=True)
class GateLimits:
    """The live gate's settings: lag limits per venue in ms (0 = off) and the cooldown."""

    pm_lag_ms: float = 400.0
    k_lag_ms: float = 150.0
    factor: float = 3.0
    min_ms: float = 300.0
    max_ms: float = 2000.0

    @classmethod
    def from_settings(cls) -> GateLimits:
        from moneymaker.config import get_settings

        s = get_settings()
        return cls(s.paper_max_pm_feed_lag_ms, s.paper_max_kalshi_feed_lag_ms,
                   s.paper_feed_cooldown_factor, s.paper_feed_cooldown_min_ms,
                   s.paper_feed_cooldown_max_ms)


@dataclass
class VenueFeed:
    """One venue's taped messages: times, lags (s), and the cooldown end after each breach."""

    times: list[float] = field(default_factory=list)
    lags: list[float] = field(default_factory=list)
    breach_times: list[float] = field(default_factory=list)
    hold_until: list[float] = field(default_factory=list)    # running max, per breach


@dataclass
class FeedGate:
    """Answers whether the live trader would have counted a feed as behind at a time."""

    limits: GateLimits
    feeds: dict[str, VenueFeed]

    def behind(self, t: float) -> str | None:
        """Returns the venue whose feed was behind at t, or None."""
        for venue, f in self.feeds.items():
            limit = self.limit_s(venue)
            i = bisect.bisect_right(f.times, t) - 1
            if limit and i >= 0 and f.lags[i] > limit:
                return venue
            j = bisect.bisect_right(f.breach_times, t) - 1
            if j >= 0 and f.hold_until[j] > t:
                return venue
        return None

    def limit_s(self, venue: str) -> float:
        return (self.limits.pm_lag_ms if venue == "pm" else self.limits.k_lag_ms) / 1000

    def open_lags(self, venue: str) -> list[float]:
        """Returns the venue's taped lags (s) read while the gate was open: the lags a trade
        the gate lets through can meet."""
        f = self.feeds.get(venue)
        if f is None:
            return []
        return [lag for t, lag in zip(f.times, f.lags, strict=True)
                if self.behind(t - 1e-9) is None and lag <= (self.limit_s(venue) or lag)]


def build(episodes: list[Episode], limits: GateLimits) -> FeedGate:
    """Collects every newly stamped message on the episodes' tapes and replays the cooldown."""
    msgs: dict[str, set[tuple[float, float]]] = {"pm": set(), "kalshi": set()}
    seen = set()
    for e in episodes:
        if id(e.tape) in seen:
            continue
        seen.add(id(e.tape))
        prev_k = prev_pm = None
        for s in e.tape.states:
            if s.k_exchange_t is not None and s.k_exchange_t != prev_k:
                msgs["kalshi"].add((s.t, s.t - s.k_exchange_t))
            if s.pm_exchange_t is not None and s.pm_exchange_t != prev_pm:
                msgs["pm"].add((s.t, s.t - s.pm_exchange_t))
            prev_k, prev_pm = s.k_exchange_t, s.pm_exchange_t
    cooldown = FeedCooldown({"pm": limits.pm_lag_ms, "kalshi": limits.k_lag_ms}, {},
                            factor=limits.factor, min_s=limits.min_ms / 1000,
                            max_s=limits.max_ms / 1000)
    feeds = {}
    for venue, items in msgs.items():
        f = VenueFeed()
        for t, lag in sorted(items):
            if lag * 1000 > BACKLOG_MAX_MS:     # live ignores these too: not a read backlog
                continue
            f.times.append(t)
            f.lags.append(lag)
            if limits.factor <= 0:
                continue
            before = cooldown.breaches
            now = datetime.fromtimestamp(t, UTC)
            cooldown.observe(venue, now, lag_ms=lag * 1000)
            if cooldown.breaches > before:
                until = cooldown.until[venue].timestamp()
                f.breach_times.append(t)
                f.hold_until.append(max(until, f.hold_until[-1] if f.hold_until else until))
        feeds[venue] = f
    return FeedGate(limits, feeds)
