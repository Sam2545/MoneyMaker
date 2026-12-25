from __future__ import annotations

import asyncio
import contextlib
import gc
import os
import signal
import sqlite3
import subprocess
import sys
import time
import uuid
from collections import defaultdict, deque
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import cached_property
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import structlog

from moneymaker.config import Settings, get_settings
from moneymaker.edge import Edge
from moneymaker.execution.entry_rules import rule_text
from moneymaker.execution.horizons import classify, settles_at
from moneymaker.fees import FeeModel
from moneymaker.fees import fee_model as make_fee_model
from moneymaker.matching.autoapprove import rules_assets
from moneymaker.matching.review import template as series_template
from moneymaker.matching.store import MatchStore, Routed, opportunities_between, run_read_only
from moneymaker.matching.templates import TemplateMatcher, TemplateRun, price_edge
from moneymaker.models import Market, Venue
from moneymaker.opportunities import (
    MERGE_GAP_S,
    MIN_SECONDS,
    Episode,
    EpisodeTracker,
    LegTiming,
    TimingPart,
    iso,
    local_day_bounds,
    render_text,
    row_timing,
    summarize,
    write_daily,
)
from moneymaker.orderbook import OrderBook
from moneymaker.timing import Reservoir, Stopwatch
from moneymaker.venues.kalshi.client import KalshiClient
from moneymaker.venues.polymarket_us.client import PolymarketUSClient

log = structlog.get_logger(__name__)

MONITORED = ("approved_equivalent", "auto_approved", "approved_implication")
HEARTBEAT_S = 60.0
TICK_S = 1.0
HEARTBEAT_PATH = Path("data/monitor.heartbeat")
STATUS_PATH = Path("data/status.txt")


def touch_heartbeat(path: Path, when: datetime) -> None:
    """Writes when to path as an ISO timestamp, ignoring filesystem errors."""
    with contextlib.suppress(OSError):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{iso(when)}\n")
STREAM_RETRY_S = 5.0

BookKey = tuple[str, str]


@dataclass(frozen=True)
class MonitoredPair:
    """An approved pair being watched: both markets, its stored routing, asset and template."""

    kalshi: Market
    pm: Market
    status: str
    routed: Routed
    asset: str
    template: str

    @property
    def key(self) -> tuple[str, str]:
        """Returns the (kalshi id, pm id) key of the pair."""
        return self.kalshi.venue_market_id, self.pm.venue_market_id

    @cached_property
    def settles(self) -> datetime | None:
        """Returns the earlier of the two markets' close times."""
        return settles_at(self.kalshi, self.pm)

    def closes_by(self, now: datetime) -> bool:
        """Returns True when either market's close time is at or before now."""
        return any(
            m.close_time is not None and m.close_time <= now for m in (self.kalshi, self.pm)
        )


@dataclass
class Rollover:
    """Asks for an early refresh when a watched market closes, until its series has a successor.

    A series is a pair's (asset, template), such as BTC's 15-minute market. Once one of its
    pairs closes, a refresh is due at once, then every fast_s for the first fast_window_s and
    every retry_s after that, until the watched pairs include an open pair of that series again
    or window_s has passed. Kalshi lists a 15-minute market's successor only a few seconds after
    the close, so the fast retries catch it within a few seconds instead of at the next
    scheduled refresh. Series that never get a successor only cost refreshes for window_s.
    """

    fast_s: float = 3.0
    fast_window_s: float = 30.0
    retry_s: float = 15.0
    window_s: float = 180.0
    chasing: dict[tuple[str, str], float] = field(default_factory=dict)
    last_at: float = float("-inf")

    def due(self, pairs: Iterable[MonitoredPair], wall: datetime, now: float) -> bool:
        """Returns True when an early refresh should start, given the watched pairs, the wall
        time and the loop time now."""
        open_series = set()
        for p in pairs:
            series = (p.asset, p.template)
            if p.closes_by(wall):
                self.chasing.setdefault(series, now)
            else:
                open_series.add(series)
        for series, since in list(self.chasing.items()):
            if series in open_series or now - since >= self.window_s:
                del self.chasing[series]
        if not self.chasing:
            return False
        newest = max(self.chasing.values())
        every = self.fast_s if now - newest < self.fast_window_s else self.retry_s
        return now - self.last_at >= every

    def started(self, now: float) -> None:
        """Notes that a refresh started at loop time now."""
        self.last_at = now


SWITCH_INTERVAL_S = 0.001
"""How long a worker thread (summary, journal and survival writers) may hold the interpreter
lock while the event loop waits for it; Python's default is 5 ms."""

REFRESH_WAIT_S = 10.0
"""Longest a refresh step waits for live trades in flight to end before running anyway."""

REFRESH_BLOCKING = ("store_markets_ms", "index_ms", "approve_ms", "set_pairs_ms", "freeze_ms")
"""Refresh steps that still run on the event loop; matching, loading pairs and the summary
run on worker threads, so their laps are wall time that does not hold the loop."""


@dataclass
class HeapFreezer:
    """Freezes the garbage collector's tracked objects after each refresh, with a cap.

    The pairs, markets and books a refresh builds live for hours; frozen objects are skipped by
    every later collection, which shortens the collector's pauses on the event loop. Garbage
    still in a reference cycle when it is frozen is never collected, so once the process's
    resident memory passes limit_ratio times the first reading (and grew by at least
    min_growth bytes), the next freeze unfreezes, runs one full collection and freezes again,
    taking the new reading as the base.

    Growth is read from the process's memory size, not gc.get_freeze_count(): that call walks
    every frozen object while holding the interpreter (about 20 ms for 165,000 objects on the
    server, longer for the live process), which stalled the event loop at every refresh.
    gc.freeze() itself only links lists and costs nothing.
    """

    limit_ratio: float = 2.0
    min_growth: int = 200 * 2**20
    baseline: int | None = None
    collector: Any = gc
    size: Callable[[], int] | None = None

    def rss(self) -> int:
        """Returns the process's resident memory in bytes (peak where current is unknown)."""
        if self.size is not None:
            return self.size()
        return resident_bytes()

    def freeze(self) -> tuple[int, bool]:
        """Freezes the heap and returns the resident bytes and whether it collected first."""
        c = self.collector
        c.freeze()
        size = self.rss()
        if self.baseline is None:
            self.baseline = size
            return size, False
        if size <= max(self.baseline * self.limit_ratio, self.baseline + self.min_growth):
            return size, False
        c.unfreeze()
        c.collect()
        c.freeze()
        self.baseline = self.rss()
        return self.baseline, True


def resident_bytes() -> int:
    """Returns this process's resident memory in bytes: /proc/self/statm on Linux, the peak
    from getrusage elsewhere. Reading it takes microseconds."""
    try:
        pages = int(Path("/proc/self/statm").read_text().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak if sys.platform == "darwin" else peak * 1024


def code_version() -> str | None:
    """Returns the checked-out git commit, with a -dirty suffix for local edits, or None."""
    try:
        commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True,
                                text=True, timeout=2, check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"],
                               capture_output=True, text=True, timeout=2).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    return f"{commit}-dirty" if dirty else commit


def horizon_name(seconds_left: float | None) -> str:
    """Returns the horizon class name for the seconds left until a pair's earlier close."""
    return classify(None if seconds_left is None else timedelta(seconds=seconds_left)).name


def load_pairs(db: sqlite3.Connection, run: TemplateRun, now: datetime) -> list[MonitoredPair]:
    """Returns monitored-status pairs whose markets are both open in the run and not closed.

    db needs sqlite3.Row rows; it may be a worker thread's own read-only connection.
    """
    rows = db.execute(
        f"SELECT * FROM matches WHERE status IN ({','.join('?' * len(MONITORED))})", MONITORED
    )
    out = []
    for row in rows:
        k = run.markets.get(("kalshi", row["kalshi_id"]))
        p = run.markets.get(("pm", row["pm_id"]))
        if k is None or p is None:
            continue
        routed = Routed(row["status"], row["relation"], row["polarity"], row["direction"])
        pair = MonitoredPair(
            k, p, row["status"], routed, ",".join(sorted(rules_assets(k.rules))) or "-",
            series_template(row["kalshi_id"], row["pm_id"]),
        )
        if not pair.closes_by(now):
            out.append(pair)
    return out


StreamFactory = Callable[[Sequence[str]], AsyncIterator[OrderBook]]


def leg_timing(venue: str, book: OrderBook | None) -> LegTiming | None:
    """Returns the book's exchange and receive times for venue, or None without a book."""
    if book is None:
        return None
    return LegTiming(venue, book.exchange_ts, book.updated_ts)


class Monitor:
    """Streams both legs of every approved pair and records fee-adjusted opportunity episodes."""

    def __init__(
        self,
        store: MatchStore,
        fee_model: FeeModel | None = None,
        *,
        min_edge_per_contract: Decimal = Decimal("0.002"),
        log_dir: Path = Path("data/logs"),
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        session_uid: str | None = None,
        feed_stale_s: float | None = 10.0,
        record_episodes: bool = True,
    ) -> None:
        """Stores the store, fee model, pricing threshold, summary directory, clock and session.

        feed_stale_s is how long a venue may send no book update before all its books are
        treated as stale; None turns the guard off. Without record_episodes closed episodes
        are not written or logged (the live process, live_process.py, leaves that to the
        monitor and keeps database writes off its event loop).
        """
        self.store = store
        self.fee_model = fee_model or make_fee_model()
        self.min_edge_per_contract = min_edge_per_contract
        self.log_dir = log_dir
        self.clock = clock
        self.pairs: dict[tuple[str, str], MonitoredPair] = {}
        self.by_book: dict[BookKey, list[MonitoredPair]] = defaultdict(list)
        self.books: dict[BookKey, OrderBook] = {}
        self.feed_stale_s = feed_stale_s
        self.venue_seen: dict[str, datetime] = {}
        self.stale: dict[str, datetime] = {}
        self.stale_events = 0
        self.tracker = EpisodeTracker(
            self._store_episode if record_episodes else self._drop_episode, session_uid)
        self.updates = 0
        self.evaluations = 0
        self.errors = 0
        self.on_edge: Callable[[MonitoredPair, Edge, datetime, datetime], None] | None = None
        # Paper's Polymarket clock checks, offered every PM book update.
        self.pm_clocks: list = []
        self.evaluate_listeners: list[Callable[..., None]] = []
        self.watchers: list[Callable[[tuple[str, str]], bool]] = []
        self.top_seen: dict[BookKey, tuple] = {}
        self.skipped = 0
        self.close_listeners: list[Callable[[Episode], None]] = []
        self.book_s = 0.0
        self.book_max_s = 0.0
        self.book_samples: list[float] = Reservoir()
        self.last_book_at: dict[str, datetime] = {}
        self.venue_gap_max_s: dict[str, float] = {}
        self.listen_s = 0.0
        self.feed_lag_ms: dict[str, list[float]] = defaultdict(Reservoir)
        self.last_feed_lag_ms: dict[str, float] = {}
        # Each venue's recent (read at, lag ms) for feed_at(): the journal's lag at a trade.
        self.lag_tape: dict[str, deque] = defaultdict(lambda: deque(maxlen=LAG_TAPE_N))
        self.feed_cooldown: FeedCooldown | None = None
        # Book messages applied per book this session; the survival recorder stores them.
        self.book_updates: dict[BookKey, int] = defaultdict(int)
        self.books_added_at: datetime | None = None
        self.last_exchange: dict[tuple[str, str], datetime] = {}
        self.status_path = STATUS_PATH
        self.day_episodes = DayEpisodes()
        self.summary_laps: dict[str, float] = {}
        self.paper_active = False
        self.paper_latency_ms: dict[Venue, float] = {}
        self.paper_latency_probed: datetime | None = None
        self.paper_latency_sampled = False
        self.shadow_age_s: float | None = None
        self.started_at = clock()
        self.status_window = timedelta(hours=2)
        self.entry_age_s: float | None = None
        self.entry_rule: str | None = None
        # "live" or "dry-run" while a live trader runs, and its cash status lines.
        self.live_mode: str | None = None
        self.live_lines: list[str] = []
        self.live_since: datetime | None = None
        self.episodes_valid_since: datetime | None = None

    def _store_episode(self, episode: Episode) -> None:
        """Hands a closed episode to the close listeners, then writes it to the opportunities
        table and logs it. Listeners run first so the row carries what they set, such as
        record_status."""
        self.forget_tops(episode.kalshi_id, episode.pm_id)
        for listener in self.close_listeners:
            try:
                listener(episode)
            except Exception as exc:
                log.warning("monitor.on_close_failed", pair=episode.kalshi_id,
                            error=repr(exc)[:200])
        row = episode.row()
        self.store.add_opportunity(row, episode.path_row())
        log.info("monitor.episode", pair=f"{row['kalshi_id']} / {row['pm_id']}",
                 label=row["label"], duration_s=round(row["duration_s"], 2),
                 max_net=round(row["max_net"], 2), max_contracts=row["max_contracts"],
                 max_cents=round(row["max_cents_per_contract"], 2))

    def _drop_episode(self, episode: Episode) -> None:
        """Forgets a closed episode's books' best levels and hands it to the close listeners,
        without writing or logging it."""
        self.forget_tops(episode.kalshi_id, episode.pm_id)
        for listener in self.close_listeners:
            try:
                listener(episode)
            except Exception as exc:
                log.warning("monitor.on_close_failed", pair=episode.kalshi_id,
                            error=repr(exc)[:200])

    def set_pairs(self, pairs: Sequence[MonitoredPair]) -> tuple[set[str], set[str]]:
        """Replaces the watched pairs, closing episodes of dropped ones; returns needed ids.

        Returns the Kalshi tickers and PM slugs whose books the pairs need.
        """
        now = self.clock()
        new = {p.key: p for p in pairs}
        for key in set(self.pairs) - set(new):
            gone = self.pairs[key].closes_by(now)
            self.tracker.close(key, now, reason="market_closed" if gone else "pair_removed")
        self.pairs = new
        self.top_seen = {}
        old_books = set(self.by_book)
        self.by_book = defaultdict(list)
        for p in pairs:
            self.by_book[("kalshi", p.kalshi.venue_market_id)].append(p)
            self.by_book[("pm", p.pm.venue_market_id)].append(p)
        if set(self.by_book) - old_books:
            self.books_added_at = now
        for key in set(self.books) - set(self.by_book):
            del self.books[key]
        return ({p.kalshi.venue_market_id for p in pairs}, {p.pm.venue_market_id for p in pairs})

    def on_book(self, venue: str, book: OrderBook) -> None:
        """Records a book update and re-evaluates every pair that uses the book.

        Adds the time spent to book_s and keeps the slowest single update in book_max_s.
        """
        t0 = time.perf_counter()
        key = (venue, book.venue_market_id)
        self.updates += 1
        self.book_updates[key] += 1
        seen = self.clock()
        prev = self.last_book_at.get(venue)
        gap_ms = lag_ms = None
        if prev is not None:
            gap = (seen - prev).total_seconds()
            self.venue_gap_max_s[venue] = max(self.venue_gap_max_s.get(venue, 0.0), gap)
            # A gap across a change of watched markets, as at a 15-minute rollover while the
            # new markets are listed and subscribed, is expected quiet, not a feed breach.
            if self.books_added_at is None or not prev < self.books_added_at <= seen:
                gap_ms = gap * 1000
        self.last_book_at[venue] = seen
        self.venue_seen[venue] = seen
        if venue in self.stale:
            since = self.stale.pop(venue)
            log.info("monitor.feed_resumed", venue=venue,
                     silent_s=round((self.venue_seen[venue] - since).total_seconds(), 1))
        self.books[key] = book
        if venue == "pm":
            for clock in self.pm_clocks:
                if clock.pending:
                    clock.observe(book)
        xts = book.exchange_ts
        if xts is not None and book.updated_ts is not None and xts != self.last_exchange.get(key):
            self.last_exchange[key] = xts
            lag = (book.updated_ts - xts).total_seconds() * 1000
            self.feed_lag_ms[venue].append(lag)
            if lag <= BACKLOG_MAX_MS:
                self.last_feed_lag_ms[venue] = lag_ms = lag
                self.lag_tape[venue].append((seen, lag))
        if self.feed_cooldown is not None:
            self.feed_cooldown.observe(venue, seen, lag_ms, gap_ms)
        pairs = self.by_book.get(key, ())
        if self.needs_evaluation(key, book, pairs):
            for pair in pairs:
                self.evaluate(pair, trigger=venue)
        else:
            self.skipped += 1
        spent = time.perf_counter() - t0
        self.book_s += spent
        self.book_max_s = max(self.book_max_s, spent)
        self.book_samples.append(spent)

    def forget_tops(self, kalshi_id: str, pm_id: str) -> None:
        """Drops the remembered best levels of both books, so their next update is evaluated."""
        self.top_seen.pop(("kalshi", kalshi_id), None)
        self.top_seen.pop(("pm", pm_id), None)

    def needs_evaluation(self, key: BookKey, book: OrderBook,
                         pairs: Sequence[MonitoredPair]) -> bool:
        """Returns False when a book update cannot change anything the pairs on it track.

        Most updates change levels behind the best price on each side; with no episode open
        and no recording running on any of the book's pairs, only a change to the best YES or
        NO price or size (or to sync) can start an edge, so the evaluation is skipped. While
        an episode is open every update is evaluated, keeping its path exact.
        """
        top = (book.synced, book.best_bid(), book.best_ask())
        if self.top_seen.get(key) != top:
            self.top_seen[key] = top
            return True
        for pair in pairs:
            if pair.key in self.tracker.open:
                return True
            if any(watching(pair.key) for watching in self.watchers):
                return True
        return False

    def evaluate(self, pair: MonitoredPair, trigger: str | None = None) -> Edge | None:
        """Recomputes a pair's edge from its synced books and feeds it to the episode tracker.

        trigger is the venue whose book update caused the evaluation. Errors are logged and
        close the pair's episode.
        """
        now = self.clock()
        kb = self.books.get(("kalshi", pair.kalshi.venue_market_id))
        pb = self.books.get(("pm", pair.pm.venue_market_id))
        edge = None
        reason: str | None = "book_unsynced"
        if kb is not None and pb is not None and kb.synced and pb.synced:
            reason = "market_closed"
            if self.stale_feed(now) is not None:
                reason = "feed_stale"
            elif not pair.closes_by(now):
                reason = None
                try:
                    edge = price_edge(pair.status, pair.routed, pair.kalshi, pair.pm, kb, pb,
                                      self.fee_model, self.min_edge_per_contract)
                except Exception as exc:
                    self.errors += 1
                    reason = "price_error"
                    log.warning("monitor.price_error", pair=pair.key, error=repr(exc)[:200])
            self.evaluations += 1
        if reason is not None:
            # Blocked (unsynced, stale, closed, error): the next update must be evaluated
            # even if it brings back the same best prices.
            self.forget_tops(pair.kalshi.venue_market_id, pair.pm.venue_market_id)
        legs = {"kalshi": leg_timing("kalshi", kb), "pm": leg_timing("pm", pb)}
        other = {"kalshi": "pm", "pm": "kalshi"}.get(trigger or "")
        self.tracker.update(
            pair.key, edge, now, asset=pair.asset, template=pair.template,
            trigger=legs.get(trigger or ""), other=legs.get(other or ""), reason=reason,
            closes_at=pair.settles, horizon=horizon_name,
        )
        episode = self.tracker.open.get(pair.key)
        if self.on_edge is not None and episode is not None and edge is not None:
            try:
                self.on_edge(pair, edge, episode.started_at, now)
            except Exception as exc:
                log.warning("monitor.on_edge_failed", pair=pair.key, error=repr(exc)[:200])
        if self.evaluate_listeners:
            t0 = time.perf_counter()
            for listener in self.evaluate_listeners:
                try:
                    listener(pair, edge, kb, pb, trigger, now, episode)
                except Exception as exc:
                    log.warning("monitor.on_evaluate_failed", pair=pair.key,
                                error=repr(exc)[:200])
            self.listen_s += time.perf_counter() - t0
        return edge

    def book_for(self, venue: Venue, market_id: str) -> OrderBook | None:
        """Returns the live book of a venue market."""
        return self.books.get(("kalshi" if venue is Venue.KALSHI else "pm", market_id))

    def market_for(self, venue: Venue, market_id: str) -> Market | None:
        """Returns the market of a watched pair leg."""
        pairs = self.by_book.get(("kalshi" if venue is Venue.KALSHI else "pm", market_id))
        if not pairs:
            return None
        return pairs[0].kalshi if venue is Venue.KALSHI else pairs[0].pm

    def expect_feeds(self, venues: Sequence[str], now: datetime, grace_s: float) -> None:
        """Starts the silence clock for venues that have not sent a book yet, allowing grace_s
        for the first subscription, so a feed that never connects is caught too."""
        for venue in venues:
            self.venue_seen.setdefault(venue, now + timedelta(seconds=grace_s))

    def feed_at(self, at: datetime) -> dict[str, float | int | None]:
        """Returns each venue's feed lag around a decision at `at`, from messages with a new
        exchange stamp: the newest lag read by then, the most and the count in the
        LAG_BEFORE_S before, and the most in the LAG_AFTER_S after (None until that has
        passed). For the journal, worked out after a trade's orders are done."""
        out: dict[str, float | int | None] = {}
        now = self.clock()
        lo, hi = at - timedelta(seconds=LAG_BEFORE_S), at + timedelta(seconds=LAG_AFTER_S)
        for venue, tape in self.lag_tape.items():
            last = before = after = None
            n = 0
            for seen, lag in reversed(tape):
                if seen > hi:
                    continue
                if seen > at:
                    after = lag if after is None else max(after, lag)
                    continue
                if last is None:
                    last = lag
                if seen < lo:
                    break
                before = lag if before is None else max(before, lag)
                n += 1
            out[f"{venue}_lag_ms"] = None if last is None else round(last, 1)
            out[f"{venue}_lag_max_ms"] = None if before is None else round(before, 1)
            out[f"{venue}_msgs"] = n
            out[f"{venue}_lag_after_ms"] = (None if now < hi or after is None
                                            else round(after, 1))
        return out

    def behind(self, limits_ms: dict[str, float],
               silence_ms: dict[str, float] | None = None) -> str | None:
        """Returns why the monitor is behind a venue's feed, or None when it is current.

        A venue is behind when its newest message was processed more than its limit after the
        exchange stamped it, as when a burst of buffered messages is still being read, or when
        it has sent no book update for longer than its silence_ms limit. A stalled feed sends
        nothing, so its last message still looks on time and only the silence check catches
        it. Venues without a limit are not checked. With a feed_cooldown, a venue also stays
        behind for a while after its last breach, while its feed may still be unsettled.
        """
        for venue, limit in limits_ms.items():
            lag = self.last_feed_lag_ms.get(venue)
            if lag is not None and lag > limit:
                return f"{venue} feed {lag:,.0f} ms behind (limit {limit:g} ms)"
        if silence_ms:
            now = self.clock()
            for venue, limit in silence_ms.items():
                last = self.last_book_at.get(venue)
                if last is None:
                    continue
                quiet = (now - last).total_seconds() * 1000
                if quiet > limit:
                    return f"{venue} feed silent {quiet:,.0f} ms (limit {limit:g} ms)"
        if self.feed_cooldown is not None:
            return self.feed_cooldown.holding(self.clock())
        return None

    def stale_feed(self, now: datetime) -> str | None:
        """Returns a venue that has sent no book update for feed_stale_s, if any.

        A venue that never sent an update has no books yet, so it is left to the sync checks.
        """
        if self.feed_stale_s is None:
            return None
        if not any(not p.closes_by(now) for p in self.pairs.values()):
            # Nothing open to watch, as between a 15-minute market closing and its successor
            # being listed: silence is expected, so the clock restarts instead.
            for venue, seen in list(self.venue_seen.items()):
                self.venue_seen[venue] = max(seen, now)
                if self.stale.pop(venue, None) is not None:
                    log.info("monitor.feed_idle", venue=venue)
            return None
        found = None
        for venue, seen in self.venue_seen.items():
            if (now - seen).total_seconds() > self.feed_stale_s:
                if venue not in self.stale:
                    self.stale[venue] = seen
                    self.stale_events += 1
                    log.warning("monitor.feed_stale", venue=venue,
                                silent_s=round((now - seen).total_seconds(), 1))
                found = found or venue
        return found

    def sweep(self) -> None:
        """Closes open episodes whose pair is gone, has closed, lost a synced book, or whose
        venue feed has gone quiet."""
        now = self.clock()
        stale = self.stale_feed(now)
        for key in list(self.tracker.open):
            pair = self.pairs.get(key)
            kb = self.books.get(("kalshi", key[0]))
            pb = self.books.get(("pm", key[1]))
            if pair is None:
                self.tracker.close(key, now, reason="pair_removed")
            elif pair.closes_by(now):
                self.tracker.close(key, now, reason="market_closed")
            elif kb is None or pb is None or not kb.synced or not pb.synced:
                self.tracker.close(key, now, reason="book_unsynced")
            elif stale is not None:
                self.tracker.close(key, now, reason="feed_stale")

    def synced_books(self) -> int:
        """Returns how many tracked books are currently synced."""
        return sum(b.synced for b in self.books.values())

    def write_summary(self, at: datetime) -> tuple[Path, Path]:
        """Writes the daily JSON and Markdown summary for at's local date and the status file."""
        return self._write_summary(self.store.db, StatusView.of(self), at)

    async def write_summary_off_loop(self, at: datetime,
                                     lag: Callable[[], float] | None = None
                                     ) -> tuple[Path, Path]:
        """Writes the same files as write_summary, reading the database on a worker thread.

        The monitor's own counts are taken on the event loop first, so the worker only reads
        the database through its own connection and never the live monitor state. With lag
        (LagProbe.take_peak), summary_laps gets the daily summary's and the status file's
        milliseconds and the worst event loop stall during each.
        """
        view = StatusView.of(self)
        return await run_read_only(
            self.store.db,
            lambda db: self._write_summary(db, view, at, self.day_episodes, lag))

    def _write_summary(self, db: sqlite3.Connection, view: StatusView, at: datetime,
                       kept: DayEpisodes | None = None,
                       lag: Callable[[], float] | None = None) -> tuple[Path, Path]:
        """Writes the summary files from db and a status view taken earlier; with kept, reads
        only the episodes written since its last read."""
        watch = Stopwatch(lag)
        start, end = local_day_bounds(at)
        if kept is None:
            rows, parts = opportunities_between(db, iso(start), iso(end)), None
        else:
            rows, parts = kept.read(db, iso(start), iso(end))
        summary = summarize(rows, start=iso(start), end=iso(end), timing_parts=parts)
        if self.entry_age_s is not None:
            summary["entry_age_s"] = self.entry_age_s
            summary["entry_episodes"] = entry_episodes(rows, self.entry_age_s,
                                                       self.episodes_valid_since)
        paths = write_daily(summary, self.log_dir, start.astimezone().date().isoformat())
        watch.lap("summary_ms")
        with contextlib.suppress(OSError):
            write_status(self.status_path, status_lines(view, summary, at, db))
        watch.lap("status_ms")
        self.summary_laps = watch.laps
        return paths


@dataclass
class DayEpisodes:
    """Today's episodes for the summary, read whole once a day and then only the rows written
    since, by id (rows are written when an episode ends, so a late one that started earlier
    still comes in). Written episodes never change, so the kept rows and their parsed
    timestamps (row_timing) give the same summary as reading the whole day again, in a
    fraction of the time. Used from one worker thread at a time (the refresh)."""

    start: str = ""
    end: str = ""
    last_id: int = 0
    rows: list[dict] = field(default_factory=list)
    parts: list[TimingPart] = field(default_factory=list)

    def read(self, db: sqlite3.Connection, start: str, end: str
             ) -> tuple[list[dict], list[TimingPart]]:
        """Returns episodes starting in [start, end), ordered as opportunities_between
        returns them, and their row_timing parts."""
        if (start, end) != (self.start, self.end):
            self.start, self.end, self.rows, self.parts = start, end, [], []
            new = opportunities_between(db, start, end)
            self.last_id = max((r["id"] for r in new), default=0)
        else:
            fresh = [dict(r) for r in db.execute(
                "SELECT * FROM opportunities WHERE id > ? ORDER BY id", (self.last_id,))]
            self.last_id = max((r["id"] for r in fresh), default=self.last_id)
            new = [r for r in fresh if start <= r["started_at"] < end]
        if new:
            both = sorted([*zip(self.rows, self.parts, strict=True),
                           *((r, row_timing(r)) for r in new)],
                          key=lambda x: (x[0]["started_at"], x[0]["id"]))
            self.rows = [r for r, _ in both]
            self.parts = [p for _, p in both]
        return self.rows, self.parts


def entry_episodes(rows: Iterable[dict], age_s: float, since: datetime | None) -> int:
    """Counts episodes that lasted at least age_s, the paper entry age, each one on its own
    (not merged across gaps) and leaving out any that started before since."""
    after = iso(since) if since is not None else ""
    return sum(r["duration_s"] >= age_s and r["started_at"] >= after for r in rows)


BookCallback = Callable[[str, OrderBook], None]


PACIFIC = ZoneInfo("America/Los_Angeles")
"""Trade lines show Pacific time on any machine; the server's clock runs on UTC."""

LAG_TAPE_N = 8192
"""Feed lags kept per venue for the journal (feed_at): Kalshi sends about 850 a second."""
LAG_BEFORE_S = 0.25
LAG_AFTER_S = 0.15
"""feed_at's windows before and after a decision: the most recent lag before it, and how late
the messages read just after it were (the losing entries' Kalshi lag breached 7-128 ms
after their start)."""

BACKLOG_MAX_MS = 60_000.0
"""Feed lags above this are not a read backlog: Polymarket stamps a snapshot with the market's
last trade time, which can be hours old in a quiet market. The stale-feed guard covers silence."""

COOLDOWN_RUN_GAP_S = 5.0
"""Breaches of one venue's feed less than this far apart are one run, whose worst breach sets
the cooldown; after a quiet stretch this long the next breach starts a new run."""


@dataclass
class FeedCooldown:
    """Keeps a venue's feed counted as behind for a while after it breaches its lag or silence
    limit, for a time that grows with the worst breach of the current run.

    A feed that recovers after a breach often breaches again: in the server's recorded PM
    lag (Dec 17-19), 42% of on-time messages within 0.25 s of a breach were followed by
    another breach within 1 s, about 30% up to 1 s after, 18% at 1-2 s and none after 2 s.
    Holding for factor x the run's worst breach, between min_s and max_s, caught 87% of those
    messages at factor 3, 0.3-2 s, blocking about a quarter fewer on-time ones than a flat 2 s.
    A breach is a newly stamped message read more than its lag limit late, or a gap between
    two book updates longer than the silence limit; the gap counts in ms like a lag. The
    monitor leaves out gaps across a change of watched markets: 105 of the 106 minutes with a
    PM gap over 2 s (Dec 18) were 15-minute rollovers, and none was a feed problem.
    """

    lag_ms: dict[str, float]
    silence_ms: dict[str, float]
    factor: float = 3.0
    min_s: float = 0.3
    max_s: float = 2.0
    peak: dict[str, tuple[float, str]] = field(default_factory=dict)
    last: dict[str, datetime] = field(default_factory=dict)
    until: dict[str, datetime] = field(default_factory=dict)
    breaches: int = 0
    log_breaches: bool = False  # the live monitor's cooldown logs each breach; replays do not

    def observe(self, venue: str, now: datetime, lag_ms: float | None = None,
                gap_ms: float | None = None) -> None:
        """Records a breach when a new message's lag or the gap before it is past its limit."""
        limit = self.lag_ms.get(venue)
        if lag_ms is not None and limit and lag_ms > limit:
            self.breach(venue, now, lag_ms, f"{lag_ms:,.0f} ms behind", kind="late", limit=limit)
        limit = self.silence_ms.get(venue)
        if gap_ms is not None and limit and gap_ms > limit:
            self.breach(venue, now, gap_ms, f"{gap_ms:,.0f} ms silent", kind="silent",
                        limit=limit)

    def breach(self, venue: str, now: datetime, size_ms: float, what: str,
               kind: str = "late", limit: float | None = None) -> None:
        """Adds a breach of size_ms to the venue's run, extends its hold and logs it."""
        last = self.last.get(venue)
        if last is None or (now - last).total_seconds() > COOLDOWN_RUN_GAP_S:
            self.peak.pop(venue, None)
        if size_ms > self.peak.get(venue, (0.0, ""))[0]:
            self.peak[venue] = (size_ms, what)
        self.last[venue] = now
        self.breaches += 1
        hold = min(self.max_s, max(self.min_s, self.factor * self.peak[venue][0] / 1000))
        until = now + timedelta(seconds=hold)
        self.until[venue] = max(self.until.get(venue, until), until)
        if self.log_breaches:
            log.info("monitor.feed_breach", venue=venue, kind=kind, ms=round(size_ms),
                     limit_ms=limit, hold_ms=round(hold * 1000), total=self.breaches)

    def holding(self, now: datetime) -> str | None:
        """Returns why a venue's feed is still cooling down after a breach, or None."""
        for venue, until in self.until.items():
            left = (until - now).total_seconds() * 1000
            if left > 0:
                return (f"{venue} feed settling: {left:,.0f} ms left after "
                        f"{self.peak[venue][1]}")
        return None

COALESCE_SLICE_S = 0.005
"""How long a stream may apply buffered messages before letting queued evaluations run."""


class Coalescer:
    """Evaluates each changed book once per burst instead of once per message.

    A burst of buffered socket messages is read without the event loop switching tasks, and
    evaluating every pair after every message let the monitor fall seconds behind its feeds
    in fast markets. add() only notes the book as changed and schedules one flush; the flush
    runs once the stream pauses (or yields every COALESCE_SLICE_S during a long burst) and
    hands each changed book to on_book once, with its newest state.
    """

    def __init__(self, venue: str, on_book: BookCallback) -> None:
        """Stores the venue and the book callback."""
        self.venue, self.on_book = venue, on_book
        self.dirty: dict[str, OrderBook] = {}
        self.scheduled = False
        self.closed = False
        self.messages = 0

    def add(self, book: OrderBook) -> None:
        """Marks book as changed and schedules a flush if none is pending."""
        self.messages += 1
        self.dirty[book.venue_market_id] = book
        if not self.scheduled:
            self.scheduled = True
            asyncio.get_running_loop().call_soon(self.flush)

    def flush(self) -> None:
        """Hands every changed book to on_book once; does nothing after close()."""
        self.scheduled = False
        books, self.dirty = self.dirty, {}
        if self.closed:
            return
        for book in books.values():
            try:
                self.on_book(self.venue, book)
            except Exception as exc:
                log.warning("monitor.on_book_failed", venue=self.venue, error=repr(exc)[:200])

    def close(self) -> None:
        """Drops pending books, so a retired stream cannot touch the monitor again."""
        self.closed = True
        self.dirty = {}


async def consume(
    venue: str, factory: StreamFactory, ids: Sequence[str], on_book: BookCallback
) -> None:
    """Feeds the books from a venue stream to on_book through a Coalescer, restarting the
    stream if it fails."""
    coalescer = Coalescer(venue, on_book)
    try:
        while True:
            stream = factory(list(ids))
            try:
                started = time.perf_counter()
                async for book in stream:
                    coalescer.add(book)
                    if time.perf_counter() - started >= COALESCE_SLICE_S:
                        await asyncio.sleep(0)
                        started = time.perf_counter()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("monitor.stream_failed", venue=venue, error=repr(exc)[:200])
            finally:
                with contextlib.suppress(Exception):
                    await stream.aclose()  # type: ignore[attr-defined]
            await asyncio.sleep(STREAM_RETRY_S)
    finally:
        coalescer.close()


class Streams:
    """Holds one consumer task per venue and restarts it when its market set changes.

    A resubscribe cancels the old consumer and starts the new one at once, without waiting
    for the old socket to finish closing: Kalshi sometimes never answers the close handshake,
    and waiting for it left the venue with no feed for the whole close timeout.
    """

    def __init__(self, factories: dict[str, StreamFactory], on_book: BookCallback) -> None:
        """Stores the per-venue stream factories and the book callback."""
        self.factories = factories
        self.on_book = on_book
        self.ids: dict[str, frozenset[str]] = {}
        self.tasks: dict[str, asyncio.Task] = {}
        self.closing: set[asyncio.Task] = set()

    async def set(self, venue: str, ids: set[str]) -> bool:
        """Resubscribes a venue when its ids changed; returns True when it restarted."""
        frozen = frozenset(ids)
        if self.ids.get(venue) == frozen and venue in self.tasks:
            return False
        self.retire(venue)
        self.ids[venue] = frozen
        if frozen:
            self.tasks[venue] = asyncio.create_task(
                consume(venue, self.factories[venue], sorted(frozen), self.on_book)
            )
        return True

    def retire(self, venue: str) -> None:
        """Cancels a venue's consumer task, if any, and lets it finish closing in the background.

        Cancelling stops its book updates at once; only the socket close is left to finish.
        """
        task = self.tasks.pop(venue, None)
        if task is not None:
            task.cancel()
            self.closing.add(task)
            task.add_done_callback(self.closing.discard)

    async def stop(self, venue: str) -> None:
        """Cancels a venue's consumer task, if any, and waits for it to end."""
        task = self.tasks.pop(venue, None)
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    async def stop_all(self) -> None:
        """Cancels every consumer task, including retired ones still closing, and waits."""
        for venue in list(self.tasks):
            await self.stop(venue)
        for task in list(self.closing):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task


HALT_FILES = (Path("data/HALT"), Path("data/HALT.paper"), Path("data/HALT.shadow"),
              Path("data/HALT.dry"))
VENUE_NAMES = {"kalshi": "Kalshi", "pm": "Polymarket US"}
FEED_ALERT_AFTER_S = 30.0
FEED_ALERT_GAP_S = 600.0
FEED_START_GRACE_S = 60.0
# Paper trades are sized up from the live pilot's RiskLimits defaults (5 contracts, $10 pair,
# $5 unhedged); manual live trades keep those defaults.
PAPER_MAX_CONTRACTS = Decimal(10)
PAPER_MAX_PAIR_NOTIONAL = Decimal(20)
PAPER_MAX_UNHEDGED_NOTIONAL = Decimal(10)


class PhoneUpdates:
    """Pushes the status summary to ntfy every interval and an urgent alert on any halt.

    The first update goes out once the first refresh has written the status file; a halt file
    alerts once when it appears and again only after it has been removed and reappears. A
    venue feed silent for FEED_ALERT_AFTER_S sends an urgent alert, at most once per venue
    every FEED_ALERT_GAP_S, and a follow-up when that venue's updates resume.
    """

    def __init__(self, notifier, status_path: Path, every_s: float,
                 halt_files: tuple[Path, ...] = HALT_FILES, trades_notifier=None) -> None:
        """Stores the notifier (None disables updates), status file, interval and halt files,
        and the notifier for the trader's own alerts (None: the main one)."""
        self.notifier, self.status_path, self.every_s = notifier, status_path, every_s
        self.trades_notifier = trades_notifier
        self.halt_files = halt_files
        self.next_at: datetime | None = None
        self.max_lag_ms = 0.0
        self.alerted: set[Path] = set()
        self.tasks: set[asyncio.Task] = set()
        self.down: dict[str, datetime] = {}
        self.down_alerted_at: dict[str, datetime] = {}
        # Phone control buttons (execution/control.py): Resume on that halt file's alert, and
        # Halt on the status update. Empty: no buttons.
        self.resume_button: dict[Path, str] = {}
        self.halt_button = ""
        # Halt files whose alert also goes to the trades topic (the live or dry-run trader's).
        self.trader_halts: set[Path] = set()

    @classmethod
    def from_settings(cls, settings: Settings, status_path: Path) -> PhoneUpdates:
        """Returns updates for NTFY_TOPIC, with the trader's alerts on NTFY_TRADES_TOPIC when it
        is set, or a disabled instance when NTFY_TOPIC is not set."""
        notifier = trades = None
        if settings.ntfy_topic is not None:
            from moneymaker.notify import Notifier

            notifier = Notifier(settings.ntfy_server, settings.ntfy_topic.get_secret_value())
            if settings.ntfy_trades_topic is not None:
                trades = Notifier(settings.ntfy_server,
                                  settings.ntfy_trades_topic.get_secret_value())
        return cls(notifier, status_path, settings.notify_every_hours * 3600,
                   trades_notifier=trades)

    def note_lag(self, lag_ms: float) -> None:
        """Keeps the worst event-loop delay since the last update."""
        self.max_lag_ms = max(self.max_lag_ms, lag_ms)

    def tick(self, now: datetime, *, first_refresh_done: bool) -> None:
        """Sends any halt alert, and the periodic update when it is due."""
        if self.notifier is None:
            return
        for path in self.halt_files:
            if path.exists() and path not in self.alerted:
                self.alerted.add(path)
                reason = path.read_text().strip() or "no reason given"
                kind = {".paper": "Paper trading", ".shadow": "Shadow paper trading",
                        ".dry": "Dry-run trading"}.get(
                    path.suffix, "Trading")
                button = self.resume_button.get(path, "")
                if button:
                    reason += ("\n\nCheck both accounts first; Resume refuses while "
                               "positions differ.")
                title = f"MoneyMaker: {kind} halted"
                if path in self.trader_halts:
                    self.send_all(title, reason, urgent=True, tags="rotating_light",
                                  actions=button)
                else:
                    self._send(title, reason, tags="rotating_light", urgent=True,
                               actions=button)
            elif not path.exists():
                self.alerted.discard(path)
        if not first_refresh_done or not self.status_path.exists():
            return
        if self.next_at is None or now >= self.next_at:
            body = self.status_path.read_text().strip()
            body += f"\n\nworst loop delay: {self.max_lag_ms:,.0f} ms"
            title = "MoneyMaker started" if self.next_at is None else "MoneyMaker update"
            self._send(title, body, tags="chart_with_upwards_trend", actions=self.halt_button)
            self.next_at = now + timedelta(seconds=self.every_s)
            self.max_lag_ms = 0.0

    def feeds(self, now: datetime, stale: dict[str, datetime]) -> None:
        """Alerts on venues silent for FEED_ALERT_AFTER_S and on their recovery.

        stale maps each stale venue to its last update time.
        """
        if self.notifier is None:
            return
        for venue, since in stale.items():
            silent = (now - since).total_seconds()
            if venue in self.down or silent < FEED_ALERT_AFTER_S:
                continue
            last = self.down_alerted_at.get(venue)
            if last is not None and (now - last).total_seconds() < FEED_ALERT_GAP_S:
                continue
            self.down[venue] = since
            self.down_alerted_at[venue] = now
            name = VENUE_NAMES.get(venue, venue)
            self._send(f"MoneyMaker: {name} feed down",
                       f"No {name} book updates for {silent:,.0f} s (since "
                       f"{since.astimezone():%H:%M:%S}). Its books are not used for trading "
                       f"until it recovers.", tags="warning", urgent=True)
        for venue in [v for v in self.down if v not in stale]:
            since = self.down.pop(venue)
            name = VENUE_NAMES.get(venue, venue)
            self._send(f"MoneyMaker: {name} feed back",
                       f"{name} book updates resumed after about "
                       f"{(now - since).total_seconds():,.0f} s without updates.",
                       tags="white_check_mark")

    def send(self, title: str, body: str, *, urgent: bool = False, tags: str = "") -> None:
        """Sends one alert now, without blocking the event loop; does nothing when disabled."""
        if self.notifier is not None:
            self._send(title, body, urgent=urgent, tags=tags)

    def send_all(self, title: str, body: str, *, urgent: bool = False, tags: str = "",
                 actions: str = "") -> None:
        """Sends one alert to the main topic and, when it is separate, the trades topic too."""
        if self.notifier is not None:
            self._send(title, body, urgent=urgent, tags=tags, actions=actions)
        if self.trades_notifier is not None:
            self._send(title, body, notifier=self.trades_notifier, urgent=urgent, tags=tags,
                       actions=actions)

    def send_trade(self, title: str, body: str, *, urgent: bool = False, tags: str = "",
                   actions: str = "") -> None:
        """Sends one of the trader's alerts to the trades topic, or the main one without it."""
        if self.trades_notifier is not None:
            self._send(title, body, notifier=self.trades_notifier, urgent=urgent, tags=tags,
                       actions=actions)
        elif self.notifier is not None:
            self._send(title, body, urgent=urgent, tags=tags, actions=actions)

    def _send(self, title: str, body: str, notifier=None, **kw) -> None:
        """Sends without blocking the event loop."""
        if not kw.get("actions"):
            kw.pop("actions", None)  # most alerts have no buttons
        task = asyncio.create_task((notifier or self.notifier).send(title, body, **kw))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def close(self) -> None:
        """Waits briefly for pending sends and closes the notifier."""
        if self.notifier is None:
            return
        if self.tasks:
            await asyncio.wait(list(self.tasks), timeout=5)
        await self.notifier.aclose()
        if self.trades_notifier is not None:
            await self.trades_notifier.aclose()


class GcProbe:
    """Totals the time Python's garbage collector pauses the process, through gc.callbacks."""

    def __init__(self) -> None:
        """Starts with nothing counted; call install to begin."""
        self.reset()
        self._t0 = 0.0

    def reset(self) -> None:
        """Starts a new measurement interval."""
        self.total_s = 0.0
        self.runs = 0

    def _callback(self, phase: str, info: dict) -> None:
        """Times each collection from its start to its stop."""
        if phase == "start":
            self._t0 = time.perf_counter()
        else:
            self.total_s += time.perf_counter() - self._t0
            self.runs += 1

    def install(self) -> None:
        """Registers the callback."""
        gc.callbacks.append(self._callback)

    def remove(self) -> None:
        """Unregisters the callback."""
        with contextlib.suppress(ValueError):
            gc.callbacks.remove(self._callback)


class LagProbe:
    """Measures how late the event loop runs a task that asks to wake every interval_s.

    A 10 ms interval catches any stall longer than that, which a slower tick would miss.
    """

    def __init__(self, interval_s: float = 0.01, keep_s: float = 120.0) -> None:
        """Sets the probe interval; the last keep_s seconds of wake-ups stay readable by time
        (max_between)."""
        self.interval_s = interval_s
        self.recent: deque[tuple[float, float]] = deque(maxlen=int(keep_s / interval_s))
        self.peak = 0.0
        self.reset()

    def reset(self) -> None:
        """Starts a new measurement interval."""
        self.max_ms = 0.0
        self.samples: list[float] = []

    def record(self, lag_ms: float, at: float | None = None) -> None:
        """Adds one wake-up delay, seen at loop time at."""
        self.max_ms = max(self.max_ms, lag_ms)
        self.peak = max(self.peak, lag_ms)
        self.samples.append(lag_ms)
        if at is not None:
            self.recent.append((at, lag_ms))

    def take_peak(self) -> float:
        """Returns the worst delay since the last call, and starts a new one."""
        peak, self.peak = self.peak, 0.0
        return peak

    def max_between(self, start: float, end: float) -> float:
        """Returns the worst delay of wake-ups seen between loop times start and end. A
        wake-up seen up to one interval plus its delay after end still covers the span, so
        it counts too."""
        worst = 0.0
        for at, lag in reversed(self.recent):
            if at < start:
                break
            if at - lag / 1000 - self.interval_s <= end:
                worst = max(worst, lag)
        return worst

    def p99(self) -> float:
        """Returns the 99th-percentile delay in the interval."""
        return self.quantile(0.99)

    def quantile(self, q: float) -> float:
        """Returns the q-quantile (0 to 1) delay in the interval, or 0 with no samples."""
        if not self.samples:
            return 0.0
        ordered = sorted(self.samples)
        return round(ordered[min(len(ordered) - 1, int(len(ordered) * q))], 1)

    async def run(self) -> None:
        """Wakes every interval_s and records how late each wake-up was."""
        loop = asyncio.get_running_loop()
        while True:
            due = loop.time() + self.interval_s
            await asyncio.sleep(self.interval_s)
            now = loop.time()
            self.record(max(0.0, (now - due) * 1000), now)


@dataclass(frozen=True)
class StatusView:
    """The monitor state the status text needs, copied on the event loop so the text can be
    built on a worker thread."""

    pairs: int
    synced_books: int
    books: int
    paper_active: bool
    started_at: datetime
    paper_latency_ms: dict[Venue, float]
    paper_latency_probed: datetime | None
    status_window: timedelta
    paper_latency_sampled: bool = False
    shadow_age_s: float | None = None
    entry_rule: str | None = None
    live_mode: str | None = None
    live_lines: tuple[str, ...] = ()
    live_since: datetime | None = None
    series: tuple[str, ...] = ()
    """The Kalshi series of the watched pairs, so markets without trades are listed too."""

    @classmethod
    def of(cls, monitor: Monitor) -> StatusView:
        """Returns a copy of monitor's current counts, start time and paper settings."""
        return cls(len(monitor.pairs), monitor.synced_books(), len(monitor.books),
                   monitor.paper_active, monitor.started_at, dict(monitor.paper_latency_ms),
                   monitor.paper_latency_probed, monitor.status_window,
                   monitor.paper_latency_sampled, monitor.shadow_age_s, monitor.entry_rule,
                   monitor.live_mode, tuple(monitor.live_lines), monitor.live_since,
                   watched_series(monitor.pairs))


def status_lines(source: Monitor | StatusView, summary: dict, at: datetime,
                 db: sqlite3.Connection | None = None) -> list[str]:
    """Returns the short status text sent with each liveness ping.

    It holds today's episode counts and, when paper trading, results since this monitor
    started, then the last status_window (the ping interval) in total and per capital class:
    trades, locked net against expected, and refusals with what they were expected to make,
    stale-book refusals left out. Longer views are in the 8am daily report. Paper results are
    read from db, which defaults to a monitor's own store and is required with a StatusView.
    """
    from moneymaker.execution.entry_rules import pt
    from moneymaker.execution.journal import summarize_trades
    from moneymaker.execution.settlement import settled_totals

    if isinstance(source, StatusView):
        if db is None:
            raise ValueError("status_lines needs db with a StatusView")
        view = source
    else:
        view = StatusView.of(source)
        db = source.store.db if db is None else db
    if "entry_age_s" in summary:
        lasting = f"{summary['entry_episodes']:,} lasted {summary['entry_age_s']:g} s"
    else:
        lasting = f"{summary['filtered_episodes']:,} lasted {summary['min_seconds']:g} s"
    lines = [
        f"{pt(at, '%-I:%M %p')} PT · {view.pairs} pairs · "
        f"{view.synced_books}/{view.books} books live",
        f"today: {summary['episodes']:,} gaps, {lasting}",
    ]
    if not view.paper_active:
        return lines
    since = pt(view.started_at, "%-I:%M %p")
    if view.started_at.astimezone(PACIFIC).date() != at.astimezone(PACIFIC).date():
        since = pt(view.started_at, "%b %-d %-I:%M %p")

    def results(table: str, start: datetime, settled: bool = True) -> list[str]:
        """Returns "N trades · net (exp …)" for trades whose first leg filled, a line for
        attempts where nothing filled, and, when any settled, the settled line."""
        r = summarize_trades(db, table, start)
        missed = r["by_status"].get("no_fill", 0)
        n = r["trades"] - r["by_status"].get("refused", 0) - missed
        exp = r["expected_net"] - r["no_fill_expected"]
        out = [f"  {n} trades · {money(r['net'])} (exp {money(exp)})"]
        if missed:
            out.append(f"  {missed} no fill ({money(r['no_fill_expected'])} exp)")
        if not settled:
            return out
        if table in ("paper_trades", "trades", "dry_trades"):
            st = settled_totals(db, start, table)
            if st["settled"]:
                out.append(f"  settled {money(st['settled_net'])} on {st['settled']}")
        return out

    if view.live_mode in ("live", "dry-run"):
        table = "trades" if view.live_mode == "live" else "dry_trades"
        name = "LIVE" if view.live_mode == "live" else "DRY-RUN"
        start = view.live_since or view.started_at
        when = pt(start, "%-I:%M %p")
        if start.astimezone(PACIFIC).date() != at.astimezone(PACIFIC).date():
            when = pt(start, "%b %-d %-I:%M %p")
        lines += ["", f"{name} (since {when})", *results(table, start),
                  *view.live_lines]
    lines += ["", f"PAPER (since {since})"]
    if view.entry_rule:
        lines.append(f"  entry {view.entry_rule}")
    lines += results("paper_trades", view.started_at)
    lat = view.paper_latency_ms
    if Venue.POLYMARKET_US in lat and Venue.KALSHI in lat:
        lines.append(f"  delay PM {lat[Venue.POLYMARKET_US]:g} ms · "
                     f"Kalshi {lat[Venue.KALSHI]:g} ms")
    if view.shadow_age_s:
        sh = summarize_trades(db, "paper_trades_shadow", view.started_at)
        sh_n = (sh["trades"] - sh["by_status"].get("refused", 0)
                - sh["by_status"].get("no_fill", 0))
        lines.append(f"  shadow {view.shadow_age_s:g} s: {sh_n} trades · {money(sh['net'])}")
    hours = view.status_window.total_seconds() / 3600
    w = summarize_trades(db, "paper_trades", at - view.status_window)
    refused = sum(h["refused"] for h in w["by_horizon"].values())
    refused_exp = sum(h["refused_expected"] for h in w["by_horizon"].values())
    lines += ["", f"LAST {hours:g}H (paper)",
              *results("paper_trades", at - view.status_window, settled=False),
              f"  {refused:.0f} refused ({money(refused_exp)} exp)"]
    lines += market_lines(db, view.started_at, view.series, f"since {since}")
    return fit_trades(lines, trade_blocks(db, at - view.status_window), hours)


def watched_series(pairs: dict[tuple[str, str], MonitoredPair]) -> tuple[str, ...]:
    """Returns the sorted Kalshi series of the watched pairs."""
    from moneymaker.fees import series_ticker

    return tuple(sorted({series_ticker(k) for k, _ in pairs}))


def market_lines(db: sqlite3.Connection, since: datetime, watched: tuple[str, ...],
                 when: str) -> list[str]:
    """Returns the paper results since since per market (Kalshi series), best net first, so
    a phone shows which markets pay; when labels the window ("since 2:53 AM"):

        BY MARKET since 2:53 AM (paper)
          BTC 15m: 2 trades +$1.04 (exp +$1.55)
             19 no fill · 27 refused (+$1.51 exp)
          DOGE 15m: 0 trades
             2 refused (+$0.31 exp)
          HYPE 15m: no attempts

    A trade counts once its first leg filled, as in the totals above; no-fill attempts add a
    count, and refusals (stale-book ones left out of their expected) come last. Watched series
    without a single attempt are listed as "no attempts". Empty when nothing is watched or tried.
    """
    from moneymaker.execution.settlement import is_stale_refusal
    from moneymaker.fees import series_ticker
    from moneymaker.names import short_series

    rows = db.execute(
        "SELECT kalshi_id, status, locked_net, realized_loss, expected_net, reason "
        "FROM paper_trades WHERE started_at >= ?", (iso(since),)).fetchall()
    stats: dict[str, dict[str, float]] = {
        s: {"n": 0, "net": 0.0, "exp": 0.0, "missed": 0, "refused": 0, "refused_exp": 0.0}
        for s in watched}
    for kalshi_id, status, locked, loss, expected, reason in rows:
        m = stats.setdefault(series_ticker(kalshi_id), {
            "n": 0, "net": 0.0, "exp": 0.0, "missed": 0, "refused": 0, "refused_exp": 0.0})
        if status == "refused":
            m["refused"] += 1
            if not is_stale_refusal(reason):
                m["refused_exp"] += expected
        elif status == "no_fill":
            m["missed"] += 1
        else:
            m["n"] += 1
            m["net"] += locked - loss
            m["exp"] += expected
    if not stats:
        return []
    out = ["", f"BY MARKET {when} (paper)"]
    tried = lambda m: m["n"] or m["missed"] or m["refused"]  # noqa: E731
    order = sorted(stats.items(), key=lambda kv: (not tried(kv[1]), -kv[1]["net"],
                                                  -kv[1]["refused_exp"], kv[0]))
    for series, m in order:
        if not tried(m):
            out.append(f"  {short_series(series)}: no attempts")
            continue
        head = f"  {short_series(series)}: {m['n']:.0f} trade{'' if m['n'] == 1 else 's'}"
        if m["n"]:
            head += f" {money(m['net'])} (exp {money(m['exp'])})"
        out.append(head)
        rest = []
        if m["missed"]:
            rest.append(f"{m['missed']:.0f} no fill")
        if m["refused"]:
            rest.append(f"{m['refused']:.0f} refused ({money(m['refused_exp'])} exp)")
        if rest:
            out.append(f"     {' · '.join(rest)}")
    return out


STATUS_MAX_BYTES = 4000
STATUS_MAX_TRADES = 15


def fit_trades(lines: list[str], blocks: list[list[str]], hours: float) -> list[str]:
    """Appends the trade list, best first, keeping at most STATUS_MAX_TRADES trades and the
    whole text under STATUS_MAX_BYTES; ntfy turns a body over 4,096 bytes into an attachment.

    Trades that do not fit are counted on a closing "+N more" line.
    """
    if not blocks:
        return lines
    out = [*lines, "", f"TRADES last {hours:g}h ({len(blocks)}, best first)"]
    # A blank line before each trade keeps them apart on a phone.
    size = len("\n".join(out).encode())
    shown = 0
    for i, block in enumerate(blocks[:STATUS_MAX_TRADES]):
        text = "\n" + "\n".join(block).replace("#", str(i + 1), 1)
        more = len(f"\n+{len(blocks)} more".encode()) if i + 1 < len(blocks) else 0
        if size + 1 + len(text.encode()) + more > STATUS_MAX_BYTES:
            break
        out.extend(text.splitlines())
        size += 1 + len(text.encode())
        shown += 1
    if shown < len(blocks):
        out += ["", f"+{len(blocks) - shown} more"]
    return out


def money(x: float) -> str:
    """Returns a signed dollar amount such as +$2.14 or -$0.30."""
    return f"{'+' if x >= 0 else '-'}${abs(x):,.2f}"


def cents(x: float) -> str:
    """Returns a dollar amount as cents with at most two decimals, such as 52¢ or 4.75¢, so
    the edge line adds up exactly."""
    return f"{round(x * 100, 2):g}¢"


def trade_blocks(db, since: datetime) -> list[list[str]]:
    """Returns a short block per paper trade since since that filled a first leg, best net
    first, each line at most about 40 characters for a phone:

        #. 9:11 AM · SOL 15m, closes 9:15
           +$2.14 on 10 ct (expected +$2.11)
           Kalshi YES 9.5¢ + Poly NO 66¢
           edge 24.5¢ - fees 3.1¢ = 21.4¢/ct
           planned 21.08¢/ct
           490 pairs available

    The fill line has average prices; the edge line is per contract after fees; "planned" is
    the edge after fees the signal promised, and "available" the pairs both books could match at
    1¢ or more after fees, counting half of each visible level. Unwinds and unhedged contracts
    add a warning line. The number is left as "#".
    """
    import json

    from moneymaker.names import short_label

    rows = db.execute(
        "SELECT started_at, kalshi_id, planned, expected_net, locked_net, realized_loss, "
        "unhedged, detail FROM paper_trades WHERE started_at >= ? AND status NOT IN ('refused', "
        "'no_fill') ORDER BY locked_net - realized_loss DESC, started_at",
        (iso(since),),
    ).fetchall()
    out = []
    for started, kalshi_id, planned, expected, locked, loss, unhedged, raw in rows:
        d = json.loads(raw)
        legs = {d.get("first") or "polymarket_us": d["leg1"]}
        legs["kalshi" if "polymarket_us" in legs else "polymarket_us"] = d["leg2"]
        n1 = float(d["leg1"]["contracts"])
        if n1 <= 0:
            continue
        paired = float(d["leg2"]["contracts"])
        price, fee = {}, 0.0
        for venue, leg in legs.items():
            n = float(leg["contracts"])
            price[venue] = float(leg.get("cost", 0)) / n if n else 0.0
            fee += float(leg.get("fees", 0)) / n if n else 0.0
        plan = d.get("plan", {})
        ks, ps = (plan.get(k, ["?"])[0].upper() for k in ("kalshi", "pm"))
        gross = 1 - price["kalshi"] - price["polymarket_us"]
        when = datetime.fromisoformat(started).astimezone(PACIFIC)
        net = locked - loss

        block = [f"#. {when:%-I:%M %p} · {short_label(kalshi_id)}",
                 f"   {money(net)} on {paired:g} ct (expected {money(expected)})",
                 f"   Kalshi {ks} {cents(price['kalshi'])} + Poly {ps} "
                 f"{cents(price['polymarket_us'])}",
                 f"   edge {cents(gross)} - fees {cents(fee)} = {cents(gross - fee)}/ct"]
        avail = d.get("available", {}).get("contracts")
        if planned:
            block.append(f"   planned {cents(expected / planned)}/ct")
        if avail is not None:
            block.append(f"   {round(avail):,} pairs available")
        unwound = float(d.get("unwound", {}).get("contracts", 0) or 0)
        if unwound > 0:
            block.append(f"   ⚠ unwound {unwound:g} ct, lost ${loss:.2f}")
        if unhedged > 0:
            block.append(f"   ⚠ UNHEDGED ${unhedged:.2f}")
        out.append(block)
    return out


def write_status(path: Path, lines: list[str]) -> None:
    """Writes the status text atomically so a ping never reads half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text("\n".join(lines) + "\n")
    tmp.replace(path)


def cost_fields(monitor: Monitor, updates: int, cpu_s: float) -> dict[str, float]:
    """Returns the heartbeat's processing cost fields for the last interval.

    cpu_ms is all CPU the process used; book_ms is the part spent handling book updates
    (pricing and episode tracking), so cpu_ms minus book_ms is mostly stream decoding.
    <venue>_gap_ms_max is the longest pause between two book updates from that venue, any
    market, that ended in the interval: the normal quiet that a feed-silence limit must clear.
    """
    return {
        "cpu_ms": round(cpu_s * 1000, 1),
        "book_ms": round(monitor.book_s * 1000, 1),
        "book_us_avg": round(monitor.book_s / updates * 1e6, 1) if updates else 0.0,
        "book_ms_max": round(monitor.book_max_s * 1000, 2),
        **{f"{venue}_gap_ms_max": round(gap * 1000, 1)
           for venue, gap in sorted(monitor.venue_gap_max_s.items())},
    }


def apply_probed_latency(monitor: Monitor, trader, db, now: datetime,
                         sampled: bool = True) -> None:
    """Sets each simulated venue's order delay from the live bot's real orders and the
    latency probes (latency_probe.paper_delays): the median delay and, when sampled, the times
    its orders draw from.

    Paper delays follow real IOC buys: once there are enough live round trips paper draws from
    them; before that from recent probe times plus the measured gap between live orders and
    probes. Venues without a recent probe or live orders keep their current delay, which starts
    at the PAPER_PM_LATENCY_MS / PAPER_KALSHI_LATENCY_MS settings.
    """
    from moneymaker.latency_probe import latest_paper_ms, paper_delays

    try:
        probed = latest_paper_ms(db, now)
        delays = paper_delays(db, now)
    except Exception as exc:
        log.warning("monitor.latency_probe_read_failed", error=repr(exc)[:300])
        return
    for venue, sim in trader.sim.items():
        d = delays.get(venue)
        if d is None:
            continue
        drawn = tuple(ms / 1000 for ms in d.samples_ms) if sampled else ()
        sim.book_samples_s = tuple(ms / 1000 for ms in d.book_ms) if drawn else ()
        sim.return_s = d.return_ms / 1000
        if drawn != sim.latency_samples_s:
            if drawn:
                ms = sorted(x * 1000 for x in drawn)
                log.info("monitor.paper_latency_samples", venue=venue.value, n=len(ms),
                         p50=round(ms[len(ms) // 2], 1), p90=round(ms[len(ms) * 9 // 10], 1),
                         max=round(ms[-1], 1), source=d.source, gap_ms=d.gap_ms,
                         return_ms=d.return_ms, live_orders=d.live_n)
            sim.latency_samples_s = drawn
        if d.median_ms is not None and sim.latency_s != d.median_ms / 1000:
            log.info("monitor.paper_latency", venue=venue.value,
                     old_ms=round(sim.latency_s * 1000), new_ms=d.median_ms, source=d.source,
                     gap_ms=d.gap_ms, live_orders=d.live_n)
            sim.latency_s = d.median_ms / 1000
            monitor.paper_latency_ms[venue] = d.median_ms
    monitor.paper_latency_sampled = bool(trader.sim) and all(
        sim.latency_samples_s for sim in trader.sim.values())
    monitor.paper_latency_probed = min((at for _, at in probed.values()), default=None)


def feed_limits(settings: Settings) -> tuple[dict[str, float], dict[str, float]]:
    """Returns the feed lag and silence limits, in ms per venue, that refuse trades."""
    lag = {v: ms for v, ms in (("kalshi", settings.paper_max_kalshi_feed_lag_ms),
                                ("pm", settings.paper_max_pm_feed_lag_ms)) if ms}
    silence = {v: ms for v, ms in (("kalshi", settings.paper_max_kalshi_silence_ms),
                                    ("pm", settings.paper_max_pm_silence_ms)) if ms}
    return lag, silence


def attach_live_trader(monitor: Monitor, store: MatchStore, settings: Settings, kalshi, pm,
                       updates: PhoneUpdates | None, *, role: str = "both",
                       trader_cls=None, outbox=None):
    """Connects a live (or dry-run) trader to the monitor's edges, ahead of the paper traders.

    It enters on the paper trader's rule and feed gate, under the LIVE_* limits, one trade at a
    time, sizing against the real balances its reconciler reads. Live trades go to the trades
    table and halt with data/HALT; dry-run trades go to dry_trades and halt with
    data/HALT.dry. See execution/live.py and docs/LIVE.md.

    role splits it between two processes (docs/LIVE.md, "Two processes"): "trader" is the live
    process's trader (live_process.py), which trades and checks positions on its own and posts
    its alerts to outbox; "desk" is the monitor's, which never trades and reports on the live
    process from its files: alerts, balance watch, buttons, status; "both" (the default) is one
    trader doing all of it.
    trader_cls replaces LiveTrader (the live process's subclass).
    """
    from moneymaker.execution.executor import Executor
    from moneymaker.execution.horizons import HorizonBudgets
    from moneymaker.execution.journal import LiveJournal
    from moneymaker.execution.live import (
        BalanceWatch,
        DryRunVenue,
        LiveTrader,
        Reconciler,
        SlowVenuePause,
        live_limits,
        watched_closes,
    )
    from moneymaker.execution.paper import SimulatedVenue
    from moneymaker.execution.risk import HALT_PATH, RiskManager
    from moneymaker.opportunities import local_day_bounds
    from moneymaker.treasury import Treasury, TreasuryConfig

    mode = settings.auto_trading
    live = mode == "live"
    limits = live_limits(settings)
    table = "trades" if live else "dry_trades"
    journal = LiveJournal(store.db, table)
    risk = RiskManager(limits, halt_path=HALT_PATH if live else Path("data/HALT.dry"))
    if updates is not None:
        # The trader's halt and resume alerts go to both topics, the halt alert the moment a
        # halt is written rather than at the next heartbeat (up to 60 s).
        updates.trader_halts.add(risk.halt_path)
        risk.on_halt = lambda reason: updates.tick(datetime.now(UTC), first_refresh_done=False)
    now = datetime.now(UTC)
    risk.record_loss(journal.loss_since(local_day_bounds(now)[0]), now)
    real = {Venue.KALSHI: kalshi, Venue.POLYMARKET_US: pm}
    sim: dict = {}
    if live:
        venues = dict(real)
    else:
        sim = {v: SimulatedVenue(v, monitor.book_for, monitor.market_for,
                                 lambda: monitor.fee_model, latency_s=ms / 1000,
                                 cash=settings.paper_cash)
               for v, ms in ((Venue.KALSHI, settings.paper_kalshi_latency_ms),
                             (Venue.POLYMARKET_US, settings.paper_pm_latency_ms))}
        venues = {v: DryRunVenue(real[v], sim[v]) for v in real}
    treasury = Treasury(TreasuryConfig(max_pair_notional=limits.max_pair_notional,
                                       max_venue_notional=limits.max_venue_notional))
    executor = Executor(venues, monitor.fee_model, treasury, risk,
                        first_leg_limit=settings.paper_first_leg_limit, books=monitor.book_for)
    label = "" if live else " dry-run"

    def scope() -> dict:
        return watched_closes(monitor.pairs.values())

    def shards() -> set[int]:
        return {p.kalshi.exchange_index for p in monitor.pairs.values()
                if p.kalshi.exchange_index is not None}

    if role == "trader":
        from moneymaker.execution.bridge import outbox_notifiers

        notify, notify_all = outbox_notifiers(outbox)
    else:
        notify, notify_all = updates.send_trade, updates.send_all
    trader = (trader_cls or LiveTrader)(executor, limits, lambda: monitor.fee_model, sim,
                        budgets=HorizonBudgets(), books=monitor.book_for,
                        max_in_flight=max(settings.live_max_in_flight, 1),
                        max_start_delay_s=settings.paper_max_start_delay_ms / 1000 or None,
                        late_age_s=settings.paper_late_min_signal_age_s,
                        late_window_s=settings.paper_late_window_s,
                        wait_min_edge=settings.paper_wait_min_edge,
                        mode=mode, trade_cap=settings.live_trade_cap,
                        notify=notify,
                        record=journal.record,
                        pause=SlowVenuePause(
                            settings.live_max_ack_ms, settings.live_slow_window,
                            settings.live_slow_pause_s, settings.live_slow_pause_max_s,
                            settings.live_health_check_ms,
                            health={v: c.health_check_ms for v, c in
                                    ((Venue.KALSHI, kalshi), (Venue.POLYMARKET_US, pm))
                                    if hasattr(c, "health_check_ms")}))
    async def read_cash(plan) -> dict:
        """Reads both venues' cash after a trade: Kalshi on the shard its market trades on."""
        k = await kalshi.get_balance(exchange_index=plan.kalshi.market.exchange_index)
        p = await pm.get_balance()
        return {Venue.KALSHI: k.spendable, Venue.POLYMARKET_US: p.spendable}

    trader.read_cash = read_cash if role != "trader" else None
    trader.notify_all = notify_all
    trader.pause.on_resume = trader.venue_resumed
    if role == "trader":
        trader.halt_button = "halt"  # the desk puts its Halt button on these alerts
    if not live:
        since = settings.dry_run_since or now
        if since.tzinfo is None:
            since = since.replace(tzinfo=UTC)
        trader.cash_db, trader.cash_table, trader.cash_since = store.db, table, since
        monitor.live_since = since
        trader.start_cash = {Venue.KALSHI: settings.dry_run_kalshi_cash,
                             Venue.POLYMARKET_US: settings.dry_run_pm_cash}
    if role == "desk":
        from moneymaker.execution.bridge import CheckFile, LivePeer

        trader.reconciler = CheckFile(stale_s=settings.live_reconcile_stale_s)
        trader.reconciler.load()
        trader.peer = LivePeer(store.db, table, mode=mode)
        trader.peer.load()
    else:
        trader.reconciler = Reconciler(real, risk, scope, shards,
                                       busy=lambda: bool(trader.tasks), notify=notify,
                                       stale_s=settings.live_reconcile_stale_s, label=label)
        if live:
            held = trader.reconciler.rebuild(store.db, table, now)
            log.info("monitor.live_positions_rebuilt", trades=held,
                     markets=len(trader.reconciler.expected))
    if role != "trader":  # the desk watches the balances the live process reads
        trader.watch = BalanceWatch(store.db, table, treasury, limits.max_pair_notional,
                                    notify=notify,
                                    alert_days=settings.live_balance_alert_days,
                                    drain_days=settings.live_drain_days, label=label,
                                    since=trader.cash_since)
    executor.journal = trader.journal
    journal.feed = monitor.feed_at  # each row's feed lag at its decision
    trader.writer = journal   # closed at shutdown, flushing the queued rows
    trader.on_sizing = trader.sizing_hook
    lag_limits, silence = feed_limits(settings)
    trader.behind = trader.gate(lambda: monitor.behind(lag_limits, silence))
    rest = monitor.on_edge

    def first_live(pair, edge, started_at, now) -> None:
        """Gives the edge to the live trader first, then the paper traders."""
        try:
            trader.on_edge(pair, edge, started_at, now)
        except Exception as exc:
            log.warning("monitor.live_on_edge_failed", pair=pair.key, error=repr(exc)[:200])
        if rest is not None:
            rest(pair, edge, started_at, now)

    if role != "desk":
        monitor.on_edge = first_live
    monitor.live_mode = mode
    log.warning("monitor.live_trading", mode=mode, table=table,
                max_contracts=str(limits.max_contracts),
                max_pair_notional=str(limits.max_pair_notional),
                max_unhedged_notional=str(limits.max_unhedged_notional),
                max_open_unhedged_notional=str(limits.max_open_unhedged_notional),
                max_in_flight=trader.max_in_flight,
                max_daily_loss=str(limits.max_daily_loss), trade_cap=settings.live_trade_cap,
                entry_age_s=limits.min_signal_age_s, late_age_s=trader.late_age_s)
    return trader


def attach_live_desk(trader, updates: PhoneUpdates, kalshi, pm, paper=None):
    """Returns the desk (execution/desk.py) that sends the live process's alerts, with the
    paper trader's lines and fresh cash reads, and polls its halts every half second."""
    from moneymaker.execution.desk import LiveDesk

    async def read_cash(shard: int | None) -> dict:
        """Reads both venues' cash: Kalshi on the trade's shard."""
        k = await kalshi.get_balance(exchange_index=shard)
        p = await pm.get_balance()
        return {Venue.KALSHI: k.spendable, Venue.POLYMARKET_US: p.spendable}

    desk = LiveDesk(trader, trader.peer, updates.send_trade, updates.send_all, paper=paper,
                    read_cash=read_cash if trader.mode == "live" else None)
    desk.halt_poll = lambda now: updates.tick(now, first_refresh_done=False)
    log.info("monitor.live_desk", mode=trader.mode, table=trader.peer.table)
    return desk


def attach_phone_control(trader, updates: PhoneUpdates, settings: Settings):
    """Returns the Halt and Resume buttons' listener (execution/control.py) and puts the
    buttons on the alerts, or None when NTFY_CONTROL_TOPIC, CONTROL_TOKEN or alerts are off."""
    if (settings.ntfy_control_topic is None or settings.control_token is None
            or updates.notifier is None):
        return None
    from moneymaker.execution.control import PhoneControl

    control = PhoneControl(trader, settings.ntfy_server,
                           settings.ntfy_control_topic.get_secret_value(),
                           settings.control_token.get_secret_value(), notify=updates.send_trade)
    updates.resume_button[trader.executor.risk.halt_path] = control.button("resume")
    updates.halt_button = trader.halt_button = control.button("halt")
    log.info("monitor.phone_control", halt_file=str(trader.executor.risk.halt_path))
    return control


def attach_paper_trader(monitor: Monitor, store: MatchStore, settings: Settings, *,
                        shadow: bool = False):
    """Connects a paper AutoTrader to the monitor's live edges and books.

    Simulated fills use the monitor's books after that venue's paper latency, trades go to the
    paper_trades table, and paper halts use data/HALT.paper so they never block live trading.
    With shadow, the trader enters at PAPER_SHADOW_MIN_SIGNAL_AGE_S instead and has its own
    simulated cash, budgets, journal (paper_trades_shadow) and halt file (data/HALT.shadow);
    it receives the same edges after the main trader and leaves the monitor's paper status
    alone. Simulated orders only read the books, so neither trader changes what the other fills.
    """
    from moneymaker.execution.executor import Executor
    from moneymaker.execution.horizons import HorizonBudgets, series_by_horizon
    from moneymaker.execution.journal import BackgroundJournal
    from moneymaker.execution.paper import AutoTrader, SimulatedVenue, VenueClock
    from moneymaker.execution.risk import RiskLimits, RiskManager
    from moneymaker.treasury import Treasury, TreasuryConfig

    limits = RiskLimits(allowed_statuses=frozenset({"approved_equivalent", "auto_approved"}),
                        min_signal_age_s=(settings.paper_shadow_min_signal_age_s if shadow
                                          else settings.paper_min_signal_age_s),
                        max_book_age_s=settings.paper_max_book_age_s or None,
                        max_contracts=PAPER_MAX_CONTRACTS,
                        max_pair_notional=PAPER_MAX_PAIR_NOTIONAL,
                        max_unhedged_notional=PAPER_MAX_UNHEDGED_NOTIONAL,
                        hedge_rule=settings.hedge_rule,
                        hedge_max_loss_per_contract=settings.hedge_max_loss_per_contract,
                        hedge_max_loss_cap=settings.hedge_max_loss_cap)
    sim = {
        v: SimulatedVenue(v, monitor.book_for, monitor.market_for, lambda: monitor.fee_model,
                          latency_s=ms / 1000, cash=settings.paper_cash)
        for v, ms in ((Venue.KALSHI, settings.paper_kalshi_latency_ms),
                      (Venue.POLYMARKET_US, settings.paper_pm_latency_ms))
    }
    if settings.paper_pm_clock_check_s > 0:
        clock = VenueClock(settings.paper_pm_clock_check_s,
                           sim[Venue.POLYMARKET_US].depth_fraction,
                           fill_delay_s=settings.paper_pm_fill_delay_ms / 1000)
        sim[Venue.POLYMARKET_US].clock = clock
        monitor.pm_clocks.append(clock)
    budgets = HorizonBudgets()
    treasury = Treasury(TreasuryConfig(max_pair_notional=limits.max_pair_notional,
                                       max_venue_notional=budgets.total_budget))
    risk = RiskManager(limits, halt_path=Path("data/HALT.shadow" if shadow else "data/HALT.paper"))
    # Paper's rows are written on a thread, so its journal never holds the event loop that
    # the dry-run or live trader shares.
    journal = BackgroundJournal(store.db, "paper_trades_shadow" if shadow else "paper_trades")
    journal.feed = monitor.feed_at
    executor = Executor(dict(sim), monitor.fee_model, treasury, risk,
                        journal=journal.record,
                        first_leg_limit=settings.paper_first_leg_limit)
    lag_limits, silence = feed_limits(settings)
    if monitor.feed_cooldown is None and settings.paper_feed_cooldown_factor > 0:
        # Main and shadow traders share one cooldown: the same feeds, limits and breaches.
        monitor.feed_cooldown = FeedCooldown(
            lag_limits, silence, factor=settings.paper_feed_cooldown_factor,
            min_s=settings.paper_feed_cooldown_min_ms / 1000,
            max_s=settings.paper_feed_cooldown_max_ms / 1000, log_breaches=True)
    trader = AutoTrader(executor, limits, lambda: monitor.fee_model, sim, budgets=budgets,
                        behind=lambda: monitor.behind(lag_limits, silence),
                        max_start_delay_s=settings.paper_max_start_delay_ms / 1000 or None)
    trader.writer = journal
    trader.watched = lambda now: series_by_horizon(monitor.pairs.values(), now)
    if not shadow:
        trader.late_age_s = settings.paper_late_min_signal_age_s
        trader.wait_min_edge = settings.paper_wait_min_edge
        trader.late_window_s = settings.paper_late_window_s
        if trader.late_age_s > 0:
            log.info("monitor.paper_schedule", early_age_s=limits.min_signal_age_s,
                     late_age_s=trader.late_age_s, late_window_s=trader.late_window_s,
                     wait_min_edge=trader.wait_min_edge)
    if shadow:
        main = monitor.on_edge

        def both(pair, edge, started_at, now) -> None:
            """Gives the edge to the main trader, then the shadow, each failing on its own."""
            if main is not None:
                try:
                    main(pair, edge, started_at, now)
                except Exception as exc:
                    log.warning("monitor.on_edge_failed", pair=pair.key, error=repr(exc)[:200])
            trader.on_edge(pair, edge, started_at, now)

        monitor.on_edge = both
        apply_probed_latency(monitor, trader, store.db, datetime.now(UTC),
                             settings.paper_latency_mode == "sampled")
        monitor.shadow_age_s = limits.min_signal_age_s
        log.info("monitor.paper_shadow", min_signal_age_s=limits.min_signal_age_s)
        return trader
    monitor.on_edge = trader.on_edge
    monitor.paper_active = True
    monitor.paper_latency_ms = {v: s.latency_s * 1000 for v, s in sim.items()}
    apply_probed_latency(monitor, trader, store.db, datetime.now(UTC),
                         settings.paper_latency_mode == "sampled")
    log.info("monitor.paper_trading", pm_latency_ms=settings.paper_pm_latency_ms,
             kalshi_latency_ms=settings.paper_kalshi_latency_ms,
             cash=str(settings.paper_cash), first_leg_limit=settings.paper_first_leg_limit,
             max_feed_lag_ms=lag_limits, max_silence_ms=silence,
             feed_cooldown=(None if monitor.feed_cooldown is None else
                            {"factor": monitor.feed_cooldown.factor,
                             "min_ms": monitor.feed_cooldown.min_s * 1000,
                             "max_ms": monitor.feed_cooldown.max_s * 1000}),
             max_start_delay_ms=settings.paper_max_start_delay_ms)
    return trader


def attach_survival_recorder(monitor: Monitor, settings: Settings, session_uid: str):
    """Connects a passive survival recorder to the monitor's evaluations and closed episodes.

    It writes through its own SQLite connection from a worker thread and never trades.
    """
    from moneymaker.survival.recorder import RecorderConfig, SurvivalRecorder, TickWriter

    config = RecorderConfig(
        book_depth=settings.survival_book_depth, max_age_s=settings.survival_record_age_s,
        pm_latency_s=settings.survival_pm_latency_ms / 1000,
        kalshi_latency_s=settings.survival_kalshi_latency_ms / 1000,
        recovery_s=settings.survival_recovery_s, keep_min_s=settings.survival_keep_min_s,
        short_sample=settings.survival_short_sample, tick_ms=settings.survival_tick_ms,
        queue_max=settings.survival_queue_max, mark_s=settings.survival_mark_ms / 1000)
    recorder = SurvivalRecorder(session_uid, TickWriter(settings.match_db_path), config,
                                fee_model=lambda: monitor.fee_model)
    monitor.evaluate_listeners.append(recorder.on_evaluate)
    monitor.watchers.append(recorder.watching)
    monitor.close_listeners.append(recorder.on_close)
    recorder.book_updates = monitor.book_updates
    log.info("monitor.survival_recording", mode=settings.survival_engine, **config.as_dict())
    return recorder


def attach_survival_engine(monitor: Monitor, settings: Settings, session_uid: str):
    """Connects live survival predictions to the monitor's evaluations and closed episodes."""
    from moneymaker.survival.engine import EngineConfig, SurvivalEngine
    from moneymaker.survival.recorder import TickWriter

    config = EngineConfig(
        max_age_s=settings.survival_max_age_s,
        pm_latency_s=settings.survival_pm_latency_ms / 1000,
        kalshi_latency_s=settings.survival_kalshi_latency_ms / 1000,
        fit_days=settings.survival_fit_days, min_at_risk=settings.survival_min_at_risk,
        refit_min=settings.survival_refit_min, valid_since=settings.episodes_valid_since)
    engine = SurvivalEngine(session_uid, settings.match_db_path,
                            TickWriter(settings.match_db_path), config, processes=True)
    monitor.evaluate_listeners.append(engine.on_evaluate)
    monitor.close_listeners.append(engine.on_close)
    log.info("monitor.survival_engine", horizons=config.horizons, fit_days=config.fit_days,
             min_at_risk=config.min_at_risk, refit_min=config.refit_min)
    return engine


def survival_should_run(mode: str, elapsed_s: float, block_min: float) -> bool:
    """Returns whether recording is on at elapsed_s: always for on, alternating blocks else."""
    if mode == "on":
        return True
    if mode == "alternate":
        return int(elapsed_s // (block_min * 60)) % 2 == 0
    return False


def lag_quantiles(samples: list[float]) -> tuple[float | None, float | None]:
    """Returns the median and 95th percentile of feed lags in ms, or None with no samples."""
    from moneymaker.opportunities import percentile

    if not samples:
        return None, None
    return round(percentile(samples, 0.5), 1), round(percentile(samples, 0.95), 1)


def pm_first_text(pm) -> str | None:
    """Returns how many PM states each connection delivered first, as 'A:n B:m', or None."""
    first = getattr(pm, "ws_first", None)
    if not first:
        return None
    return " ".join(f"{chr(65 + i)}:{n}" for i, n in sorted(first.items()))


def bench_row(monitor: Monitor, probe: LagProbe, recorder, session_uid: str, at: datetime,
              updates: int, survival: dict, gc_probe: GcProbe | None = None) -> dict:
    """Returns one minute's monitor cost sample for the monitor_heartbeats table.

    Feed lags are receive time minus exchange time per venue: they grow when the event loop
    falls behind its sockets, which loop lag alone does not show.
    """
    from moneymaker.opportunities import percentile

    us = [s * 1e6 for s in monitor.book_samples]
    k50, k95 = lag_quantiles(monitor.feed_lag_ms.get("kalshi", []))
    p50, p95 = lag_quantiles(monitor.feed_lag_ms.get("pm", []))
    return {
        "k_lag_ms_p50": k50, "k_lag_ms_p95": k95, "pm_lag_ms_p50": p50, "pm_lag_ms_p95": p95,
        "listen_ms": round(monitor.listen_s * 1000, 1),
        "gc_ms": round(gc_probe.total_s * 1000, 1) if gc_probe is not None else None,
        "gc_runs": gc_probe.runs if gc_probe is not None else None,
        "session_uid": session_uid, "at": iso(at),
        "survival_active": int(recorder is not None and recorder.active), "updates": updates,
        "book_us_p50": round(percentile(us, 0.5), 1) if us else None,
        "book_us_p95": round(percentile(us, 0.95), 1) if us else None,
        "book_us_p99": round(percentile(us, 0.99), 1) if us else None,
        "loop_lag_ms_p95": probe.quantile(0.95), "loop_lag_ms_p99": probe.quantile(0.99),
        "survival_us_p95": survival.get("survival_us_p95"),
        "survival_us_p99": survival.get("survival_us_p99"),
        "survival_dropped": survival.get("survival_dropped"),
    }


async def run_monitor(
    scope: str,
    *,
    include: str | None = None,
    refresh_min: float = 5.0,
    match_min: float = 15.0,
    duration_s: float | None = None,
    settings: Settings | None = None,
    min_edge_per_contract: Decimal = Decimal("0.002"),
    log_dir: Path = Path("data/logs"),
    heartbeat_path: Path | None = HEARTBEAT_PATH,
) -> Monitor:
    """Monitors approved pairs live. Every refresh_min minutes it settles trades and rewrites
    the summary, and runs the template matcher too when the last run is match_min minutes
    old; a watched market's close also runs the matcher at once (Rollover), to find its
    successor.

    Stops after duration_s seconds when given, otherwise runs until cancelled or SIGTERM.
    """
    settings = settings or get_settings()
    if settings.auto_trading in ("dry-run", "live"):
        from moneymaker.execution.live import live_problems

        problems = live_problems(settings, settings.auto_trading)
        if problems:
            raise RuntimeError(f"AUTO_TRADING={settings.auto_trading} cannot start: "
                               + "; ".join(problems))
    store = MatchStore(settings.match_db_path)
    switch_before = sys.getswitchinterval()
    sys.setswitchinterval(SWITCH_INTERVAL_S)
    kalshi, pm = KalshiClient(settings), PolymarketUSClient(settings)
    if kalshi.signer is None:
        raise RuntimeError("monitor requires Kalshi keys for the WebSocket book stream")
    matcher = TemplateMatcher(store, scope, include=include)
    session_uid = uuid.uuid4().hex
    crashed = store.start_session(session_uid, iso(datetime.now(UTC)), code_version(), {
        "scope": scope, "include": include, "refresh_min": refresh_min, "match_min": match_min,
        "min_edge_per_contract": min_edge_per_contract, "auto_trading": settings.auto_trading,
        "paper_pm_latency_ms": settings.paper_pm_latency_ms,
        "paper_kalshi_latency_ms": settings.paper_kalshi_latency_ms,
        "paper_min_signal_age_s": settings.paper_min_signal_age_s,
        "paper_late_min_signal_age_s": settings.paper_late_min_signal_age_s,
        "paper_wait_min_edge": settings.paper_wait_min_edge,
        "paper_late_window_s": settings.paper_late_window_s,
        "paper_shadow_min_signal_age_s": settings.paper_shadow_min_signal_age_s,
        "survival": {k: v for k, v in settings.model_dump().items() if k.startswith("survival_")},
    })
    log.info("monitor.session", session=session_uid, crashed_before=crashed)
    monitor = Monitor(store, min_edge_per_contract=min_edge_per_contract, log_dir=log_dir,
                      feed_stale_s=settings.feed_stale_s or None,
                      session_uid=session_uid)
    recorder = engine = None
    if settings.survival_engine != "off":
        recorder = attach_survival_recorder(monitor, settings, session_uid)
        engine = attach_survival_engine(monitor, settings, session_uid)
    updates = PhoneUpdates.from_settings(settings, monitor.status_path)
    paper = (attach_paper_trader(monitor, store, settings)
             if settings.auto_trading in ("paper", "dry-run", "live") else None)
    shadow = (attach_paper_trader(monitor, store, settings, shadow=True)
              if paper is not None and settings.paper_shadow_min_signal_age_s > 0 else None)
    live = (attach_live_trader(monitor, store, settings, kalshi, pm, updates,
                               role="desk" if settings.live_process else "both")
            if settings.auto_trading in ("dry-run", "live") else None)
    if live is not None and paper is not None:
        live.twin = paper.outcome
    desk = (attach_live_desk(live, updates, kalshi, pm, paper)
            if live is not None and live.peer is not None else None)
    streams = Streams(
        {"kalshi": kalshi.stream_orderbooks, "pm": pm.stream_orderbooks}, monitor.on_book
    )
    monitor.expect_feeds(("kalshi", "pm"), datetime.now(UTC), FEED_START_GRACE_S)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    with contextlib.suppress(NotImplementedError, RuntimeError):
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    started = loop.time()
    next_refresh = next_beat = started
    last_match = float("-inf")
    last_updates = 0
    probe = LagProbe()
    probe_task = asyncio.create_task(probe.run())
    gc_probe = GcProbe()
    gc_probe.install()
    recorder_task = asyncio.create_task(recorder.run()) if recorder is not None else None
    marks_task = (asyncio.create_task(recorder.run_marks(
        monitor.clock, lambda: monitor.pairs, lambda: monitor.books))
        if recorder is not None else None)
    engine_task = (asyncio.create_task(engine.run(lambda: monitor.tracker.open.values(),
                                                  lambda: datetime.now(UTC)))
                   if engine is not None else None)
    monitor.status_window = timedelta(hours=settings.notify_every_hours)
    monitor.entry_age_s = settings.paper_min_signal_age_s
    monitor.entry_rule = rule_text(settings.paper_min_signal_age_s,
                                   settings.paper_late_min_signal_age_s,
                                   settings.paper_late_window_s)
    monitor.episodes_valid_since = settings.episodes_valid_since
    last_cpu = time.process_time()
    last_tick = datetime.now(UTC)
    refreshing: asyncio.Task | None = None
    kalshi.start_keepalive()
    pm.start_keepalive()
    live_task = (asyncio.create_task(live.run(settings.live_reconcile_s))
                 if live is not None else None)
    control = attach_phone_control(live, updates, settings) if live is not None else None
    control_task = asyncio.create_task(control.listen()) if control is not None else None
    desk_task = asyncio.create_task(desk.run()) if desk is not None else None

    freezer = HeapFreezer()
    rollover = Rollover()

    for trader in (live, paper, shadow):
        if trader is not None:
            trader.executor.loop_lag = probe.max_between

    async def quiet(limit_s: float = REFRESH_WAIT_S) -> None:
        """Waits until no live or dry-run trade is in flight, at most limit_s, so a
        refresh's work on the event loop never runs between a trade's orders."""
        if live is None:
            return
        deadline = loop.time() + limit_s
        while live.tasks and loop.time() < deadline:
            await asyncio.sleep(0.005)

    matcher.pause = quiet
    matcher.lag = probe.take_peak

    async def refresh(match: bool) -> None:
        """Settles trades and rewrites today's summary; with match, first runs the template
        matcher and resubscribes changed streams.

        Before each step that runs on the event loop it waits for live trades in flight to
        end (quiet), and each step's timing records the worst loop stall during it.
        """
        waited = loop.time()
        await quiet()
        watch = Stopwatch(probe.take_peak)
        timings: dict[str, float] = {"wait_start_ms": round((loop.time() - waited) * 1000, 1)}
        if match:
            try:
                run = await matcher.run(kalshi, pm, price=False,
                                        min_edge_per_contract=min_edge_per_contract)
                watch.lap("matcher_ms")
                timings.update(run.timings)
                monitor.fee_model = run.fee_model
                now_pairs = datetime.now(UTC)
                pairs = await run_read_only(store.db, lambda db: load_pairs(db, run, now_pairs))
                watch.lap("load_pairs_ms")
                await quiet()
                watch.lap("wait_pairs_ms")
                k_ids, p_ids = monitor.set_pairs(pairs)
                watch.lap("set_pairs_ms")
                restarted = [v for v, ids in (("kalshi", k_ids), ("pm", p_ids))
                             if await streams.set(v, ids)]
                watch.lap("resubscribe_ms")
                log.info("monitor.pairs", pairs=len(pairs), kalshi=len(k_ids), pm=len(p_ids),
                         resubscribed=restarted, matcher_s=round(run.elapsed_s, 1))
            except Exception as exc:
                log.warning("monitor.refresh_failed", error=repr(exc)[:300])
        await quiet()
        watch.lap("wait_settle_ms")
        from moneymaker.execution.settlement import settle_off_loop

        if paper is not None:
            for trader in (paper, shadow):
                if trader is not None:
                    apply_probed_latency(monitor, trader, store.db, datetime.now(UTC),
                                         settings.paper_latency_mode == "sampled")
            watch.lap("latency_ms")
            try:
                done = await settle_off_loop(store.db, kalshi, pm, datetime.now(UTC))
                if done:
                    log.info("monitor.paper_settled", trades=len(done),
                             net=float(sum(s.settled_net for s in done)))
            except Exception as exc:
                log.warning("monitor.paper_settle_failed", error=repr(exc)[:300])
            watch.lap("settle_paper_ms")
        if live is not None:
            try:
                table = "trades" if live.mode == "live" else "dry_trades"
                done = await settle_off_loop(store.db, kalshi, pm, datetime.now(UTC),
                                             trades=table)
                if done:
                    log.info("monitor.live_settled", table=table, trades=len(done),
                             net=float(sum(s.settled_net for s in done)))
                watch.lap("settle_live_ms")
                await live.recount_off_loop()
                watch.lap("recount_ms")
                if paper is not None:
                    for v, s in live.sim.items():
                        s.latency_s = paper.sim[v].latency_s
                        s.latency_samples_s = paper.sim[v].latency_samples_s
                        s.book_samples_s = paper.sim[v].book_samples_s
                        s.return_s = paper.sim[v].return_s
                monitor.live_lines = live.status_lines(datetime.now(UTC))
                watch.lap("live_lines_ms")
            except Exception as exc:
                log.warning("monitor.live_refresh_failed", error=repr(exc)[:300])
        try:
            await monitor.write_summary_off_loop(datetime.now(UTC), probe.take_peak)
            timings.update(monitor.summary_laps)
        except OSError as exc:
            log.warning("monitor.summary_failed", error=repr(exc))
        watch.lap("summary_status_ms")
        await quiet()
        watch.lap("wait_freeze_ms")
        frozen, swept = freezer.freeze()
        watch.lap("freeze_ms")
        timings.update(watch.laps)
        log.info("monitor.refresh_timing", **timings,
                 blocking_ms=round(sum(timings.get(k, 0.0) for k in REFRESH_BLOCKING), 1),
                 rss_mb=round(frozen / 2**20), gc_swept=swept)

    try:
        while not stop.is_set() and (duration_s is None or loop.time() - started < duration_s):
            now = loop.time()
            idle = refreshing is None or refreshing.done()
            if idle and now >= next_refresh:
                match = now - last_match >= match_min * 60
                refreshing = asyncio.create_task(refresh(match))
                if match:
                    rollover.started(now)
                    last_match = now
                next_refresh = now + refresh_min * 60
            elif idle and rollover.due(monitor.pairs.values(), datetime.now(UTC), now):
                log.info("monitor.rollover_refresh",
                         series=sorted("/".join(s) for s in rollover.chasing))
                refreshing = asyncio.create_task(refresh(True))
                rollover.started(now)
                last_match = now
            monitor.sweep()
            updates.feeds(datetime.now(UTC), monitor.stale)
            if recorder is not None and engine is not None:
                wall = datetime.now(UTC)
                running = survival_should_run(
                    settings.survival_engine, now - started, settings.survival_alternate_min)
                recorder.set_active(running, wall)
                engine.set_active(running, wall)
                recorder.expire(wall)
                engine.tick(wall)
            tick = datetime.now(UTC)
            if tick.astimezone().date() != last_tick.astimezone().date():
                with contextlib.suppress(OSError):
                    monitor.write_summary(last_tick)
            last_tick = tick
            if now >= next_beat:
                survival = recorder.heartbeat() if recorder is not None else {}
                if engine is not None:
                    survival.update(engine.heartbeat())
                with contextlib.suppress(Exception):
                    store.add_heartbeat(bench_row(monitor, probe, recorder, session_uid, tick,
                                                  monitor.updates - last_updates, survival,
                                                  gc_probe))
                log.info("monitor.heartbeat", **survival, pairs=len(monitor.pairs),
                         books_synced=monitor.synced_books(), books=len(monitor.books),
                         feed_stale=",".join(sorted(monitor.stale)) or None,
                         feed_stale_events=monitor.stale_events,
                         open_episodes=len(monitor.tracker.open),
                         episodes_closed=monitor.tracker.closed,
                         updates=monitor.updates - last_updates, skipped=monitor.skipped,
                         errors=monitor.errors,
                         feed_breaches=(monitor.feed_cooldown.breaches
                                        if monitor.feed_cooldown else None),
                         pm_ws_first=pm_first_text(pm),
                         pm_ws_dropped=getattr(pm, "ws_dropped", None),
                         loop_lag_ms_max=round(probe.max_ms, 1),
                         loop_lag_ms_p99=probe.p99(), **cost_fields(
                             monitor, monitor.updates - last_updates,
                             time.process_time() - last_cpu))
                updates.note_lag(probe.max_ms)
                updates.tick(datetime.now(UTC), first_refresh_done=refreshing is not None
                             and refreshing.done())
                probe.reset()
                gc_probe.reset()
                if hasattr(pm, "ws_first"):
                    pm.ws_first.clear()
                    pm.ws_dropped = 0
                monitor.listen_s = 0.0
                monitor.feed_lag_ms = defaultdict(Reservoir)
                last_cpu = time.process_time()
                monitor.book_s = monitor.book_max_s = 0.0
                monitor.skipped = 0
                monitor.book_samples = Reservoir()
                monitor.venue_gap_max_s = {}
                if heartbeat_path is not None:
                    touch_heartbeat(heartbeat_path, tick)
                last_updates = monitor.updates
                next_beat = now + HEARTBEAT_S
            await asyncio.sleep(TICK_S)
    finally:
        log.info("monitor.stopping", episodes_closed=monitor.tracker.closed,
                 open_episodes=len(monitor.tracker.open))
        if refreshing is not None and not refreshing.done():
            refreshing.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await refreshing
        probe_task.cancel()
        gc_probe.remove()
        with contextlib.suppress(asyncio.CancelledError):
            await probe_task
        await updates.close()
        await streams.stop_all()
        for task in (control_task, desk_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        if desk is not None:
            await desk.drain()
        if live_task is not None:
            live_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await live_task
        for trader in (live, paper, shadow):
            if trader is not None:
                await trader.drain()
                writer = getattr(trader, "writer", None)
                if writer is not None:
                    await asyncio.to_thread(writer.close)
        monitor.tracker.close_all(datetime.now(UTC))
        for task in (recorder_task, marks_task, engine_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        if engine is not None:
            await engine.stop(datetime.now(UTC))
        if recorder is not None:
            await recorder.stop(datetime.now(UTC))
        with contextlib.suppress(OSError):
            monitor.write_summary(datetime.now(UTC))
        store.end_session(session_uid, iso(datetime.now(UTC)),
                          ticks=None if recorder is None else recorder.ticks,
                          dropped=None if recorder is None else recorder.dropped)
        await kalshi.aclose()
        await pm.aclose()
        store.close()
        sys.setswitchinterval(switch_before)
    return monitor


def opportunities_report(
    store: MatchStore, hours: float, *, merge_gap_s: float = MERGE_GAP_S,
    min_seconds: float = MIN_SECONDS, show_all: bool = False,
    valid_since: datetime | None = None,
) -> str:
    """Returns the plain-text summary of episodes that started in the last hours, and not
    before valid_since."""
    end = datetime.now(UTC)
    start = end - timedelta(hours=hours)
    if valid_since is not None and valid_since > start:
        start = valid_since
    rows = store.opportunities_between(iso(start), iso(end + timedelta(seconds=1)))
    summary = summarize(
        rows, start=iso(start), end=iso(end), merge_gap_s=merge_gap_s,
        min_seconds=0.0 if show_all else min_seconds,
    )
    return render_text(summary, show_all=show_all)
