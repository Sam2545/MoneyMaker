"""The live (or dry-run) trader in a process of its own (docs/LIVE.md, "Two processes").

The monitor process also records episodes, runs the paper traders, the survival engine and the
status files; their work stalled its event loop by over 100 ms about 40 times a day, which
delays any live trade that falls in a stall. This process holds what live trading needs and
nothing else: both venues' book streams for the watched pairs, the edge and episode logic (the
monitor's own code, so it decides as the monitor did), the live trader with its executor, risk
limits and journal, its own position checks and balance reads, and its own template matcher,
which finds each new 15-minute pair on a thread of its own.

It runs without the monitor: the monitor's desk only reports on it (alerts, phone buttons,
settlement, status). When the desk has been silent for 10 minutes it pauses until it is back,
so it never trades for long without alerts or a working Halt button.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import signal
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import structlog

from moneymaker.config import Settings, get_settings
from moneymaker.execution.bridge import (
    CHECK_PATH,
    DESK_PATH,
    RESUME_PATH,
    STATE_EVERY_S,
    STATE_PATH,
    DeskWatch,
    FileWriter,
    Outbox,
    ResumeWatch,
    write_check,
    write_json,
)
from moneymaker.execution.gate import GATE
from moneymaker.execution.live import (
    LiveTrader,
    no_fill_message,
    spend_by_venue,
    trade_lines,
)
from moneymaker.execution.paper import EPISODE
from moneymaker.fees import FeeModel
from moneymaker.fees import fee_model as make_fee_model
from moneymaker.matching.autoapprove import rules_assets
from moneymaker.matching.pipeline import SCOPES
from moneymaker.matching.review import template as series_template
from moneymaker.matching.store import MatchStore, Routed, run_read_only
from moneymaker.models import Market, MarketStatus
from moneymaker.monitor import (
    FEED_START_GRACE_S,
    MONITORED,
    SWITCH_INTERVAL_S,
    FeedCooldown,
    GcProbe,
    HeapFreezer,
    LagProbe,
    Monitor,
    MonitoredPair,
    Rollover,
    Streams,
    attach_live_trader,
    cost_fields,
    feed_limits,
    touch_heartbeat,
)
from moneymaker.next_window import NextWindow, merge
from moneymaker.speed import SpeedTape
from moneymaker.venues.kalshi.client import KalshiClient
from moneymaker.venues.polymarket_us.client import PolymarketUSClient

log = structlog.get_logger(__name__)

HEARTBEAT_PATH = Path("data/live.heartbeat")
DRY_HEARTBEAT_PATH = Path("data/live-dry.heartbeat")
TICK_S = 0.25
HEARTBEAT_S = 60.0
PAIRS_EVERY_S = 5.0
PAIRS_FAST_S = 1.0
MATCH_EVERY_S = 900.0
CHORES_EVERY_S = 300.0
STALL_LOG_MS = 10.0
QUIET_WAIT_S = 10.0
MARKETS_FRESH_S = 3600.0
"""A stored market snapshot older than this is not trusted as open: the matchers (this
process's and the monitor's) rewrite the snapshots of open markets on every run (every 15
minutes at most)."""

PAIRS_SQL = f"""
SELECT m.kalshi_id, m.pm_id, m.status, m.relation, m.polarity, m.direction,
       k.snapshot AS k_snapshot, p.snapshot AS p_snapshot
FROM matches m
JOIN markets k ON k.venue = 'kalshi' AND k.market_id = m.kalshi_id
JOIN markets p ON p.venue = 'polymarket_us' AND p.market_id = m.pm_id
WHERE m.status IN ({','.join('?' * len(MONITORED))})
  AND k.updated_at >= ? AND p.updated_at >= ?
"""


def read_pairs(db: sqlite3.Connection, include: str | None, now: datetime) -> list[MonitoredPair]:
    """Returns the approved pairs whose stored markets are both open, not closed by now,
    match include (a regex on each market's id or title, as the monitor's --match) and were
    stored within MARKETS_FRESH_S. db may be a worker thread's own read-only connection."""
    fresh = (now - timedelta(seconds=MARKETS_FRESH_S)).isoformat()
    pattern = re.compile(include, re.IGNORECASE) if include else None
    out = []
    for row in db.execute(PAIRS_SQL, (*MONITORED, fresh, fresh)):
        k = Market.model_validate_json(row[6])
        p = Market.model_validate_json(row[7])
        if k.status is not MarketStatus.OPEN or p.status is not MarketStatus.OPEN:
            continue
        if pattern is not None and not all(
                pattern.search(f"{m.venue_market_id} {m.title}") for m in (k, p)):
            continue
        routed = Routed(row[2], row[3], row[4], row[5])
        pair = MonitoredPair(k, p, row[2], routed, ",".join(sorted(rules_assets(k.rules))) or "-",
                             series_template(row[0], row[1]))
        if not pair.closes_by(now):
            out.append(pair)
    return sorted(out, key=lambda q: q.key)


async def read_fee_model(kalshi: KalshiClient, scope: str) -> FeeModel:
    """Returns the Kalshi fee model from the scope's series, as the monitor's matcher builds
    it (pipeline.fetch_markets)."""
    _, categories = SCOPES[scope]
    lists = await asyncio.gather(*(kalshi.list_series(category=c) for c in categories))
    multipliers = {s["ticker"]: Decimal(str(s["fee_multiplier"]))
                   for ss in lists for s in ss if s.get("fee_multiplier") is not None}
    return make_fee_model(multipliers)


@dataclass
class PairWatch:
    """Decides when to reread the pairs from the database: every PAIRS_EVERY_S, or PAIRS_FAST_S
    while no pair is watched or a watched pair has closed, as at a 15-minute rollover before a
    matcher has stored the successor."""

    every_s: float = PAIRS_EVERY_S
    fast_s: float = PAIRS_FAST_S
    last_at: float = float("-inf")
    keys: tuple = field(default_factory=tuple)

    def due(self, pairs, wall: datetime, now: float) -> bool:
        """Returns True when a reread should start at loop time now."""
        waiting = not pairs or any(p.closes_by(wall) for p in pairs)
        return now - self.last_at >= (self.fast_s if waiting else self.every_s)


class MatcherThread:
    """The template matcher (matching/templates.py) on a thread of its own, with its own event
    loop, venue clients and database connection, so fetching and matching markets never holds
    the trading loop. It stores the open markets and approved pairs as the monitor's matcher
    does; the trading loop reads them back with read_pairs."""

    def __init__(self, settings: Settings, scope: str, include: str | None) -> None:
        self.settings, self.scope, self.include = settings, scope, include
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, name="live-matcher",
                                       daemon=True)
        self.thread.start()
        self.matcher = self.store = self.kalshi = self.pm = None

    async def _run(self):
        from moneymaker.matching.templates import TemplateMatcher

        GATE.wait("matcher")  # a pass never starts while a trade is in flight

        if self.matcher is None:
            self.store = MatchStore(self.settings.match_db_path)
            self.kalshi = KalshiClient(self.settings)
            self.pm = PolymarketUSClient(self.settings)
            self.matcher = TemplateMatcher(self.store, self.scope, include=self.include)
        try:
            return await self.matcher.run(self.kalshi, self.pm, price=False)
        except httpx.TransportError as exc:
            # The venues close connections idle between runs (up to 15 minutes): the first
            # request after a pause can find its pooled connection gone. Retry at once.
            log.info("live_process.match_retry", error=repr(exc)[:200])
            return await self.matcher.run(self.kalshi, self.pm, price=False)

    async def run(self):
        """Runs one matcher pass on the thread; returns its TemplateRun."""
        return await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(self._run(), self.loop))

    async def _close(self) -> None:
        for client in (self.kalshi, self.pm):
            if client is not None:
                with contextlib.suppress(Exception):
                    await client.aclose()
        if self.store is not None:
            self.store.close()

    async def close(self) -> None:
        """Closes the clients and the connection, then stops the thread."""
        with contextlib.suppress(Exception):
            await asyncio.wait_for(asyncio.wrap_future(
                asyncio.run_coroutine_threadsafe(self._close(), self.loop)), 10)
        self.loop.call_soon_threadsafe(self.loop.stop)
        await asyncio.to_thread(self.thread.join, 10)


def kalshi_reader_fields(kalshi: Any) -> dict[str, Any]:
    """Returns the heartbeat's fields on the Kalshi reader process, or none without one: the
    changes each connection delivered first and the duplicates dropped (since the last
    resubscribe), and the reader's CPU seconds since it started."""
    reader = getattr(kalshi, "reader", None)
    if reader is None:
        return {}
    return {
        "kalshi_ws_first": " ".join(f"{chr(65 + i)}:{n}"
                                    for i, n in sorted(reader.first.items())) or None,
        "kalshi_ws_dropped": reader.dropped,
        "kalshi_reader_cpu_s": round(reader.cpu_s, 1),
        "kalshi_reader_off": kalshi.reader_off,
    }


def process_settings(settings: Settings, mode: str, trade_cap: int | None) -> Settings:
    """Returns settings for mode. Dry-run forces LIVE_TRADING off, so its clients refuse any
    real order even when the shared .env enables live trading for the live process."""
    update: dict = {"auto_trading": mode}
    if mode == "dry-run":
        update["live_trading"] = False
    if trade_cap is not None:
        update["live_trade_cap"] = trade_cap
    return settings.model_copy(update=update)


@dataclass
class ProcessTrader(LiveTrader):
    """The live process's trader: LiveTrader, checking its own positions, with its alerts posted
    to the desk (bridge.Outbox) instead of sent, its state and position checks written for the
    desk, a phone Resume read from the desk's resume file, and a pause while the desk is down
    (bridge.DeskWatch)."""

    outbox: Any = None
    state_path: Path = STATE_PATH
    check_path: Path = CHECK_PATH
    # Writes the state and check files off the trading loop (bridge.FileWriter); None writes
    # them in place.
    files: Any = None
    resumes: ResumeWatch = field(default_factory=ResumeWatch)
    desk: DeskWatch | None = None
    began: datetime = field(default_factory=lambda: datetime.now(UTC))
    started: int = 0

    def on_edge(self, pair, edge, started_at, now) -> None:
        """LiveTrader.on_edge, closing the trade gate (execution/gate.py) for each trade it
        starts until that trade's task ends, so no background thread starts work meanwhile."""
        before = set(self.tasks)
        super().on_edge(pair, edge, started_at, now)
        for task in self.tasks - before:
            GATE.close()
            task.add_done_callback(lambda _t: GATE.open())

    async def _trade(self, *args, **kwargs) -> None:
        """Counts each trade as it starts, for the desk's position checks."""
        self.started += 1
        await super()._trade(*args, **kwargs)

    async def announce(self, plan, result, twin=None) -> None:
        """Posts the trade's alert; the desk adds the paper and cash lines (LiveTrader.announce)."""
        try:
            title, lines = trade_lines(plan, result, self.label)
            virtual = None
            if self.virtual:
                self.refresh_treasury(datetime.now(UTC))
                virtual = {v.value: str(c) for v, c in self.cash().items()}
            self.outbox.post("trade", title=title, lines=lines,
                             spent={v.value: str(x) for v, x in spend_by_venue(result).items()},
                             shard=plan.kalshi.market.exchange_index,
                             urgent=result.status != "hedged", virtual_cash=virtual,
                             episode=episode_json(EPISODE.get()))
        except Exception as exc:
            log.warning("live.trade_alert_failed", error=repr(exc)[:200])

    def _send_no_fill(self, plan, result, paper) -> None:
        """Posts the no-fill alert; the desk adds the paper lines."""
        try:
            title, body = no_fill_message(plan, result, self.label)
            self.outbox.post("no_fill", title=title, body=body,
                             episode=episode_json(EPISODE.get()))
        except Exception as exc:
            log.warning("live.trade_alert_failed", error=repr(exc)[:200])

    def watch_resume(self, now: datetime) -> None:
        """The desk sends the resume alerts."""

    def stop_reason(self, now: datetime) -> str | None:
        """LiveTrader.stop_reason, then a pause while the monitor's desk is down."""
        why = super().stop_reason(now)
        if why is None and self.desk is not None:
            why = self.desk.stop_reason(now)
        return why

    def state(self, now: datetime) -> dict:
        """Returns what the desk reads from the state file."""
        return {"at": now.isoformat(), "began": self.began.isoformat(), "mode": self.mode,
                "started": self.started, "in_flight": len(self.tasks),
                "stop": self.stop_reason(now), "left": str(self.executor.risk.left),
                "filled": self.filled, "pid": os.getpid()}

    def write_state(self, now: datetime) -> None:
        """Writes the state file for the desk."""
        if self.files is not None:
            self.files.put(self.state_path, self.state(now))
            return
        with contextlib.suppress(OSError):
            write_json(self.state_path, self.state(now))

    def poll_resume(self) -> bool:
        """Clears the halt after a phone Resume once the HALT file is gone, restarting the
        trade cap's count, as the monitor's resume did. Returns True when it resumed."""
        if not self.resumes.pressed():
            return False
        risk = self.executor.risk
        if risk.halt_path.exists():
            log.warning("live_process.resume_ignored", reason="HALT file still present")
            return False
        risk.resume()
        self.filled = 0
        log.warning("live_process.resumed")
        return True

    async def run(self, every_s: float = TICK_S, check_s: float = 30.0) -> None:
        """Checks positions and reads balances every check_s (LiveTrader.run, without the alerts
        the desk sends), and every every_s reads the Resume file and writes the state, until
        cancelled."""
        self.resumes.start()
        checks = asyncio.create_task(self.check_loop(check_s))
        loop = asyncio.get_running_loop()
        last_state = 0.0
        try:
            while True:
                now = datetime.now(UTC)
                try:
                    self.poll_resume()
                    if loop.time() - last_state >= STATE_EVERY_S:
                        self.write_state(now)
                        last_state = loop.time()
                except Exception as exc:
                    log.warning("live_process.tick_failed", error=repr(exc)[:300])
                await asyncio.sleep(every_s)
        finally:
            checks.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await checks

    async def check_loop(self, every_s: float) -> None:
        """Checks positions, reloads the balances and writes the check for the desk, every
        every_s until cancelled. A check skipped for a trade in flight runs again 1 s later."""
        while True:
            rec = self.reconciler
            before = (rec.checks, rec.failures)
            try:
                await rec.check()
            except Exception as exc:
                rec.failures += 1
                log.warning("live.reconcile_failed", error=repr(exc)[:300])
            if (rec.checks, rec.failures) == before:  # skipped: a trade was in flight
                await asyncio.sleep(1.0)
                continue
            try:
                self.refresh_treasury(datetime.now(UTC))
                write_check(self.check_path, rec, self.files)
            except Exception as exc:
                log.warning("live_process.check_write_failed", error=repr(exc)[:300])
            await asyncio.sleep(every_s)


def episode_json(episode: tuple | None) -> list | None:
    """Returns an episode key ((kalshi id, pm id), started_at) as JSON for the desk."""
    if episode is None:
        return None
    (kid, pid), started = episode
    return [kid, pid, started.isoformat()]


def schedstat_wait_ns() -> int | None:
    """Returns how long this process has waited, runnable, for a CPU (Linux), or None."""
    try:
        return int(Path("/proc/self/schedstat").read_text().split()[1])
    except (OSError, IndexError, ValueError):
        return None


class StallProbe(LagProbe):
    """LagProbe that logs each stall of at least stall_ms with what filled it: garbage
    collection, book messages handled (count and time), and time spent waiting for a CPU
    while runnable (another process held the core)."""

    def __init__(self, monitor: Monitor, gc_probe: GcProbe, trades: set,
                 stall_ms: float = STALL_LOG_MS) -> None:
        """Watches monitor's book counters, gc_probe and trades (the trades in flight)."""
        super().__init__()
        self.monitor, self.gc_probe, self.trades = monitor, gc_probe, trades
        self.stall_ms = stall_ms
        self.stalls = 0
        self.rebase()

    def rebase(self) -> None:
        """Takes the counters now; call after the heartbeat resets them."""
        m = self.monitor
        self.prev = (m.updates, m.book_s, self.gc_probe.total_s, self.gc_probe.runs,
                     schedstat_wait_ns())

    async def run(self) -> None:
        """Wakes every interval_s, records how late, and logs each stall's causes."""
        loop = asyncio.get_running_loop()
        while True:
            due = loop.time() + self.interval_s
            await asyncio.sleep(self.interval_s)
            now = loop.time()
            lag = max(0.0, (now - due) * 1000)
            self.record(lag, now)
            prev = self.prev
            self.rebase()
            if lag < self.stall_ms:
                continue
            self.stalls += 1
            cur = self.prev
            wait = (None if prev[4] is None or cur[4] is None
                    else round((cur[4] - prev[4]) / 1e6, 1))
            log.info("live_process.stall", lag_ms=round(lag, 1), books=cur[0] - prev[0],
                     book_ms=round((cur[1] - prev[1]) * 1000, 1),
                     gc_ms=round((cur[2] - prev[2]) * 1000, 1), gc_runs=cur[3] - prev[3],
                     cpu_wait_ms=wait, in_flight=len(self.trades))


def sample_speed(tape: SpeedTape | None, monitor: Monitor) -> None:
    """Takes the speed tape's sample of every watched pair's books; the main loop calls it
    once per TICK_S, which is the 250 ms the research marks use."""
    if tape is None:
        return
    try:
        tape.sample(time.time(), monitor.pairs, monitor.books)
    except Exception as exc:
        log.warning("live_process.speed_sample_failed", error=repr(exc)[:200])


async def run_live_process(
    scope: str,
    *,
    include: str | None = None,
    mode: str | None = None,
    trade_cap: int | None = None,
    duration_s: float | None = None,
    settings: Settings | None = None,
    heartbeat_path: Path | None = None,
    state_path: Path = STATE_PATH,
    check_path: Path = CHECK_PATH,
    resume_path: Path = RESUME_PATH,
    desk_path: Path = DESK_PATH,
    match: bool = True,
    position_check: bool = True,
) -> Monitor | None:
    """Runs the live (or dry-run) trader alone until cancelled, SIGTERM or duration_s. mode
    None takes AUTO_TRADING, and returns at once unless LIVE_PROCESS is on; live always needs
    LIVE_PROCESS, so the monitor (which then keeps only its desk) never trades too. It trades,
    checks its positions and finds its pairs on its own; the monitor's desk (execution/desk.py)
    sends every alert and answers the phone buttons. It trades once its first position check
    passes, and pauses while the desk has been silent for 10 minutes. trade_cap replaces
    LIVE_TRADE_CAP; without match it only reads the pairs the monitor's matcher stores; without
    position_check (dry-run only) its checks read balances but compare no positions.
    """
    settings = settings or get_settings()
    if mode is None:
        mode = settings.auto_trading
        if mode not in ("dry-run", "live") or not settings.live_process:
            log.warning("live_process.off", auto_trading=mode,
                        live_process=settings.live_process,
                        reason="the monitor trades itself unless LIVE_PROCESS=true and "
                               "AUTO_TRADING is dry-run or live")
            return None
    if mode not in ("dry-run", "live"):
        raise ValueError(f"mode must be dry-run or live, not {mode}")
    if mode == "live" and not position_check:
        raise ValueError("live trading always checks positions")
    if mode == "live" and not settings.live_process:
        raise RuntimeError("live trading in its own process needs LIVE_PROCESS=true, so the "
                           "monitor never trades too")
    from moneymaker.execution.live import live_problems

    settings = process_settings(settings, mode, trade_cap)
    problems = live_problems(settings, mode)
    if problems:
        raise RuntimeError(f"live process ({mode}) cannot start: " + "; ".join(problems))
    heartbeat_path = heartbeat_path or (HEARTBEAT_PATH if mode == "live" else DRY_HEARTBEAT_PATH)
    store = MatchStore(settings.match_db_path)
    switch_before = sys.getswitchinterval()
    sys.setswitchinterval(SWITCH_INTERVAL_S)
    kalshi, pm = KalshiClient(settings), PolymarketUSClient(settings)
    if kalshi.signer is None:
        raise RuntimeError("the live process needs Kalshi keys for the book stream")
    monitor = Monitor(store, feed_stale_s=settings.feed_stale_s or None, record_episodes=False)
    lag_limits, silence = feed_limits(settings)
    if settings.paper_feed_cooldown_factor > 0:
        # The same cooldown the paper trader gives the monitor's live trader.
        monitor.feed_cooldown = FeedCooldown(
            lag_limits, silence, factor=settings.paper_feed_cooldown_factor,
            min_s=settings.paper_feed_cooldown_min_ms / 1000,
            max_s=settings.paper_feed_cooldown_max_ms / 1000, log_breaches=True)
    outbox = Outbox(store.db)
    trader = attach_live_trader(monitor, store, settings, kalshi, pm, None, role="trader",
                                trader_cls=ProcessTrader, outbox=outbox)
    trader.outbox, trader.state_path, trader.check_path = outbox, state_path, check_path
    trader.files = FileWriter()
    trader.resumes = ResumeWatch(resume_path)
    trader.desk = DeskWatch(desk_path, began=trader.began)
    trader.reconciler.compare = position_check
    trader.speed = SpeedTape()
    log.warning("live_process.start", mode=mode, include=include,
                trade_cap=settings.live_trade_cap, halt_file=str(trader.executor.risk.halt_path))

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    with contextlib.suppress(NotImplementedError, RuntimeError):
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    gc_probe = GcProbe()
    gc_probe.install()
    probe = StallProbe(monitor, gc_probe, trader.tasks)
    probe_task = asyncio.create_task(probe.run())
    trader.executor.loop_lag = probe.max_between
    freezer = HeapFreezer()
    streams = Streams({"kalshi": kalshi.stream_orderbooks, "pm": pm.stream_orderbooks},
                      monitor.on_book)

    async def quiet_moment(limit_s: float = QUIET_WAIT_S) -> None:
        """Waits until no trade is in flight, at most limit_s, so housekeeping on the event
        loop never runs between a trade's orders."""
        deadline = loop.time() + limit_s
        while trader.tasks and loop.time() < deadline:
            await asyncio.sleep(0.005)

    try:
        monitor.fee_model = await read_fee_model(kalshi, scope)
    except Exception as exc:
        log.warning("live_process.fees_failed", error=repr(exc)[:300])
    watch = PairWatch()
    matcher = MatcherThread(settings, scope, include) if match else None
    rollover = Rollover()
    upcoming = NextWindow()
    trade_edge = monitor.on_edge

    def open_edge(pair, edge, started_at, now) -> None:
        """Passes an edge on unless its pair is a prefetched next window not open yet."""
        if upcoming.ready(pair, now) and trade_edge is not None:
            trade_edge(pair, edge, started_at, now)

    monitor.on_edge = open_edge

    async def refresh_pairs() -> None:
        """Rereads the pairs on a worker thread and resubscribes the streams if they changed."""
        watch.last_at = loop.time()
        now = datetime.now(UTC)
        try:
            pairs = await run_read_only(store.db, lambda db: read_pairs(db, include, now))
        except Exception as exc:
            log.warning("live_process.pairs_failed", error=repr(exc)[:300])
            return
        pairs = [p for p in merge(pairs, upcoming.offer(now)) if not p.closes_by(now)]
        keys = tuple(p.key for p in pairs)
        if keys == watch.keys:
            return
        await quiet_moment()
        k_ids, p_ids = monitor.set_pairs(pairs)
        watch.keys = keys
        # A market set that only shrank keeps its streams: dropping a closed window's
        # market at the open would otherwise restart the feed of the window just opened (its
        # books were subscribed before the open). The next real change resubscribes exactly.
        restarted = [v for v, ids in (("kalshi", k_ids), ("pm", p_ids))
                     if not (ids and ids <= streams.ids.get(v, frozenset()))
                     and await streams.set(v, ids)]
        log.info("live_process.pairs", pairs=len(pairs), resubscribed=restarted,
                 keys=[f"{k} / {p}" for k, p in keys])
        await quiet_moment()
        freezer.freeze()

    async def run_matcher() -> None:
        """Runs the matcher on its thread, then takes its fee model and rereads the pairs."""
        try:
            run = await matcher.run()
        except Exception as exc:
            log.warning("live_process.match_failed", error=repr(exc)[:300])
            return
        if run.fee_model is not None:
            monitor.fee_model = run.fee_model
        log.info("live_process.matched", pairs=len(run.pairs), new=run.new_auto,
                 elapsed_s=round(run.elapsed_s, 1), full=run.full_fetch)
        await refresh_pairs()

    async def prefetch(prevs) -> None:
        """Fetches the next window's pairs ahead of the rollover (next_window.py)."""
        try:
            await upcoming.fetch(prevs, kalshi, pm, loop.time())
        except Exception as exc:
            log.warning("live_process.prefetch_failed", error=repr(exc)[:300])

    async def resync(venues: set[str]) -> None:
        """Restarts a venue's book stream once when an opened next-window book never synced."""
        await quiet_moment()
        for venue in sorted(venues):
            ids = streams.ids.pop(venue, None)
            if ids:
                await streams.set(venue, set(ids))
        log.info("live_process.next_window_resync", venues=sorted(venues))

    async def chores() -> None:
        """Rereads dry-run's virtual cash and order delays, off the event loop."""
        if trader.virtual:
            try:
                await trader.recount_off_loop()
            except Exception as exc:
                log.warning("live_process.recount_failed", error=repr(exc)[:300])
        if trader.sim:
            await apply_delays_off_loop(store.db, trader, settings)

    await refresh_pairs()
    monitor.expect_feeds(("kalshi", "pm"), datetime.now(UTC), FEED_START_GRACE_S)
    kalshi.start_keepalive()
    pm.start_keepalive()
    order_watch = None
    if settings.pm_private_ws_watch and pm.signer is not None:
        from moneymaker.venues.polymarket_us.private_ws import PrivateOrderWatch

        order_watch = PrivateOrderWatch(pm)
        order_watch.start()
    trader_task = asyncio.create_task(trader.run(check_s=settings.live_reconcile_s))
    started = next_beat = loop.time()
    next_chores = started + 5.0
    next_match = started if matcher is not None else float("inf")
    last_cpu, last_updates = time.process_time(), 0
    pairs_task: asyncio.Task | None = None
    housekeeping: asyncio.Task | None = None
    matching: asyncio.Task | None = None
    fetching: asyncio.Task | None = None
    syncing: asyncio.Task | None = None
    try:
        while not stop.is_set() and (duration_s is None or loop.time() - started < duration_s):
            now = loop.time()
            wall = datetime.now(UTC)
            pairs = list(monitor.pairs.values())
            if fetching is None or fetching.done():
                wanted = upcoming.wanted(pairs, wall, now)
                if wanted:
                    fetching = asyncio.create_task(prefetch(wanted))
            if upcoming.due_to_offer(wall):
                watch.last_at = float("-inf")
            if syncing is None or syncing.done():
                stale = upcoming.unsynced(monitor.books, wall)
                if stale:
                    syncing = asyncio.create_task(resync(stale))
            if (pairs_task is None or pairs_task.done()) and watch.due(pairs, wall, now):
                pairs_task = asyncio.create_task(refresh_pairs())
            if matcher is not None and (matching is None or matching.done()):
                chasing = rollover.due(pairs, wall, now)
                if now >= next_match or chasing:
                    matching = asyncio.create_task(run_matcher())
                    rollover.started(now)
                    next_match = now + MATCH_EVERY_S
            if (housekeeping is None or housekeeping.done()) and now >= next_chores:
                housekeeping = asyncio.create_task(chores())
                next_chores = now + CHORES_EVERY_S
            monitor.sweep()
            sample_speed(trader.speed, monitor)
            if now >= next_beat:
                log.info("live_process.heartbeat", mode=mode, pairs=len(monitor.pairs),
                         books_synced=monitor.synced_books(), books=len(monitor.books),
                         open_episodes=len(monitor.tracker.open),
                         updates=monitor.updates - last_updates, skipped=monitor.skipped,
                         feed_stale=",".join(sorted(monitor.stale)) or None,
                         stop=trader.stop_reason(wall), in_flight=len(trader.tasks),
                         **GATE.stats(),
                         loop_lag_ms_max=round(probe.max_ms, 1),
                         loop_lag_ms_p99=probe.p99(), loop_lag_ms_p999=probe.quantile(0.999),
                         desk_silent_s=round((wall - trader.desk.seen()).total_seconds()),
                         checks=trader.reconciler.checks,
                         check_failures=trader.reconciler.failures,
                         stalls=probe.stalls, gc_ms=round(gc_probe.total_s * 1000, 1),
                         gc_runs=gc_probe.runs, outbox_failed=outbox.failed,
                         **kalshi_reader_fields(kalshi),
                         **cost_fields(monitor, monitor.updates - last_updates,
                                       time.process_time() - last_cpu))
                probe.reset()
                probe.stalls = 0
                gc_probe.reset()
                last_cpu, last_updates = time.process_time(), monitor.updates
                monitor.book_s = monitor.book_max_s = 0.0
                monitor.skipped = 0
                monitor.venue_gap_max_s = {}
                probe.rebase()
                touch_heartbeat(heartbeat_path, wall)
                next_beat = now + HEARTBEAT_S
            await asyncio.sleep(TICK_S)
    finally:
        log.info("live_process.stopping", in_flight=len(trader.tasks))
        for task in (pairs_task, housekeeping, matching, fetching, syncing, trader_task,
                     probe_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await trader.drain()
        if trader.writer is not None:
            await asyncio.to_thread(trader.writer.close)
        gc_probe.remove()
        await streams.stop_all()
        monitor.tracker.close_all(datetime.now(UTC))
        await asyncio.to_thread(outbox.close)
        if trader.files is not None:
            await asyncio.to_thread(trader.files.flush)
        if order_watch is not None:
            order_watch.stop()
        if matcher is not None:
            await matcher.close()
        await kalshi.aclose()
        await pm.aclose()
        store.close()
        sys.setswitchinterval(switch_before)
    return monitor


async def run_live_desk(
    scope: str,
    *,
    include: str | None = None,
    mode: str = "dry-run",
    quiet: bool = False,
    duration_s: float | None = None,
    settings: Settings | None = None,
) -> None:
    """Runs the monitor's live desk (execution/desk.py) alone, for a live process tested beside
    a monitor that still trades itself: settlement and the live process's alerts, without the
    monitor's paper trader (so no paper lines). quiet sends no alerts and answers no phone
    buttons.
    """
    if mode not in ("dry-run", "live"):
        raise ValueError(f"mode must be dry-run or live, not {mode}")
    from moneymaker.execution.settlement import settle_off_loop
    from moneymaker.monitor import PhoneUpdates, attach_live_desk, attach_phone_control

    settings = process_settings(settings or get_settings(), mode, None)
    store = MatchStore(settings.match_db_path)
    kalshi, pm = KalshiClient(settings), PolymarketUSClient(settings)
    monitor = Monitor(store, record_episodes=False)
    if quiet:
        updates = PhoneUpdates(None, Path("/nonexistent"), 0, halt_files=())
    else:
        updates = PhoneUpdates.from_settings(settings, Path("/nonexistent"))
    trader = attach_live_trader(monitor, store, settings, kalshi, pm, updates, role="desk")
    updates.halt_files = (trader.executor.risk.halt_path,)
    control = None if quiet else attach_phone_control(trader, updates, settings)
    desk = attach_live_desk(trader, updates, kalshi, pm)
    table = trader.peer.table
    log.warning("live_desk.start", mode=mode, quiet=quiet, table=table)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    with contextlib.suppress(NotImplementedError, RuntimeError):
        loop.add_signal_handler(signal.SIGTERM, stop.set)

    async def pairs() -> None:
        now = datetime.now(UTC)
        found = await run_read_only(store.db, lambda db: read_pairs(db, include, now))
        if tuple(p.key for p in found) != tuple(sorted(monitor.pairs)):
            monitor.set_pairs(found)

    async def settle() -> None:
        try:
            done = await settle_off_loop(store.db, kalshi, pm, datetime.now(UTC), trades=table)
            if done:
                log.info("live_desk.settled", table=table, trades=len(done))
            await trader.recount_off_loop()
        except Exception as exc:
            log.warning("live_desk.settle_failed", error=repr(exc)[:300])

    tasks = [asyncio.create_task(trader.run(5.0)),
             asyncio.create_task(desk.run())]
    if control is not None:
        tasks.append(asyncio.create_task(control.listen()))
    started = loop.time()
    next_pairs = next_settle = next_beat = started
    try:
        while not stop.is_set() and (duration_s is None or loop.time() - started < duration_s):
            now = loop.time()
            if now >= next_pairs:
                with contextlib.suppress(Exception):
                    await pairs()
                next_pairs = now + PAIRS_FAST_S
            if now >= next_settle:
                await settle()
                next_settle = now + CHORES_EVERY_S
            if now >= next_beat:
                wall = datetime.now(UTC)
                rec, peer = trader.reconciler, trader.peer
                log.info("live_desk.heartbeat", pairs=len(monitor.pairs), checks=rec.checks,
                         last_ok=rec.last_ok.isoformat() if rec.last_ok else None,
                         strikes=len(rec.strikes), failures=rec.failures,
                         peer_stop=peer.stop_reason(wall),
                         peer_started=peer.state.started if peer.state else None,
                         stopped_for=trader.stopped_for, events=desk.last_id)
                next_beat = now + HEARTBEAT_S
            await asyncio.sleep(TICK_S)
    finally:
        for task in tasks:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        await desk.drain()
        await updates.close()
        await kalshi.aclose()
        await pm.aclose()
        store.close()


async def apply_delays_off_loop(db: sqlite3.Connection, trader, settings: Settings) -> None:
    """Sets dry-run's simulated order delays from the live orders and latency probes, as the
    monitor sets them for its paper trader, reading the database on a worker thread."""
    from moneymaker.latency_probe import paper_delays

    now = datetime.now(UTC)
    try:
        delays = await run_read_only(db, lambda conn: paper_delays(conn, now))
    except Exception as exc:
        log.warning("live_process.delays_failed", error=repr(exc)[:300])
        return
    sampled = settings.paper_latency_mode == "sampled"
    for venue, sim in trader.sim.items():
        d = delays.get(venue)
        if d is None:
            continue
        drawn = tuple(ms / 1000 for ms in d.samples_ms) if sampled else ()
        sim.latency_samples_s = drawn
        sim.book_samples_s = tuple(ms / 1000 for ms in d.book_ms) if drawn else ()
        sim.return_s = d.return_ms / 1000
        if d.median_ms is not None:
            sim.latency_s = d.median_ms / 1000

