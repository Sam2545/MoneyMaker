"""The live (or dry-run) trader in a process of its own (docs/LIVE.md, "The live process").

The monitor process also records episodes, runs the paper traders, the survival engine, the
matcher and the status files; their work stalled its event loop by over 100 ms about 40 times
a day, which delays any live trade that falls in a stall. This process holds only what a live
trade needs: both venues' book streams for the watched pairs, the edge and episode logic (the
monitor's own code, so it decides as the monitor did), the live trader with its executor, risk
limits, position checks, balance watch and phone alerts, and its journal.

It never runs the matcher. The monitor's matcher stores the open markets and approved pairs in
the match database, and this process reads them from there on a worker thread every few
seconds (every second while a watched market has closed and its successor is awaited). It
writes only its own trades, and settles them off the event loop when no trade is in flight.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import signal
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import structlog

from moneymaker.config import Settings, get_settings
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
    HeapFreezer,
    LagProbe,
    Monitor,
    MonitoredPair,
    PhoneUpdates,
    Streams,
    attach_live_trader,
    attach_phone_control,
    cost_fields,
    feed_limits,
    touch_heartbeat,
)
from moneymaker.venues.kalshi.client import KalshiClient
from moneymaker.venues.polymarket_us.client import PolymarketUSClient

log = structlog.get_logger(__name__)

HEARTBEAT_PATH = Path("data/live.heartbeat")
DRY_HEARTBEAT_PATH = Path("data/live-dry.heartbeat")
TICK_S = 0.25
HEARTBEAT_S = 60.0
PAIRS_EVERY_S = 5.0
PAIRS_FAST_S = 1.0
FEES_EVERY_S = 1800.0
SETTLE_EVERY_S = 300.0
QUIET_WAIT_S = 10.0
MARKETS_FRESH_S = 3600.0
"""A stored market snapshot older than this is not trusted as open: the monitor's matcher
rewrites the snapshots of open markets on every run (every 15 minutes at most)."""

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
    """Decides when to reread the pairs: every PAIRS_EVERY_S, or PAIRS_FAST_S while no pair is
    watched or a watched pair has closed, as at a 15-minute rollover before the monitor has
    stored the successor."""

    every_s: float = PAIRS_EVERY_S
    fast_s: float = PAIRS_FAST_S
    last_at: float = float("-inf")
    keys: tuple = field(default_factory=tuple)

    def due(self, pairs, wall: datetime, now: float) -> bool:
        """Returns True when a reread should start at loop time now."""
        waiting = not pairs or any(p.closes_by(wall) for p in pairs)
        return now - self.last_at >= (self.fast_s if waiting else self.every_s)


def process_settings(settings: Settings, mode: str, trade_cap: int | None) -> Settings:
    """Returns settings for mode. Dry-run forces LIVE_TRADING off, so its clients refuse any
    real order even when the shared .env enables live trading for the live process."""
    update: dict = {"auto_trading": mode}
    if mode == "dry-run":
        update["live_trading"] = False
    if trade_cap is not None:
        update["live_trade_cap"] = trade_cap
    return settings.model_copy(update=update)


async def run_live_process(
    scope: str,
    *,
    include: str | None = None,
    mode: str = "dry-run",
    quiet: bool = False,
    position_check: bool = True,
    trade_cap: int | None = None,
    duration_s: float | None = None,
    settings: Settings | None = None,
    heartbeat_path: Path | None = None,
) -> Monitor:
    """Runs the live (or dry-run) trader alone until cancelled, SIGTERM or duration_s.

    quiet sends no phone alerts and does not listen for the phone buttons (a dry run beside
    the live trader must not answer its Halt and Resume). Without position_check the position
    check only reads balances (a dry run beside the live trader, whose positions are real).
    trade_cap replaces LIVE_TRADE_CAP.
    """
    if mode not in ("dry-run", "live"):
        raise ValueError(f"mode must be dry-run or live, not {mode}")
    if not position_check and mode == "live":
        raise ValueError("the live trader always checks its positions")
    from moneymaker.execution.live import live_problems

    settings = process_settings(settings or get_settings(), mode, trade_cap)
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
        # The same cooldown the paper trader gives the monitor's live trader today.
        monitor.feed_cooldown = FeedCooldown(
            lag_limits, silence, factor=settings.paper_feed_cooldown_factor,
            min_s=settings.paper_feed_cooldown_min_ms / 1000,
            max_s=settings.paper_feed_cooldown_max_ms / 1000, log_breaches=True)
    if quiet:
        updates = PhoneUpdates(None, Path("/nonexistent"), 0, halt_files=())
    else:
        updates = PhoneUpdates.from_settings(settings, Path("/nonexistent"))
    trader = attach_live_trader(monitor, store, settings, kalshi, pm, updates)
    halt_path = trader.executor.risk.halt_path
    updates.halt_files = (halt_path,)
    if not position_check and trader.reconciler is not None:
        trader.reconciler.compare = False
    control = None if quiet else attach_phone_control(trader, updates, settings)
    log.warning("live_process.start", mode=mode, quiet=quiet, position_check=position_check,
                include=include, trade_cap=settings.live_trade_cap, halt_file=str(halt_path))

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    with contextlib.suppress(NotImplementedError, RuntimeError):
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    probe = LagProbe()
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
    fees_at = loop.time()
    watch = PairWatch()
    housekeeping: asyncio.Task | None = None

    async def refresh_pairs() -> None:
        """Rereads the pairs on a worker thread and resubscribes the streams if they changed."""
        watch.last_at = loop.time()
        now = datetime.now(UTC)
        try:
            pairs = await run_read_only(store.db, lambda db: read_pairs(db, include, now))
        except Exception as exc:
            log.warning("live_process.pairs_failed", error=repr(exc)[:300])
            return
        keys = tuple(p.key for p in pairs)
        if keys == watch.keys:
            return
        await quiet_moment()
        k_ids, p_ids = monitor.set_pairs(pairs)
        watch.keys = keys
        restarted = [v for v, ids in (("kalshi", k_ids), ("pm", p_ids))
                     if await streams.set(v, ids)]
        log.info("live_process.pairs", pairs=len(pairs), resubscribed=restarted,
                 keys=[f"{k} / {p}" for k, p in keys])
        freezer.freeze()

    async def chores(now: float) -> None:
        """Settles finished trades, refreshes dry-run's order delays and the fee model, each
        off the event loop or at a quiet moment."""
        nonlocal fees_at
        from moneymaker.execution.settlement import settle_off_loop

        await quiet_moment()
        table = "trades" if mode == "live" else "dry_trades"
        try:
            done = await settle_off_loop(store.db, kalshi, pm, datetime.now(UTC), trades=table)
            if done:
                log.info("live_process.settled", table=table, trades=len(done),
                         net=float(sum(s.settled_net for s in done)))
            await trader.recount_off_loop()
        except Exception as exc:
            log.warning("live_process.settle_failed", error=repr(exc)[:300])
        if trader.sim:
            await apply_delays_off_loop(store.db, trader, settings)
        if now - fees_at >= FEES_EVERY_S:
            await quiet_moment()
            try:
                monitor.fee_model = await read_fee_model(kalshi, scope)
                fees_at = now
            except Exception as exc:
                log.warning("live_process.fees_failed", error=repr(exc)[:300])

    await refresh_pairs()
    monitor.expect_feeds(("kalshi", "pm"), datetime.now(UTC), FEED_START_GRACE_S)
    kalshi.start_keepalive()
    pm.start_keepalive()
    live_task = asyncio.create_task(trader.run(settings.live_reconcile_s))
    control_task = asyncio.create_task(control.listen()) if control is not None else None
    started = next_beat = loop.time()
    next_chores = started + 5.0
    last_cpu, last_updates = time.process_time(), 0
    pairs_task: asyncio.Task | None = None
    try:
        while not stop.is_set() and (duration_s is None or loop.time() - started < duration_s):
            now = loop.time()
            wall = datetime.now(UTC)
            if ((pairs_task is None or pairs_task.done())
                    and watch.due(list(monitor.pairs.values()), wall, now)):
                pairs_task = asyncio.create_task(refresh_pairs())
            if (housekeeping is None or housekeeping.done()) and now >= next_chores:
                housekeeping = asyncio.create_task(chores(now))
                next_chores = now + SETTLE_EVERY_S
            monitor.sweep()
            if now >= next_beat:
                updates.tick(wall, first_refresh_done=False)
                log.info("live_process.heartbeat", mode=mode, pairs=len(monitor.pairs),
                         books_synced=monitor.synced_books(), books=len(monitor.books),
                         open_episodes=len(monitor.tracker.open),
                         updates=monitor.updates - last_updates, skipped=monitor.skipped,
                         feed_stale=",".join(sorted(monitor.stale)) or None,
                         halted=trader.executor.risk.halted(), in_flight=len(trader.tasks),
                         loop_lag_ms_max=round(probe.max_ms, 1),
                         loop_lag_ms_p99=probe.p99(), loop_lag_ms_p999=probe.quantile(0.999),
                         **cost_fields(monitor, monitor.updates - last_updates,
                                       time.process_time() - last_cpu))
                probe.reset()
                last_cpu, last_updates = time.process_time(), monitor.updates
                monitor.book_s = monitor.book_max_s = 0.0
                monitor.skipped = 0
                touch_heartbeat(heartbeat_path, wall)
                next_beat = now + HEARTBEAT_S
            await asyncio.sleep(TICK_S)
    finally:
        log.info("live_process.stopping", in_flight=len(trader.tasks))
        for task in (pairs_task, housekeeping, control_task, live_task, probe_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        await trader.drain()
        await updates.close()
        await streams.stop_all()
        monitor.tracker.close_all(datetime.now(UTC))
        await kalshi.aclose()
        await pm.aclose()
        store.close()
        sys.setswitchinterval(switch_before)
    return monitor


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

