"""Live and dry-run trading on top of the paper trader's decisions (docs/LIVE.md).

The live trader is an AutoTrader with the paper trader's entry rules, sending through the
executor to the real venues (live) or to venues that build and sign each real order, log it and
fill it in the simulator instead (dry-run). Around it:

- Reconciler: every LIVE_RECONCILE_S it reads both venues' balances, positions and resting
  orders. Positions in the watched markets must equal what the bot's own fills say; a
  difference seen on two checks in a row, or any resting order there (the bot only sends IOC),
  halts trading. Trades are refused until the first good check and whenever the last one is
  older than LIVE_RECONCILE_STALE_S. Its balance reads are what the treasury sizes against.
- SlowVenuePause: refuses entries after a venue's order round trips turn slow or it rejects an
  order for latency, for 30 s and then until cheap signed reads answer normally again.
- BalanceWatch: phone alerts when a venue's cash limits trade size, and when its cash at the
  recent drain rate runs out within LIVE_BALANCE_ALERT_DAYS.

The bot never moves money between accounts; the alerts tell the owner when to.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import structlog

from moneymaker.execution.executor import PairPlan, TradeResult
from moneymaker.execution.paper import EPISODE, AutoTrader, SimulatedVenue
from moneymaker.execution.risk import RiskLimits, RiskManager
from moneymaker.models import Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import OrderAck, OrderNotSent, OrderRequest
from moneymaker.portfolio import Fill, Order
from moneymaker.speed import SpeedTape
from moneymaker.treasury import Sizing, Treasury

log = structlog.get_logger(__name__)

ZERO = Decimal(0)
TOLERANCE = Decimal("0.0001")
# Positions are compared only until a market closes: both venues may clear a position within
# seconds of close (Kalshi within 8 s on 2026-12-22), and after close the bot can no longer
# trade or unwind there anyway. Expected positions are forgotten this long after close.
CLOSE_GRACE = timedelta(0)
FORGET_AFTER = timedelta(hours=2)
# A journal row this recent may still hold a position when the monitor restarts.
REBUILD_WINDOW = timedelta(hours=6)
MISMATCH_STRIKES = 2
SLOW_LOOKBACK = timedelta(minutes=5)
WARN_EVERY = timedelta(hours=12)
BLOCKED_EVERY = timedelta(hours=1)
MIN_DRAIN_SPAN_DAYS = 1.0
LATENCY_REJECTION = ("latency", "stopgap", "too long to process", "max delay")
VENUE_NAME = {Venue.KALSHI: "Kalshi", Venue.POLYMARKET_US: "Polymarket"}

Notify = Callable[..., None]


def live_problems(settings, mode: str) -> list[str]:
    """Returns why the monitor may not start in mode ("dry-run" or "live"), empty when it may.

    Live needs LIVE_TRADING, FEES_VERIFIED, PM_SHORT_PRICE_VERIFIED and an ntfy topic for the
    alerts; dry-run needs only the ntfy topic and keys, and refuses LIVE_TRADING=true so a
    dry-run can never place an order by mistake.
    """
    out = []
    if settings.ntfy_topic is None:
        out.append("NTFY_TOPIC is not set: live alerts would go nowhere")
    if settings.kalshi_key_id is None or settings.polymarket_us_key_id is None:
        out.append("both venues' API keys are needed to read balances and positions")
    if mode == "live":
        if not settings.live_trading:
            out.append("LIVE_TRADING is not true")
        if not settings.fees_verified:
            out.append("FEES_VERIFIED is not true")
        if not settings.pm_short_price_verified:
            out.append("PM_SHORT_PRICE_VERIFIED is not true")
    elif mode == "dry-run" and settings.live_trading:
        out.append("dry-run refuses LIVE_TRADING=true; remove it from the environment")
    return out


def live_limits(settings) -> RiskLimits:
    """Returns the live trader's limits: LIVE_* sizes and losses, paper entry and book rules."""
    return RiskLimits(
        allowed_statuses=frozenset({"approved_equivalent", "auto_approved"}),
        min_signal_age_s=settings.paper_min_signal_age_s,
        max_book_age_s=settings.paper_max_book_age_s or None,
        max_contracts=settings.live_max_contracts,
        max_pair_notional=settings.live_max_pair_notional,
        max_venue_notional=settings.live_max_venue_notional,
        max_unhedged_notional=settings.live_max_unhedged_notional,
        max_daily_loss=settings.live_max_daily_loss,
        hedge_rule=settings.hedge_rule,
        hedge_max_loss_per_contract=settings.hedge_max_loss_per_contract,
        hedge_max_loss_cap=settings.hedge_max_loss_cap,
        max_open_unhedged_notional=(
            settings.live_max_open_unhedged_notional
            if settings.live_max_open_unhedged_notional is not None
            else settings.live_max_unhedged_notional * max(settings.live_max_in_flight, 1)),
    )


def signed(side: Side | str, contracts: Decimal) -> Decimal:
    """Returns contracts as a net position: YES positive, NO negative, as both venues report."""
    return contracts if Side(side) is Side.YES else -contracts


def pair_close(*closes: datetime | None) -> datetime | None:
    """Returns when a pair's positions settle: the earlier of its legs' close times. Both legs
    resolve on the same window, but a PM 15-minute market lists its close 30 minutes after the
    window ends while PM settles the position at the window's end, as Kalshi does."""
    known = [c for c in closes if c is not None]
    return min(known) if known else None


def watched_closes(pairs: Iterable) -> dict[tuple[Venue, str], datetime | None]:
    """Returns each watched market keyed by venue and id, with its pair's close (pair_close)."""
    out: dict[tuple[Venue, str], datetime | None] = {}
    for p in pairs:
        close = pair_close(p.kalshi.close_time, p.pm.close_time)
        out[(Venue.KALSHI, p.kalshi.venue_market_id)] = close
        out[(Venue.POLYMARKET_US, p.pm.venue_market_id)] = close
    return out


def trade_positions(detail: dict) -> dict[Venue, Decimal]:
    """Returns the net position change a journaled trade left on each venue."""
    first = Venue(detail.get("first") or Venue.POLYMARKET_US.value)
    second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
    sides = {Venue.KALSHI: detail["plan"]["kalshi"][0],
             Venue.POLYMARKET_US: detail["plan"]["pm"][0]}
    held1 = Decimal(detail["leg1"]["contracts"]) - Decimal(detail["unwound"]["contracts"])
    return {first: signed(sides[first], held1),
            second: signed(sides[second], Decimal(detail["leg2"]["contracts"]))}


# --- dry-run venue -----------------------------------------------------------------------------

@dataclass
class DryRunVenue:
    """A real venue client that never sends an order.

    place_order builds the venue's real request body and signature, logs the order and fills
    it in the simulator against the live book. Reads used while resolving an order go to the
    simulator too, so the executor sees one consistent venue.
    """

    client: Any
    sim: SimulatedVenue
    orders: list[dict] = field(default_factory=list)

    @property
    def venue(self) -> Venue:
        """Returns the venue."""
        return self.sim.venue

    def build(self, req: OrderRequest) -> dict:
        """Returns the body the real client would send, after signing it as the client would.

        Raises OrderNotSent where the real client would refuse before sending.
        """
        if req.venue is Venue.KALSHI:
            from moneymaker.venues.kalshi.client import order_body

            body = order_body(req)
            if self.client.signer is not None:
                self.client.signer.headers("POST",
                                           self.client._rest_path + "/portfolio/events/orders")
            return body
        if req.side is Side.NO and not self.client.settings.pm_short_price_verified:
            raise OrderNotSent("polymarket_us: NO-side orders need PM_SHORT_PRICE_VERIFIED=true")
        path, body = self.client.order_request(req)
        if self.client.signer is not None:
            self.client.signer.headers("POST", path)
        return body

    async def place_order(self, req: OrderRequest) -> OrderAck:
        """Logs the order the real client would send, then fills it in the simulator."""
        body = self.build(req)
        entry = {"venue": req.venue.value, "market": req.market_id, "side": req.side.value,
                 "action": req.action.value, "contracts": str(req.contracts),
                 "price": str(req.price), "body": body}
        self.orders.append(entry)
        log.info("live.dry_order", **entry)
        return await self.sim.place_order(req)

    async def get_orderbook(self, venue_market_id: str) -> OrderBook:
        """Returns the live book."""
        return await self.sim.get_orderbook(venue_market_id)

    async def list_orders(self, **filters: Any) -> list[Order]:
        """Returns the simulator's (always empty) open orders."""
        return await self.sim.list_orders(**filters)

    async def list_fills(self, *, since: datetime | None = None) -> list[Fill]:
        """Returns the simulator's fills."""
        return await self.sim.list_fills(since=since)


# --- reconciliation ----------------------------------------------------------------------------

@dataclass
class Reading:
    """One venue's balance read: spendable cash, the value of positions in the watched
    markets, and when the read began."""

    spendable: Decimal
    positions_value: Decimal
    started_at: datetime


@dataclass
class Reconciler:
    """Compares venue positions and resting orders with the bot's own fills, and keeps the
    latest balance reads.

    scope returns the watched markets with their close times (watched_closes: each pair's
    earlier close, when both legs settle). expected holds the net position
    the bot's fills should have left in each market; markets not in it should hold nothing.
    """

    clients: dict[Venue, Any]
    risk: RiskManager
    scope: Callable[[], dict[tuple[Venue, str], datetime | None]]
    kalshi_shards: Callable[[], set[int]]
    busy: Callable[[], bool] = lambda: False
    notify: Notify = lambda *a, **k: None
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    stale_s: float = 120.0
    label: str = ""
    # False: read balances only and never compare positions or orders, for a dry run beside
    # the live trader, whose real positions are not this trader's.
    compare: bool = True
    expected: dict[tuple[Venue, str], Decimal] = field(default_factory=dict)
    added_at: dict[tuple[Venue, str], datetime] = field(default_factory=dict)
    closes: dict[tuple[Venue, str], datetime | None] = field(default_factory=dict)
    strikes: dict[str, int] = field(default_factory=dict)
    readings: dict[Venue, Reading] = field(default_factory=dict)
    last_ok: datetime | None = None
    checks: int = 0
    failures: int = 0

    def add(self, detail: dict, plan: PairPlan, at: datetime) -> None:
        """Adds a trade's fills to the expected positions."""
        ids = {Venue.KALSHI: plan.kalshi.market, Venue.POLYMARKET_US: plan.pm.market}
        close = pair_close(plan.kalshi.market.close_time, plan.pm.market.close_time)
        for venue, change in trade_positions(detail).items():
            if change == 0:
                continue
            key = (venue, ids[venue].venue_market_id)
            self.expected[key] = self.expected.get(key, ZERO) + change
            self.added_at[key] = at
            self.closes[key] = close

    def rebuild(self, db: sqlite3.Connection, table: str, now: datetime) -> int:
        """Loads expected positions from journaled trades of the last REBUILD_WINDOW, so a
        restart remembers what it holds. Returns how many trades held a position."""
        from moneymaker.execution.journal import SCHEMA

        db.executescript(SCHEMA.format(table=table))
        rows = db.execute(f"SELECT started_at, kalshi_id, pm_id, detail FROM {table} "
                          "WHERE started_at >= ? AND status != 'refused'",
                          ((now - REBUILD_WINDOW).isoformat(timespec="milliseconds"),)).fetchall()
        return sum(self.add_row(*row) for row in rows)

    def add_row(self, started: str, kalshi_id: str, pm_id: str, detail: str) -> bool:
        """Adds one journaled trade's fills to the expected positions; True when it held any.
        Its markets' close comes from the watched scope at the next check."""
        ids = {Venue.KALSHI: kalshi_id, Venue.POLYMARKET_US: pm_id}
        changes = trade_positions(json.loads(detail))
        for venue, change in changes.items():
            if change == 0:
                continue
            key = (venue, ids[venue])
            self.expected[key] = self.expected.get(key, ZERO) + change
            self.added_at[key] = datetime.fromisoformat(started)
        return any(changes.values())

    def stale_reason(self, now: datetime) -> str | None:
        """Returns why trades must wait for reconciliation, or None."""
        if self.last_ok is None:
            return "positions not yet reconciled"
        age = (now - self.last_ok).total_seconds()
        if age > self.stale_s:
            return f"positions last reconciled {age:,.0f} s ago (limit {self.stale_s:g} s)"
        if self.strikes:
            return "position check found a difference; checking again"
        return None

    async def read(self) -> tuple[dict, dict, dict] | None:
        """Reads balances, positions and resting orders from both venues, or None on error."""
        started = self.clock()
        try:
            kalshi, pm = self.clients[Venue.KALSHI], self.clients[Venue.POLYMARKET_US]
            shards = sorted(self.kalshi_shards()) or [None]
            k_cash = None
            for i, shard in enumerate(shards):
                if i:
                    await asyncio.sleep(1.1)  # Kalshi's balance bucket refills at 1 per second
                bal = await kalshi.get_balance(exchange_index=shard)
                # Sizing uses the least-funded shard any watched market trades on.
                k_cash = bal.spendable if k_cash is None else min(k_cash, bal.spendable)
            pm_bal = await pm.get_balance()
            positions = {Venue.KALSHI: await kalshi.list_positions(),
                         Venue.POLYMARKET_US: await pm.list_positions()}
            orders = {Venue.KALSHI: await kalshi.list_orders(),
                      Venue.POLYMARKET_US: await pm.list_orders()}
        except Exception as exc:
            self.failures += 1
            log.warning("live.reconcile_read_failed", error=repr(exc)[:300])
            return None
        cash = {Venue.KALSHI: k_cash or ZERO, Venue.POLYMARKET_US: pm_bal.spendable}
        return {"cash": cash, "started": started}, positions, orders

    async def check(self) -> list[str]:
        """Runs one reconciliation; returns the differences found (empty when all agree).

        A check that overlaps a trade in flight is thrown away: its reads may straddle a fill.
        """
        if self.busy():
            return []
        got = await self.read()
        if got is None or self.busy():
            return []
        meta, positions, orders = got
        now = self.clock()
        scope = self.scope()
        for key, close in scope.items():
            if key in self.expected and close is not None:
                self.closes[key] = close
        actual = {(p.venue, p.market_id): p.contracts for ps in positions.values() for p in ps}
        problems: dict[str, str] = {}
        compared: set[tuple[Venue, str]] = set()
        for key in (set(scope) | set(self.expected)) if self.compare else ():
            close = scope.get(key, self.closes.get(key))
            if close is not None and now >= close + CLOSE_GRACE:
                continue
            if close is None and key not in scope:
                continue  # an expected market no longer watched and with no known close
            compared.add(key)
            want, have = self.expected.get(key, ZERO), actual.get(key, ZERO)
            if abs(want - have) > TOLERANCE:
                venue, market = key
                problems[f"pos:{venue.value}:{market}"] = (
                    f"{VENUE_NAME[venue]} {market}: venue holds {have:g}, bot expects {want:g}")
        for venue, os_ in orders.items() if self.compare else ():
            for o in os_:
                if (venue, o.market_id) in scope:
                    problems[f"ord:{venue.value}:{o.order_id}"] = (
                        f"{VENUE_NAME[venue]} {o.market_id}: resting order {o.order_id} "
                        f"({o.remaining:g} left); the bot only sends IOC orders")
        self._forget(now)
        self.strikes = {k: self.strikes.get(k, 0) + 1 for k in problems}
        self.checks += 1
        self.readings = {
            v: Reading(meta["cash"][v], self._positions_value(v, positions[v], scope),
                       meta["started"])
            for v in (Venue.KALSHI, Venue.POLYMARKET_US)}
        self.last_ok = now
        confirmed = [problems[k] for k, n in self.strikes.items() if n >= MISMATCH_STRIKES]
        if confirmed:
            reason = "position check: " + "; ".join(confirmed)[:400]
            log.error("live.reconcile_mismatch", problems=confirmed)
            if not self.risk.halted():
                self.risk.halt(reason)
                self.notify(f"MoneyMaker{self.label}: positions do not match",
                            "Trading halted. " + "\n".join(confirmed)
                            + "\nCheck both accounts, then remove the HALT file to resume.",
                            urgent=True, tags="rotating_light")
        elif problems:
            log.warning("live.reconcile_difference", problems=list(problems.values()))
        else:
            log.debug("live.reconciled", compared=len(compared))
        return list(problems.values())

    def _positions_value(self, venue: Venue, positions: Iterable, scope) -> Decimal:
        """Returns the cost of positions in watched or expected markets on venue."""
        return sum((p.exposure for p in positions
                    if (venue, p.market_id) in scope or (venue, p.market_id) in self.expected),
                   ZERO)

    def _forget(self, now: datetime) -> None:
        """Drops expected positions in markets closed long enough to have settled."""
        for key in list(self.expected):
            close = self.closes.get(key)
            since = close if close is not None else self.added_at.get(key, now)
            if now > since + FORGET_AFTER:
                for d in (self.expected, self.added_at, self.closes):
                    d.pop(key, None)


# --- slow venue pause --------------------------------------------------------------------------

HealthCheck = Callable[[], Awaitable[float]]
"""Times one cheap signed read on a venue's order host and returns its round trip in ms."""


@dataclass
class SlowVenuePause:
    """Pauses entries after a venue's order round trips turn slow or it rejects for latency,
    and resumes as soon as the venue answers normally again.

    A pause first lasts pause_s. Then, if the venue has a health check, it is read `checks`
    times in a row; all under check_ms resumes entries, otherwise the wait doubles (up to
    max_pause_s) before the next check. After a resume the venue is on probation for
    probation_s: one order slower than max_ack_ms pauses again at once, and a pause in that
    time starts at double the previous wait. Without a health check a pause simply ends after
    its wait (as in tests and dry-run tools).
    """

    max_ack_ms: float = 1000.0
    window: int = 5
    pause_s: float = 30.0
    max_pause_s: float = 300.0
    check_ms: float = 300.0
    checks: int = 3
    probation_s: float = 300.0
    health: dict[Venue, HealthCheck] = field(default_factory=dict)
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep
    acks: dict[Venue, deque] = field(default_factory=dict)
    until: datetime | None = None
    why: str = ""
    venue: Venue | None = None
    wait_s: float = 0.0
    resumed_at: datetime | None = None
    task: asyncio.Task | None = None
    pauses: int = 0
    # Called with the venue and why it was paused when a pause ends (the resume alert).
    on_resume: Callable[[Venue | None, str], None] = lambda venue, why: None

    def note(self, plan: PairPlan, result: TradeResult, now: datetime) -> None:
        """Records the round trips of a trade's orders and any latency rejection."""
        t = result.timings
        first = result.first or Venue.POLYMARKET_US
        second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
        for stage, venue in (("leg1", first), ("leg2_0", second), ("leg2_1", second),
                             ("leg2_2", second), ("unwind", first)):
            if f"{stage}_send" in t and f"{stage}_ack" in t:
                self._add(venue, t[f"{stage}_ack"] - t[f"{stage}_send"], now)
        reason = (result.reason or "").lower()
        if any(word in reason for word in LATENCY_REJECTION):
            venue = first if reason.startswith("leg1") else second
            self._pause(venue, f"{VENUE_NAME[venue]} rejected an order for latency", now)

    def _add(self, venue: Venue, ms: float, now: datetime) -> None:
        q = self.acks.setdefault(venue, deque(maxlen=self.window))
        q.append((now, ms))
        if self._on_probation(now) and ms > self.max_ack_ms:
            self._pause(venue, f"{VENUE_NAME[venue]} order round trip {ms:,.0f} ms right after "
                        f"resuming (limit {self.max_ack_ms:g} ms)", now)
            return
        recent = sorted(m for at, m in q if now - at <= SLOW_LOOKBACK)
        if len(recent) >= self.window:
            p90 = recent[min(len(recent) - 1, int(len(recent) * 0.9))]
            if p90 > self.max_ack_ms:
                self._pause(venue, f"{VENUE_NAME[venue]} order round trips p90 {p90:,.0f} ms "
                            f"(limit {self.max_ack_ms:g} ms)", now)

    def _on_probation(self, now: datetime) -> bool:
        return (self.resumed_at is not None
                and (now - self.resumed_at).total_seconds() <= self.probation_s)

    def _pause(self, venue: Venue, why: str, now: datetime) -> None:
        if self.task is not None and not self.task.done():
            self.why = why  # already paused and checking: keep its schedule
            return
        if self.until is not None and now < self.until:
            self.why = why
            return
        self.wait_s = (min(self.wait_s * 2, self.max_pause_s)
                       if self._on_probation(now) and self.wait_s else self.pause_s)
        self.until, self.why, self.venue = now + timedelta(seconds=self.wait_s), why, venue
        self.pauses += 1
        log.warning("live.slow_venue_pause", reason=why, pause_s=self.wait_s,
                    health_check=venue in self.health)
        check = self.health.get(venue)
        if check is not None:
            try:
                self.task = asyncio.get_running_loop().create_task(self._recover(venue, check))
            except RuntimeError:  # no running loop (sync tests): the pause just times out
                self.task = None

    async def _recover(self, venue: Venue, check: HealthCheck) -> None:
        """Waits, checks the venue, and either resumes entries or waits twice as long."""
        while True:
            await self.sleep(self.wait_s)
            times = await self._check(check)
            if times is not None and max(times) < self.check_ms:
                now = self.clock()
                log.info("live.slow_venue_resume", venue=venue.value, paused_for=self.why,
                         check_ms=[round(x, 1) for x in times])
                self.acks.pop(venue, None)  # the slow round trips are no longer current
                self.until, self.resumed_at = None, now
                self._resumed(venue)
                return
            self.wait_s = min(self.wait_s * 2, self.max_pause_s)
            self.until = self.clock() + timedelta(seconds=self.wait_s)
            log.warning("live.slow_venue_still_slow", venue=venue.value,
                        check_ms=None if times is None else [round(x, 1) for x in times],
                        next_check_s=self.wait_s)

    async def _check(self, check: HealthCheck) -> list[float] | None:
        """Returns `checks` round trips in a row, or None if any read failed."""
        times = []
        for _ in range(self.checks):
            try:
                times.append(await check())
            except Exception as exc:
                log.warning("live.slow_venue_check_failed", error=repr(exc)[:200])
                return None
        return times

    def reason(self, now: datetime) -> str | None:
        """Returns why entries are paused, or None."""
        if self.until is None:
            return None
        checking = self.task is not None and not self.task.done()
        if now < self.until or checking:
            return f"paused: {self.why}"
        # A pause without a health check ends when its wait runs out.
        self.until = None
        self._resumed(self.venue)
        return None

    def _resumed(self, venue: Venue | None) -> None:
        try:
            self.on_resume(venue, self.why)
        except Exception as exc:
            log.warning("live.resume_alert_failed", error=repr(exc)[:200])



# --- balances ----------------------------------------------------------------------------------

@dataclass
class BalanceWatch:
    """Alerts when a venue's cash limits trades now, or will within alert_days at its recent
    drain rate. The rate comes from the bot's own settled trades, so deposits and withdrawals
    do not move it."""

    db: sqlite3.Connection
    table: str
    treasury: Treasury
    needed: Decimal
    notify: Notify = lambda *a, **k: None
    alert_days: float = 5.0
    drain_days: float = 3.0
    label: str = ""
    warned_at: dict[Venue, datetime] = field(default_factory=dict)
    blocked_at: dict[Venue, datetime] = field(default_factory=dict)
    # Trades before this are left out of the drain rate (dry-run's virtual cash start).
    since: datetime | None = None

    def drains(self, now: datetime) -> dict[Venue, Decimal]:
        """Returns each venue's average cash change per day over settled trades in the last
        drain_days (negative: draining), over at least MIN_DRAIN_SPAN_DAYS; empty with none."""
        from moneymaker.execution.settlement import venue_flows

        start = now - timedelta(days=self.drain_days)
        if self.since is not None:
            start = max(start, self.since)
        flows, first, n = venue_flows(self.db, self.table, start)
        if not n or first is None:
            return {}
        span = max((now - first).total_seconds() / 86400, MIN_DRAIN_SPAN_DAYS)
        return {v: f / Decimal(str(span)) for v, f in flows.items()}

    def outlook(self, now: datetime) -> dict[Venue, tuple[Decimal, Decimal | None, float | None]]:
        """Returns per venue (free cash, cash change per day, days until a full-size trade no
        longer fits); days is None when the venue is not draining."""
        rates = self.drains(now)
        out = {}
        for v in (Venue.KALSHI, Venue.POLYMARKET_US):
            free = self.treasury.free(v)
            rate = rates.get(v)
            days = None
            if rate is not None and rate < 0:
                days = max(float((free - self.needed) / -rate), 0.0)
            out[v] = (free, rate, days)
        return out

    def check(self, now: datetime) -> None:
        """Sends a warning for each venue whose cash runs out within alert_days, at most once
        every WARN_EVERY per venue."""
        view = self.outlook(now)
        for v, (free, rate, days) in view.items():
            if days is None or days >= self.alert_days:
                continue
            last = self.warned_at.get(v)
            if last is not None and now - last < WARN_EVERY:
                continue
            self.warned_at[v] = now
            other = Venue.POLYMARKET_US if v is Venue.KALSHI else Venue.KALSHI
            top_up = max(-rate * Decimal(str(self.alert_days)) * 2 + self.needed - free, ZERO)
            self.notify(
                f"MoneyMaker{self.label}: {VENUE_NAME[v]} cash low in ~{days:.1f} days",
                f"{VENUE_NAME[v]} has ${free:,.2f} free and is losing ~${-rate:,.2f}/day to "
                f"settled trades, so it can fund full-size trades for about {days:.1f} more "
                f"days. Top up about ${top_up:,.0f}. {VENUE_NAME[other]} has "
                f"${view[other][0]:,.2f} free to withdraw. The bot never moves money itself.",
                tags="moneybag")
            log.warning("live.balance_low", venue=v.value, free=float(free), drain=float(rate),
                        days=round(days, 2))

    def sized(self, pair, sizing: Sizing, depth: Decimal, max_contracts: Decimal,
              now: datetime) -> None:
        """Sends an urgent alert, at most once every BLOCKED_EVERY per venue, when a venue's
        cash cut a trade below what the book and limits allowed."""
        if not sizing.binding.startswith("cash_"):
            return
        wanted = min(depth, max_contracts).to_integral_value(rounding="ROUND_FLOOR")
        if sizing.contracts >= wanted:
            return
        venue = Venue(sizing.binding.removeprefix("cash_"))
        last = self.blocked_at.get(venue)
        if last is not None and now - last < BLOCKED_EVERY:
            return
        self.blocked_at[venue] = now
        what = ("refused" if sizing.contracts < 1
                else f"cut to {sizing.contracts:g} of {wanted:g} contracts")
        self.notify(f"MoneyMaker{self.label}: {VENUE_NAME[venue]} cash is limiting trades",
                    f"A trade was {what} because {VENUE_NAME[venue]} has only "
                    f"${self.treasury.free(venue):,.2f} free (after the 10% buffer). "
                    f"Top up {VENUE_NAME[venue]} to keep trading at full size.",
                    urgent=True, tags="warning")
        log.warning("live.cash_bound", venue=venue.value, contracts=float(sizing.contracts),
                    wanted=float(wanted), pair=getattr(pair, "key", None))

    def lines(self, now: datetime) -> list[str]:
        """Returns, once trades have settled, a line with each venue's cash change per day, and
        a warning line for each venue that will run dry within a few days."""
        view = self.outlook(now)
        rates = [f"{'Kalshi' if v is Venue.KALSHI else 'PM'} "
                 f"{'+' if rate >= 0 else '-'}${abs(rate):,.2f}"
                 for v, (_, rate, _) in view.items() if rate is not None]
        out = [f"  per day: {' · '.join(rates)}"] if rates else []
        for v, (_, _, days) in view.items():
            if days is not None:
                n = max(round(days), 1)
                out.append(f"  ⚠ {VENUE_NAME[v]} runs dry in ~{n} day{'s' * (n > 1)}")
        return out


# --- the trader --------------------------------------------------------------------------------

@dataclass
class LiveTrader(AutoTrader):
    """The paper trader's decisions, sized against real balances, one trade at a time."""

    mode: str = "dry-run"
    reconciler: Reconciler | None = None
    pause: SlowVenuePause = field(default_factory=SlowVenuePause)
    watch: BalanceWatch | None = None
    # Halt once this many trades have bought anything (first leg filled) since start; 0: none.
    trade_cap: int = 0
    filled: int = 0
    notify: Notify = lambda *a, **k: None
    record: Callable[[PairPlan, TradeResult], None] | None = None
    # Reads each venue's cash right after a trade for its alert: Kalshi on the trade's shard.
    read_cash: Callable[[PairPlan], Awaitable[dict[Venue, Decimal]]] | None = None
    cash_timeout_s: float = 3.0
    alerts: set[asyncio.Task] = field(default_factory=set)
    # The paper trader's outcome for an episode (AutoTrader.outcome); each alert waits up to
    # twin_wait_s for the paper trade on the same signal, clock check included, to show it.
    twin: Callable[[tuple | None], asyncio.Future | None] | None = None
    twin_wait_s: float = 4.0
    # No-fill alerts go out as one summary per clock hour (NoFillDigest).
    no_fills: NoFillDigest = field(default_factory=lambda: NoFillDigest())
    # Dry-run's virtual cash (docs/LIVE.md): starting cash per venue (None: the real balance),
    # and the cash its trades since cash_since moved and the cost they still hold, from db.
    start_cash: dict[Venue, Decimal | None] = field(default_factory=dict)
    cash_db: sqlite3.Connection | None = None
    cash_table: str = "dry_trades"
    cash_since: datetime | None = None
    moved: dict[Venue, Decimal] = field(default_factory=dict)
    held: dict[Venue, Decimal] = field(default_factory=dict)
    recounts: int = 0
    # Live: each venue's first cash read since start, for the status's change since start.
    first_cash: dict[Venue, Decimal] = field(default_factory=dict)
    # Start time of each trade in flight, so dry-run keeps their cash reservations.
    inflight: dict[int, datetime] = field(default_factory=dict)
    # Why trading is stopped (halt, or no current position check), or None while it can trade.
    # It starts stopped, so the first good check after a restart sends the resume alert too.
    stopped_for: str | None = "the monitor (re)started"
    # The phone Halt button (execution/control.py) for the resume alert; empty: none.
    halt_button: str = ""
    # Sends the resume alert to every alert topic (main and trades); None: notify.
    notify_all: Notify | None = None
    # In the monitor while the live process trades (bridge.LivePeer): this trader never trades
    # and only checks, alerts and answers the phone; it is stopped while the live process is.
    peer: Any = None
    # The live process's top-of-book samples: each journaled trade gets the market speed at
    # its decision time (moneymaker/speed.py) in its detail. None: no speed metrics.
    speed: SpeedTape | None = None

    @property
    def label(self) -> str:
        """Returns the alert title tag: empty when live, " dry-run" otherwise."""
        return "" if self.mode == "live" else " dry-run"

    @property
    def virtual(self) -> bool:
        """Returns True when cash is virtual: dry-run, which spends nothing real."""
        return self.mode != "live"

    def recount(self) -> None:
        """Recomputes the cash dry-run trades moved and still hold, from the journal and its
        settlements. Called after each trade and each settlement run."""
        if not self.virtual or self.cash_db is None or self.cash_since is None:
            return
        from moneymaker.execution.settlement import cash_moved

        self.moved, self.held = cash_moved(self.cash_db, self.cash_table, self.cash_since)
        self.recounts += 1

    async def recount_off_loop(self) -> None:
        """recount with the journal read on a worker thread through its own connection. A
        recount made meanwhile on the loop (after a trade) saw newer rows, so it wins."""
        if not self.virtual or self.cash_db is None or self.cash_since is None:
            return
        from moneymaker.execution.settlement import cash_moved
        from moneymaker.matching.store import run_read_only

        before, table, since = self.recounts, self.cash_table, self.cash_since
        moved, held = await run_read_only(self.cash_db, lambda db: cash_moved(db, table, since))
        if self.recounts == before:
            self.moved, self.held = moved, held
            self.recounts += 1

    def cash(self) -> dict[Venue, Decimal]:
        """Returns each venue's cash: the latest real read when live; in dry-run, the starting
        cash (or real read) plus what dry-run trades moved."""
        readings = self.reconciler.readings if self.reconciler is not None else {}
        out = {}
        for venue, r in readings.items():
            base = r.spendable
            if self.virtual:
                if self.start_cash.get(venue) is not None:
                    base = self.start_cash[venue]
                base += self.moved.get(venue, ZERO)
            out[venue] = base
        return out

    def since_start(self) -> dict[Venue, Decimal]:
        """Returns each venue's cash change since start: in dry-run what its trades moved,
        settlements included; live, the latest read against the first one."""
        cash = self.cash()
        if self.virtual:
            return {v: self.moved.get(v, ZERO) for v in cash}
        for v, c in cash.items():
            self.first_cash.setdefault(v, c)
        return {v: c - self.first_cash[v] for v, c in cash.items()}

    def status_lines(self, now: datetime) -> list[str]:
        """Returns the status's cash lines: each venue's cash and change since start, then the
        balance watch's daily change and warnings."""
        cash, change = self.cash(), self.since_start()
        out = [f"  {VENUE_NAME[v]} ${cash[v]:,.2f} ({signed_money(change[v])})"
               for v in (Venue.KALSHI, Venue.POLYMARKET_US) if v in cash]
        return out + (self.watch.lines(now) if self.watch is not None else [])

    async def _trade(self, *args, **kwargs) -> None:
        """Runs one trade, noting when it started while it is in flight."""
        token = id(asyncio.current_task())
        self.inflight[token] = datetime.now(UTC)
        try:
            await super()._trade(*args, **kwargs)
        finally:
            self.inflight.pop(token, None)

    def refresh_treasury(self, now: datetime) -> None:
        """Loads cash into the treasury: the reconciler's latest real reads when live, and in
        dry-run the virtual cash, which counts every journaled trade. A trade still in flight
        has not been journaled, so dry-run keeps every reservation made since the oldest one
        started (a finished trade's may count twice for a moment, which only sizes smaller).
        """
        for s in self.sim.values():
            s.release_closed(now)
        if self.reconciler is None:
            return
        cash = self.cash()
        for venue, r in self.reconciler.readings.items():
            value = r.positions_value + (self.held.get(venue, ZERO) if self.virtual else ZERO)
            self.executor.treasury.snapshot(
                venue, spendable=cash[venue], positions_value=value, exposure=value,
                started_at=(min(self.inflight.values(), default=now) if self.virtual
                            else r.started_at))

    def journal(self, plan: PairPlan, result: TradeResult) -> None:
        """Journals a trade, then tracks its positions, round trips, the trade cap and alerts."""
        plan = self.with_speed(plan)
        if self.record is not None:
            self.record(plan, result)
        if result.status == "refused":
            return
        self.recount()
        now = datetime.now(UTC)
        self.pause.note(plan, result, now)
        if self.mode == "live" and self.reconciler is not None:
            self.reconciler.add(result.summary() | {"plan": {
                "kalshi": [plan.kalshi.side.value], "pm": [plan.pm.side.value]}}, plan, now)
        twin = self.twin(EPISODE.get()) if self.twin is not None else None
        if result.leg1.contracts > 0:
            self.filled += 1
            task = asyncio.get_running_loop().create_task(self.announce(plan, result, twin))
            self.alerts.add(task)
            task.add_done_callback(self.alerts.discard)
        elif self.twin is not None:
            task = asyncio.get_running_loop().create_task(self.no_fill_alert(plan, result, twin))
            self.alerts.add(task)
            task.add_done_callback(self.alerts.discard)
        else:
            self._send_no_fill(plan, result, None)
        if self.trade_cap and self.filled >= self.trade_cap:
            self.executor.risk.halt(f"trade cap reached: {self.filled} {self.mode} trades filled "
                                    "since start; review them, then remove the HALT file")

    def with_speed(self, plan: PairPlan) -> PairPlan:
        """Returns plan with the market speed at its decision time, worked out now that its
        orders are done; plan itself when there are no samples or they fail."""
        if self.speed is None or plan.speed is not None:
            return plan
        try:
            speed = self.speed.of(plan)
        except Exception as exc:
            log.warning("live.speed_failed", error=repr(exc)[:200])
            return plan
        return plan if speed is None else replace(plan, speed=speed)

    async def paper_twin(self, twin: asyncio.Future | None) -> list[str]:
        """Returns the alert's paper lines, waiting up to twin_wait_s for the paper outcome."""
        if self.twin is None:
            return []
        if twin is None:
            return paper_lines(None, missing="no attempt")
        try:
            value = await asyncio.wait_for(asyncio.shield(twin), self.twin_wait_s)
        except TimeoutError:
            return paper_lines(None, missing="not done yet")
        except Exception as exc:
            log.warning("live.paper_twin_failed", error=repr(exc)[:200])
            return []
        return paper_lines(value, missing="failed")

    async def no_fill_alert(self, plan: PairPlan, result: TradeResult,
                            twin: asyncio.Future | None) -> None:
        """Sends the no-fill alert once the paper trade on the same signal is known."""
        self._send_no_fill(plan, result, await self.paper_twin(twin))

    def _send_no_fill(self, plan: PairPlan, result: TradeResult, paper: list[str] | None) -> None:
        """Adds the no-fill to the hourly summary, with paper's line when there is one."""
        try:
            _, body = no_fill_message(plan, result, self.label)
            self.no_fills.add(datetime.now(UTC), body.split("\n"), paper or [])
        except Exception as exc:
            log.warning("live.trade_alert_failed", error=repr(exc)[:200])

    def flush_no_fills(self, now: datetime, send: Notify | None = None) -> None:
        """Sends the no-fill summary once its hour is over (send defaults to notify)."""
        try:
            message = self.no_fills.due(now, self.label)
            if message is not None:
                (send or self.notify)(*message, tags="hourglass")
        except Exception as exc:
            log.warning("live.no_fill_summary_failed", error=repr(exc)[:200])

    async def announce(self, plan: PairPlan, result: TradeResult,
                       twin: asyncio.Future | None = None) -> None:
        """Sends the trade's alert with each venue's cash left, read fresh from the venues, or
        estimated from the last position check minus this trade's spend when the read fails.

        It runs beside trading, so the next trade never waits for these reads.
        """
        cash, note = None, ""
        paper = await self.paper_twin(twin)
        if self.virtual:
            self.refresh_treasury(datetime.now(UTC))
            cash, note = self.cash(), " (dry-run, virtual)"
        elif self.read_cash is not None:
            try:
                cash = await asyncio.wait_for(self.read_cash(plan), self.cash_timeout_s)
            except Exception as exc:
                log.warning("live.cash_read_failed", error=repr(exc)[:200])
        if cash is None and self.reconciler is not None and self.reconciler.readings:
            cash = {v: r.spendable for v, r in self.reconciler.readings.items()}
            if self.mode == "live":
                for venue, spent in spend_by_venue(result).items():
                    cash[venue] = cash.get(venue, ZERO) - spent
            note = " (estimated)"
        try:
            title, body = trade_message(plan, result, cash, note, self.label, paper)
            self.notify(title, body, urgent=result.status != "hedged", tags="money_with_wings")
        except Exception as exc:
            log.warning("live.trade_alert_failed", error=repr(exc)[:200])

    async def drain(self) -> None:
        """Waits for trades in flight, then for their alerts."""
        await super().drain()
        if self.alerts:
            await asyncio.gather(*list(self.alerts), return_exceptions=True)

    def gate(self, base: Callable[[], str | None]) -> Callable[[], str | None]:
        """Returns the feed gate plus reconciliation and the slow-venue pause."""
        def behind() -> str | None:
            now = datetime.now(UTC)
            return (base() or (self.reconciler.stale_reason(now) if self.reconciler else None)
                    or self.pause.reason(now))
        return behind

    def sizing_hook(self, pair, sizing: Sizing, depth: Decimal) -> None:
        """Passes each sizing to the balance watch."""
        if self.watch is not None:
            self.watch.sized(pair, sizing, depth, self.limits.max_contracts, datetime.now(UTC))

    def stop_reason(self, now: datetime) -> str | None:
        """Returns why trading is stopped for longer than a moment: a halt, or positions not
        reconciled (yet, or for too long). Feed-lag holds and a position difference being
        checked again last seconds and are left out; slow-venue pauses alert on their own."""
        halted = self.executor.risk.halted()
        if halted:
            return f"halted: {halted}"
        if self.peer is not None:  # the live process trades, and checks its own positions
            return self.peer.stop_reason(now)
        if self.reconciler is not None:
            if self.reconciler.last_ok is None:
                return "positions not yet reconciled"
            age = (now - self.reconciler.last_ok).total_seconds()
            if age > self.reconciler.stale_s:
                return f"positions last reconciled {age:,.0f} s ago"
        return None

    def watch_resume(self, now: datetime) -> None:
        """Sends the resume alert when trading was stopped and no longer is."""
        reason = self.stop_reason(now)
        if reason is not None:
            if self.stopped_for is None:
                self.stopped_for = reason
            elif reason.startswith("halted") and reason not in self.stopped_for:
                self.stopped_for += f"; {reason}"  # a halt is worth naming beside the first
            return
        if self.stopped_for is None:
            return
        was, self.stopped_for = self.stopped_for, None
        log.info("live.resumed", stopped_for=was)
        try:
            (self.notify_all or self.notify)(
                f"MoneyMaker{self.label}: trading resumed", f"Was stopped: {was}",
                tags="arrow_forward", actions=self.halt_button)
        except Exception as exc:
            log.warning("live.resume_alert_failed", error=repr(exc)[:200])

    def unhedged_left(self) -> Decimal:
        """Returns the dollars a trade left unhedged this session: the live process's when it
        trades, otherwise this trader's own."""
        if self.peer is not None:
            return self.peer.left()
        return self.executor.risk.left

    def venue_resumed(self, venue: Venue | None, why: str) -> None:
        """Sends the resume alert when a slow-venue pause ends."""
        name = VENUE_NAME.get(venue, "a venue") if venue is not None else "a venue"
        log.info("live.resumed", stopped_for=f"slow venue: {why}")
        (self.notify_all or self.notify)(
            f"MoneyMaker{self.label}: trading resumed",
            f"{name} answers normally again; it was paused: {why}", tags="arrow_forward",
            actions=self.halt_button)

    async def run(self, every_s: float) -> None:
        """Reconciles and checks balances every every_s seconds until cancelled."""
        while True:
            if self.reconciler is not None:
                try:
                    await self.reconciler.check()
                except Exception as exc:
                    log.warning("live.reconcile_failed", error=repr(exc)[:300])
            try:
                self.watch_resume(datetime.now(UTC))
            except Exception as exc:
                log.warning("live.resume_check_failed", error=repr(exc)[:200])
            self.flush_no_fills(datetime.now(UTC))
            if self.watch is not None and self.reconciler and self.reconciler.readings:
                try:
                    self.refresh_treasury(datetime.now(UTC))
                    self.watch.check(datetime.now(UTC))
                except Exception as exc:
                    log.warning("live.balance_check_failed", error=repr(exc)[:300])
            await asyncio.sleep(every_s)


def spend_by_venue(result: TradeResult) -> dict[Venue, Decimal]:
    """Returns the cash a trade took from each venue: legs with fees, less any unwind proceeds."""
    first = result.first or Venue.POLYMARKET_US
    second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
    return {first: result.leg1.cost + result.leg1.fees - (result.unwound.cost
                                                          - result.unwound.fees),
            second: result.leg2.cost + result.leg2.fees}


def market_name(plan: PairPlan) -> str:
    """Returns a short name for a trade's market, such as
    "BTC 15-min up/down · closes 9:15 AM PT"."""
    from moneymaker.names import market_label

    market = plan.kalshi.market
    return market_label(market.venue_market_id, market.close_time or plan.pm.market.close_time)


def signed_money(x: Decimal | float) -> str:
    """Returns a signed dollar amount such as -$0.95 or +$10.00."""
    return f"{'+' if x >= 0 else '-'}${abs(x):,.2f}"


def cents(x: Decimal) -> str:
    """Returns a price as cents, such as 40¢ or 9.5¢."""
    return f"{round(float(x) * 100, 2):g}¢"


def order_ms(t: dict, stage: str) -> str | None:
    """Returns one order's timing for an alert, "49 ms (book 14)", or None if not sent."""
    send, ack = t.get(f"{stage}_send"), t.get(f"{stage}_ack")
    if send is None or ack is None:
        return None
    book = t.get(f"{stage}_book")
    return (f"{ack - send:.0f} ms" if book is None
            else f"{ack - send:.0f} ms (book {book - send:.0f})")


PACIFIC = ZoneInfo("America/Los_Angeles")


def tried_line(plan: PairPlan) -> str:
    """Returns when the trade was tried, in Pacific time to the second: "at 8:06:03 AM PT"."""
    at = plan.detected_at.astimezone(PACIFIC)
    return f"at {at:%I:%M:%S %p}".replace("at 0", "at ", 1) + " PT"


def paper_lines(value: dict | None, missing: str = "no attempt") -> list[str]:
    """Returns the alert's line for the paper trade on the same signal (paper.outcome()), as it
    stands after paper's PM clock check: "paper: filled 10 ct +$0.55", "paper: no fill",
    "paper: refused" or "paper: no attempt"."""
    if value is None:
        return [f"paper: {missing}"]
    if value["status"] == "refused":
        return ["paper: refused"]
    if value["status"] == "no_fill" or not value["contracts"]:
        return ["paper: no fill"]
    status = "filled" if value["status"] == "hedged" else value["status"].replace("_", " ")
    return [f"paper: {status} {value['contracts']:g} ct {signed_money(value['net'])}"[:40]]


NO_FILL_LINES = 25


@dataclass
class NoFillDigest:
    """Collects live no-fills and returns one summary per clock hour (Pacific).

    ntfy.sh takes 250 messages a day from one IP; one alert per no-fill (324 on 2026-12-24)
    used them up by midday, and the trade-cap halt alert was then rejected. Fills and unwinds
    still alert one by one.
    """

    entries: list[tuple[datetime, list[str], str]] = field(default_factory=list)

    def add(self, at: datetime, lines: list[str], paper: list[str]) -> None:
        """Adds one no-fill: its alert lines (no_fill_message) and paper's line."""
        self.entries.append((at, lines, paper[0] if paper else ""))

    def due(self, now: datetime, label: str = "") -> tuple[str, str] | None:
        """Returns the summary (title, body) and clears it once the clock hour of the first
        no-fill is over, else None."""
        if not self.entries:
            return None
        start = self.entries[0][0].astimezone(PACIFIC).replace(minute=0, second=0,
                                                               microsecond=0)
        if now.astimezone(PACIFIC) < start + timedelta(hours=1):
            return None
        entries, self.entries = self.entries, []
        return digest_message(entries, start, label)


def digest_message(entries: list[tuple[datetime, list[str], str]], start: datetime,
                   label: str = "") -> tuple[str, str]:
    """Returns the hourly no-fill summary: counts by asset and by paper's result on the same
    signals, then one line per no-fill (time, market, order, paper)."""
    def hour(t: datetime) -> str:
        return f"{t:%I %p}".lstrip("0")

    assets: dict[str, int] = {}
    papers: dict[str, int] = {}
    rows = []
    for at, lines, paper in entries:
        asset = (lines[0].split(" ", 1)[0] if lines else "?")
        assets[asset] = assets.get(asset, 0) + 1
        result = paper.removeprefix("paper: ") if paper else "not known"
        key = "filled" if result.startswith(("filled", "unwound", "unhedged")) else result
        papers[key] = papers.get(key, 0) + 1
        order = lines[2].removesuffix(": none filled") if len(lines) > 2 else ""
        when = f"{at.astimezone(PACIFIC):%I:%M:%S}".lstrip("0")
        rows.append(f"{when} {asset} {order}" + (f" · {result}" if paper else ""))
    n = len(entries)
    title = (f"MoneyMaker{label or ' live'}: {n} no-fill{'s' if n != 1 else ''}, "
             f"{hour(start)}-{hour(start + timedelta(hours=1))} PT")
    body = [" · ".join(f"{a} {c}" for a, c in sorted(assets.items())) + " · no money moved",
            "paper on the same signals: " + ", ".join(f"{k} {c}" for k, c in
                                                     sorted(papers.items(), key=lambda x: -x[1]))]
    body += rows[:NO_FILL_LINES]
    if n > NO_FILL_LINES:
        body.append(f"...and {n - NO_FILL_LINES} more")
    return title, "\n".join(body)


def timing_lines(plan: PairPlan, result: TradeResult) -> list[str]:
    """Returns a trade alert's latency lines: the signal's age and start delay, each order's
    answer time (and when the venue acted on it), and the whole trade."""
    t = result.timings or {}
    first = result.first or Venue.POLYMARKET_US
    second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
    head = f"timing: signal {plan.signal_age_s * 1000:.0f} ms old"
    if t.get("start_delay") is not None:
        head += f", start +{t['start_delay']:.0f}"
    lines = [head]
    one = order_ms(t, "leg1")
    if one:
        lines.append(f"  {VENUE_NAME[first]} {one}")
    tries = [f"leg2_{i}" for i in range(3) if order_ms(t, f"leg2_{i}")]
    if len(tries) == 1:
        lines.append(f"  {VENUE_NAME[second]} {order_ms(t, tries[0])}")
    elif tries:  # answer times only, to fit a phone line
        each = ", ".join(f"{t[f'{x}_ack'] - t[f'{x}_send']:.0f}" for x in tries)
        lines.append(f"  {VENUE_NAME[second]} {len(tries)} tries: {each} ms")
    back = order_ms(t, "unwind")
    if back:
        lines.append(f"  unwind {back}")
    ends = [v for k, v in t.items() if k.endswith("_ack") or k.endswith("_resolved")]
    if ends:
        lines.append(f"  total {max(ends):.0f} ms")
    return lines if len(lines) > 1 else []


def no_fill_message(plan: PairPlan, result: TradeResult, label: str = "") -> tuple[str, str]:
    """Returns the phone alert for a trade whose first leg bought nothing: the order sent,
    its limit, the venue's round trip and why."""
    first = result.first or Venue.POLYMARKET_US
    leg = plan.leg(first)
    limit = result.leg1_limit if result.leg1_limit is not None else leg.price
    t = result.timings
    lines = [market_name(plan), tried_line(plan),
             f"{VENUE_NAME[first]} {leg.side.value.upper()} {plan.contracts:g} ct "
             f"up to {cents(limit)}: none filled"]
    if order_ms(t, "leg1"):
        lines.append(f"answered in {order_ms(t, 'leg1')}")
    lines.append(f"expected {signed_money(plan.expected_net)} · no money moved")
    note = (result.notes or {}).get("leg1")
    if note and note not in (result.reason or ""):
        lines.append(str(note)[:200])
    if result.reason:
        lines.append(result.reason[:200])
    return f"MoneyMaker{label or ' live'}: no fill", "\n".join(lines)


def trade_message(plan: PairPlan, result: TradeResult,
                  cash: dict[Venue, Decimal] | None = None, cash_note: str = "",
                  label: str = "", paper: list[str] | None = None) -> tuple[str, str]:
    """Returns the phone alert for one trade: what filled at what price, net, and each venue's
    cash left and their total, each with this trade's change (cost and fees out; payouts come
    in only at settlement)."""
    title, lines = trade_lines(plan, result, label)
    lines += paper or []
    lines += cash_lines(cash, cash_note, spend_by_venue(result))
    return title, "\n".join(lines)


def trade_lines(plan: PairPlan, result: TradeResult, label: str = "") -> tuple[str, list[str]]:
    """Returns a trade alert's title and its lines before the paper and cash lines."""
    net = result.locked_net - result.realized_loss
    money = f"{'+' if net >= 0 else '-'}${abs(net):.2f}"
    name = f"MoneyMaker{label or ' live'}"
    n = result.leg2.contracts if result.status == "hedged" else result.leg1.contracts
    title = f"{name}: {n:g} ct {result.status.replace('_', ' ')} {money}"
    first = result.first or Venue.POLYMARKET_US
    legs = {first: result.leg1,
            Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US: result.leg2}

    def leg(venue: Venue) -> str:
        f = legs[venue]
        side = plan.leg(venue).side.value.upper()
        if f.contracts == 0:
            return f"{VENUE_NAME[venue]} {side} none"
        return f"{VENUE_NAME[venue]} {side} {f.contracts:g} ct at {cents(f.cost / f.contracts)}"

    fees = result.leg1.fees + result.leg2.fees + result.unwound.fees
    exp = plan.expected_net
    lines = [market_name(plan), tried_line(plan), leg(Venue.POLYMARKET_US), leg(Venue.KALSHI),
             f"planned {plan.contracts:g} ct, expected {'+' if exp >= 0 else '-'}${abs(exp):.2f}",
             f"fees ${fees:.2f} · net {money}"]
    if result.unwound.contracts:
        lines.append(f"⚠ unwound {result.unwound.contracts:g} ct on {VENUE_NAME[first]}")
    if result.reason:
        lines.append(result.reason[:200])
    lines += timing_lines(plan, result)
    return title, lines


def cash_lines(cash: dict[Venue, Decimal] | None, cash_note: str,
               spent: dict[Venue, Decimal]) -> list[str]:
    """Returns a trade alert's cash lines: each venue's cash left and the total, each with the
    trade's change; empty without cash."""
    if not cash:
        return []
    venues = [v for v in (Venue.KALSHI, Venue.POLYMARKET_US) if v in cash]
    return ["", "cash left" + cash_note] + [
        f"  {VENUE_NAME[v]} ${cash[v]:,.2f} ({signed_money(-spent.get(v, ZERO))})"
        for v in venues] + [
        f"  total ${sum((cash[v] for v in venues), ZERO):,.2f} "
        f"({signed_money(-sum((spent.get(v, ZERO) for v in venues), ZERO))})"]
