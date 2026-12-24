from __future__ import annotations

import asyncio
import contextvars
import random
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import structlog

from moneymaker.edge import Edge
from moneymaker.execution.executor import Executor, TradeResult
from moneymaker.execution.horizons import HorizonBudgets, classify, settles_at
from moneymaker.execution.manual import PairContext, trimmed_plan
from moneymaker.execution.risk import RiskLimits
from moneymaker.fees import FeeModel
from moneymaker.models import Market, Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import (
    Action,
    OrderAck,
    OrderRejected,
    OrderRequest,
    TimeInForce,
    ack_status,
)
from moneymaker.portfolio import Balance, Fill, Order, Position
from moneymaker.treasury import Sizing, leg_costs

log = structlog.get_logger(__name__)

SCALE_SIZES = (20, 50)


def available_depth(ctx: PairContext, edge: Edge, fees: FeeModel, min_edge: Decimal, age: float,
                    now: datetime) -> dict:
    """Returns what the books offered when the trader decided, for sizing studies.

    contracts counts the pairs, at the monitor's half-depth of each level, whose own edge after
    fees is at least min_edge; net is what all of them would make; at_size holds the expected
    net of the first 20 and 50 of them (fewer when fewer were there); levels lists each
    matched piece as [kalshi price, pm price, contracts].
    """
    rate_k, rate_p = fees.rate(ctx.kalshi), fees.rate(ctx.pm)
    one = Decimal(1)
    n = Decimal(0)
    levels = []
    for (pk, ck), (pp, _) in zip(edge.fills_a, edge.fills_b, strict=False):
        marginal = one - pk - pp - rate_k * pk * (one - pk) - rate_p * pp * (one - pp)
        if marginal < min_edge:
            break
        n += ck
        levels.append([float(pk), float(pp), float(ck)])
    whole = n.to_integral_value(rounding="ROUND_FLOOR")

    def net_at(size: Decimal) -> float:
        if size < 1:
            return 0.0
        return float(trimmed_plan(ctx, edge, size, fees, age, now).expected_net)

    return {"contracts": float(n), "net": net_at(whole),
            "at_size": {str(k): net_at(min(Decimal(k), whole)) for k in SCALE_SIZES},
            "levels": levels}

ZERO = Decimal(0)
ONE = Decimal(1)
# The episode, (pair key, started_at), of the trade the current task is running, so the live
# trader's journal can find the paper trade on the same signal.
EPISODE: contextvars.ContextVar[tuple | None] = contextvars.ContextVar("episode", default=None)
BookLookup = Callable[[Venue, str], OrderBook | None]
MarketLookup = Callable[[Venue, str], Market | None]


def sell_levels(book: OrderBook, side: Side) -> list[tuple[Decimal, Decimal]]:
    """Returns the levels a holder of side can sell into, best price first."""
    if side is Side.YES:
        return sorted(book.yes_bids.items(), reverse=True)
    return sorted(((ONE - p, s) for p, s in book.yes_asks.items()), reverse=True)


def miss_note(levels: list[tuple[Decimal, Decimal]], req: OrderRequest, filled: Decimal,
              want: Decimal) -> str:
    """Returns why a simulated order filled less than wanted, for the trade journal.

    It names the best own-side price against the limit when the book had moved past it, or
    how much the levels within the limit held.
    """
    if not levels:
        return "no offers" if req.action is Action.BUY else "no bids"
    best, size = levels[0]
    beyond = best > req.price if req.action is Action.BUY else best < req.price
    if beyond:
        return f"best {best} ({size} ct) beyond limit {req.price}"
    return f"only {filled} of {want} ct within limit {req.price}"


@dataclass
class ClockCheck:
    """One simulated buy waiting to be checked against the venue's book on its own clock.

    target is when the order reached the venue. state holds the levels of the book's latest
    state the venue stamped at or before target, with that stamp and when we received it;
    updates the venue stamped earlier but published late replace it as they arrive.
    """

    market_id: str
    side: Side
    limit: Decimal
    want: Decimal
    filled: Decimal
    target: datetime
    state_ts: datetime | None = None
    received: datetime | None = None
    levels: list[tuple[Decimal, Decimal]] = field(default_factory=list)


@dataclass
class VenueClock:
    """Checks simulated buys against the book as the venue itself had it.

    Paper fills an order against the book it has received when the order would arrive. When
    the venue publishes a move late, that book is out of date and paper fills what the real
    order would not. For horizon_s after each simulated buy, observe() keeps the latest book
    state the venue stamped at or before the order's arrival, including states that reach us
    late, and verdict() refills the order against it. Only markets with a check waiting are
    copied, one side's levels per update.
    """

    horizon_s: float = 2.0
    depth_fraction: Decimal = Decimal("0.5")
    pending: dict[str, list[ClockCheck]] = field(default_factory=dict)
    # The PM fill delay (research/calibrate.py): each order is checked against the book this
    # long after it arrived, as faster traders take stale quotes before ours reaches them.
    fill_delay_s: float = 0.0

    def start(self, book: OrderBook, req: OrderRequest, filled: Decimal,
              at: datetime) -> ClockCheck:
        """Starts checking req, which filled filled contracts against book at at."""
        check = ClockCheck(req.market_id, req.side, req.price, req.contracts, filled,
                           at + timedelta(seconds=self.fill_delay_s))
        self._offer(check, book, at)
        self.pending.setdefault(req.market_id, []).append(check)
        return check

    def observe(self, book: OrderBook) -> None:
        """Offers a book update to the checks waiting on its market."""
        checks = self.pending.get(book.venue_market_id)
        if checks:
            now = book.updated_ts or datetime.now(UTC)
            for check in list(checks):
                if (now - check.target).total_seconds() > 3 * self.horizon_s:
                    checks.remove(check)  # its trade failed before it was read
                else:
                    self._offer(check, book, now)

    def _offer(self, check: ClockCheck, book: OrderBook, received: datetime) -> None:
        """Keeps book's state when it is the latest stamped at or before the order arrived."""
        ts = book.exchange_ts
        if ts is None or not book.synced:
            return
        if check.state_ts is not None and (ts > check.target or ts < check.state_ts):
            return
        check.state_ts, check.received = ts, received
        levels = []
        for price, size in book.iter_buy_levels(check.side):
            levels.append((price, size))
            if price > check.limit:
                break
        check.levels = levels

    def finish(self, check: ClockCheck) -> dict | None:
        """Stops check and returns its verdict, or None when no stamped state was seen.

        contracts is what the order fills against the state; book_ms is how long before the
        order arrived (plus fill_delay_s) the venue stamped that state, late_ms how long it
        took to reach us, and unseen whether it reached us only after that moment (paper never
        saw it).
        """
        checks = self.pending.get(check.market_id, [])
        if check in checks:
            checks.remove(check)
        if not checks:
            self.pending.pop(check.market_id, None)
        if check.state_ts is None or check.received is None:
            return None
        left = check.want
        for price, size in check.levels:
            if left <= 0 or price > check.limit:
                break
            left -= min(size * self.depth_fraction, left)
        contracts = check.want - left
        out = {"contracts": str(contracts), "paper_contracts": str(check.filled),
               "book_ms": round((check.target - check.state_ts).total_seconds() * 1000, 1),
               "late_ms": round((check.received - check.state_ts).total_seconds() * 1000, 1),
               "unseen": check.received > check.target}
        if contracts < check.want:
            req = OrderRequest(Venue.POLYMARKET_US, check.market_id, check.side, Action.BUY,
                               check.want, check.limit, TimeInForce.IOC)
            out["note"] = miss_note(check.levels, req, contracts, check.want)
        return out


def clock_corrected(result: TradeResult, verdict: dict) -> TradeResult:
    """Returns result as it would have gone had the first leg filled only what the venue's own
    clock allows: unchanged when that is at least what paper filled; no fill when it is none;
    otherwise the money scaled to the contracts the clock fills (the second leg is sized to the
    first, so it would have bought as many)."""
    clock, paper = Decimal(verdict["contracts"]), result.leg1.contracts
    if paper <= 0 or clock >= paper:
        return result
    why = f"PM clock: {verdict.get('note', f'{clock} of {paper} ct')}"
    if clock <= 0:
        return replace(result, status="no_fill", reason=why, locked_net=ZERO,
                       realized_loss=ZERO, unhedged=ZERO)
    f = clock / paper
    return replace(result, reason=(f"{result.reason}; {why}" if result.reason else why),
                   locked_net=result.locked_net * f, realized_loss=result.realized_loss * f,
                   unhedged=result.unhedged * f)


def outcome(result: TradeResult, verdict: dict | None = None,
            was: TradeResult | None = None) -> dict:
    """Returns a paper trade's outcome for the live alert: its journaled status, contracts and
    net, why, and the clock check's verdict with what paper first made of it."""
    n = result.leg2.contracts if result.status == "hedged" else result.leg1.contracts
    out = {"status": result.status, "contracts": n,
           "net": result.locked_net - result.realized_loss, "reason": result.reason,
           "note": (result.notes or {}).get("leg1", "")}
    if verdict is not None:
        out["clock"] = verdict
    if was is not None and was is not result:
        first = was.leg2.contracts if was.status == "hedged" else was.leg1.contracts
        out["was"] = {"status": was.status, "contracts": first,
                      "net": was.locked_net - was.realized_loss}
    return out


@dataclass
class SimulatedVenue:
    """A venue that fills IOC orders against the live book as it is when the order would reach
    the venue, and answers when the reply would arrive.

    Each order draws one reply delay: a random latency_samples_s entry when there are any,
    otherwise latency_s. It fills after the matching book_samples_s entry (the live order's
    send-to-book time) when those are given, otherwise after the reply delay minus return_s
    (the venue's answer travelling back), and returns at the reply delay.

    Each level fills at most depth_fraction of its visible size, fees come from the shared fee
    model, and cash and positions are tracked locally. Nothing is sent to any exchange.
    """

    venue: Venue
    books: BookLookup
    markets: MarketLookup
    fees: Callable[[], FeeModel]
    latency_s: float = 0.3
    latency_samples_s: tuple[float, ...] = ()
    book_samples_s: tuple[float, ...] = ()
    return_s: float = 0.0
    rng: random.Random = field(default_factory=random.Random)
    depth_fraction: Decimal = Decimal("0.5")
    cash: Decimal = Decimal(1000)
    sleep: Callable[[float], object] = asyncio.sleep
    positions: dict[tuple[str, Side], Decimal] = field(default_factory=dict)
    costs: dict[tuple[str, Side], Decimal] = field(default_factory=dict)
    fills: list[Fill] = field(default_factory=list)
    closes: dict[str, datetime | None] = field(default_factory=dict)
    seq: int = 0
    # Checks each buy against the venue's book on its own clock, keyed by order id.
    clock: VenueClock | None = None
    checks: dict[str, ClockCheck] = field(default_factory=dict)

    async def place_order(self, req: OrderRequest) -> OrderAck:
        """Waits until the order would reach the venue, fills req against the book at that
        moment, then answers when the reply would arrive (delays_s)."""
        if req.tif is TimeInForce.GTC:
            raise OrderRejected("the simulator only fills IOC and FOK orders")
        arrive, reply = self.delays_s()
        await self.sleep(arrive)
        try:
            return self._fill(req)
        finally:
            if reply > arrive:
                await self.sleep(reply - arrive)

    def _fill(self, req: OrderRequest) -> OrderAck:
        """Fills req against the book as it is now."""
        book = self.books(self.venue, req.market_id)
        market = self.markets(self.venue, req.market_id)
        if book is None or not book.synced or market is None:
            raise OrderRejected(f"{req.market_id}: no synced book to fill against")
        levels = (book.buy_levels(req.side) if req.action is Action.BUY
                  else sell_levels(book, req.side))
        held = self.positions.get((req.market_id, req.side), ZERO)
        want = req.contracts if req.action is Action.BUY else min(req.contracts, held)
        pieces: list[tuple[Decimal, Decimal]] = []
        left = want
        for price, size in levels:
            ok = price <= req.price if req.action is Action.BUY else price >= req.price
            if left <= 0 or not ok:
                break
            take = min(size * self.depth_fraction, left)
            if take > 0:
                pieces.append((price, take))
                left -= take
        filled = want - left
        note = miss_note(levels, req, filled, want) if filled < want else ""
        if req.tif is TimeInForce.FOK and filled < req.contracts:
            pieces, filled = [], ZERO
        self.seq += 1
        order_id = f"sim-{self.venue.value}-{self.seq}"
        self.closes.setdefault(req.market_id, market.close_time)
        fee = self.fees().order_fee(market, pieces) if pieces else ZERO
        notional = sum((p * c for p, c in pieces), ZERO)
        self._book_fill(req, filled, notional, fee, order_id)
        if self.clock is not None and req.action is Action.BUY:
            self.checks[order_id] = self.clock.start(book, req, filled, datetime.now(UTC))
        avg = notional / filled if filled else None
        return OrderAck(self.venue, order_id, req.client_order_id,
                        ack_status(req.tif, req.contracts, filled, ZERO), filled, ZERO, avg,
                        fee if filled else None, datetime.now(UTC), note=note)

    def delay_s(self) -> float:
        """Returns this order's reply delay: a random sample, or latency_s without any."""
        return self.delays_s()[1]

    def delays_s(self) -> tuple[float, float]:
        """Returns this order's (book, reply) delays in seconds, book never above reply."""
        if self.latency_samples_s:
            i = self.rng.randrange(len(self.latency_samples_s))
            reply = self.latency_samples_s[i]
            if len(self.book_samples_s) == len(self.latency_samples_s):
                return min(self.book_samples_s[i], reply), reply
        else:
            reply = self.latency_s
        return max(reply - self.return_s, 0.0), reply

    def _book_fill(self, req: OrderRequest, filled: Decimal, notional: Decimal, fee: Decimal,
                   order_id: str) -> None:
        """Moves cash and positions for a simulated fill and records it."""
        if filled <= 0:
            return
        key = (req.market_id, req.side)
        if req.action is Action.BUY:
            self.cash -= notional + fee
            self.positions[key] = self.positions.get(key, ZERO) + filled
            self.costs[key] = self.costs.get(key, ZERO) + notional + fee
        else:
            held = self.positions.get(key, ZERO)
            basis = self.costs.get(key, ZERO) * filled / held if held else ZERO
            self.cash += notional - fee
            self.positions[key] = held - filled
            self.costs[key] = self.costs.get(key, ZERO) - basis
        price = notional / filled
        self.fills.append(Fill(self.venue, f"{order_id}-f", order_id, req.market_id, req.side,
                               filled, price if req.side is Side.YES else ONE - price, True,
                               fee, datetime.now(UTC)))

    async def get_orderbook(self, venue_market_id: str) -> OrderBook:
        """Returns the live book the simulator fills against."""
        book = self.books(self.venue, venue_market_id)
        if book is None:
            raise OrderRejected(f"{venue_market_id}: no book")
        return book

    async def list_orders(self, **_: object) -> list[Order]:
        """Returns no open orders; simulated orders never rest."""
        return []

    async def list_fills(self, *, since: datetime | None = None) -> list[Fill]:
        """Returns simulated fills, optionally only those at or after since."""
        return [f for f in self.fills if since is None or (f.created_at or since) >= since]

    async def get_balance(self, exchange_index: int | None = None) -> Balance:
        """Returns the simulated cash."""
        return Balance(self.venue, self.cash, self.exposure(), datetime.now(UTC))

    async def list_positions(self) -> list[Position]:
        """Returns open simulated positions at cost."""
        return [Position(self.venue, m, n if s is Side.YES else -n, self.costs.get((m, s), ZERO),
                         ZERO, ZERO, None)
                for (m, s), n in self.positions.items() if n > 0]

    async def cancel_order(self, order_id: str, market_id: str) -> None:
        """Does nothing; simulated orders never rest."""

    def release_closed(self, now: datetime) -> Decimal:
        """Releases positions in markets closed by now, crediting their cost back to cash.

        Returns the cash released. Profit is measured from the trade journal, so simulated
        settlement only needs to free the capital and the open-position limit.
        """
        released = ZERO
        for key, n in list(self.positions.items()):
            close = self.closes.get(key[0])
            if n > 0 and close is not None and close <= now:
                released += self.costs.get(key, ZERO)
                self.positions[key] = ZERO
                self.costs[key] = ZERO
        self.cash += released
        return released

    def exposure(self) -> Decimal:
        """Returns the cost of open simulated positions."""
        return sum((c for k, c in self.costs.items() if self.positions.get(k, ZERO) > 0), ZERO)


@dataclass
class AutoTrader:
    """Turns live monitor edges into executor trades, once per opportunity episode.

    A pair trades when its episode has lasted its entry age (min_signal_age_s, or late_age_s
    in the last late_window_s seconds before the pair settles), with wait_min_edge its edge
    is at least the minimum, no trade is in flight on
    either of its markets, and that episode has not traded yet; simulated fills do not consume
    the real book, so trading an episode again would count the same liquidity twice.
    """

    executor: Executor
    limits: RiskLimits
    fees: Callable[[], FeeModel]
    sim: dict[Venue, SimulatedVenue]
    busy: set[tuple[Venue, str]] = field(default_factory=set)
    traded: set[tuple[tuple[str, str], datetime]] = field(default_factory=set)
    tasks: set[asyncio.Task] = field(default_factory=set)
    results: list[TradeResult] = field(default_factory=list)
    budgets: HorizonBudgets = field(default_factory=HorizonBudgets)
    behind: Callable[[], str | None] = lambda: None
    max_start_delay_s: float | None = 0.1
    late_age_s: float = 0.0
    late_window_s: float = 300.0
    # The live trader reads the monitor's books directly and has no simulator; paper reads
    # them through its simulated venues.
    books: BookLookup | None = None
    # At most this many trades in flight across all pairs (None: one per market only). An
    # edge that arrives while the cap is full is skipped without using up its episode.
    max_in_flight: int | None = None
    # Called with each trade's pair, sizing and edge depth before it is sent or refused.
    on_sizing: Callable[[object, Sizing, Decimal], None] | None = None
    # Each traded episode's outcome (outcome()), set once the trade and its clock check are
    # done; the live trader's alert waits on the one for its own episode.
    outcomes: dict[tuple, asyncio.Future] = field(default_factory=dict)
    max_outcomes: int = 200
    checks: set[asyncio.Task] = field(default_factory=set)
    checking: set[tuple | None] = field(default_factory=set)
    # The trade journal, when it can amend a row (clock corrections) and must be closed.
    writer: object | None = None
    # Pass over an edge whose net per contract is below limits.min_edge_per_contract without
    # using up its episode, so the episode can still trade if it widens; False sends it to
    # the executor, which refuses it and the episode is spent (PAPER_WAIT_MIN_EDGE).
    wait_min_edge: bool = False
    # Returns the series watched per horizon at now (horizons.series_by_horizon); set, the
    # budgets of horizons with a per_market amount, and the treasury's venue cap, follow it.
    watched: Callable[[datetime], dict[str, int]] | None = None

    def book(self, venue: Venue, market_id: str) -> OrderBook | None:
        """Returns the live book of market_id on venue."""
        lookup = self.books if self.books is not None else self.sim[venue].books
        return lookup(venue, market_id)

    def entry_age(self, pair, now: datetime) -> float:
        """Returns the age pair's episode must reach to trade now: late_age_s in the last
        late_window_s seconds before it settles or when its close is unknown, when set;
        min_signal_age_s otherwise."""
        if self.late_age_s <= 0:
            return self.limits.min_signal_age_s
        settle = settles_at(pair.kalshi, pair.pm)
        if settle is None or (settle - now).total_seconds() < self.late_window_s:
            return self.late_age_s
        return self.limits.min_signal_age_s

    def on_edge(self, pair, edge: Edge, started_at: datetime, now: datetime) -> None:
        """Starts a trade for a live edge whose episode is old enough and not yet traded."""
        episode = (pair.key, started_at)
        markets = {(Venue.KALSHI, pair.kalshi.venue_market_id),
                   (Venue.POLYMARKET_US, pair.pm.venue_market_id)}
        if episode in self.traded or markets & self.busy or edge.contracts < 1:
            return
        if self.max_in_flight is not None and len(self.tasks) >= self.max_in_flight:
            return
        if pair.status not in self.limits.allowed_statuses:
            return
        age = (now - started_at).total_seconds()
        if age < self.entry_age(pair, now):
            return
        if self.wait_min_edge and edge.net_per_contract < self.limits.min_edge_per_contract:
            return
        self.traded.add(episode)
        self.busy |= markets
        loop = asyncio.get_running_loop()
        queued = loop.time()
        self.outcomes[episode] = loop.create_future()
        while len(self.outcomes) > self.max_outcomes:
            self.outcomes.pop(next(iter(self.outcomes)))
        task = asyncio.create_task(self._trade(pair, edge, age, now, markets, queued,
                                               episode=episode))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def outcome(self, episode: tuple | None) -> asyncio.Future | None:
        """Returns the future of episode's outcome, or None when this trader did not take it."""
        return None if episode is None else self.outcomes.get(episode)

    def _settle(self, episode: tuple | None, value: dict | None) -> None:
        """Sets episode's outcome once (None: the trade failed before it had one)."""
        fut = self.outcomes.get(episode) if episode is not None else None
        if fut is not None and not fut.done():
            fut.set_result(value)

    async def _trade(self, pair, edge: Edge, age: float, now: datetime,
                     markets: set[tuple[Venue, str]], queued: float | None = None,
                     episode: tuple | None = None) -> None:
        """Sizes and executes one trade, then frees its markets.

        Refuses when the monitor is behind: the trade task started more than
        max_start_delay_s after the signal (the event loop was busy), or behind() names a
        venue feed being read late. Either way the signal's books may be out of date.
        """
        EPISODE.set(episode)
        try:
            late = self.lateness(queued)
            fees = self.fees()
            self.executor.fees = fees
            self.refresh_treasury(now)
            ctx = PairContext(pair.kalshi, pair.pm, pair.status, pair.routed)
            costs = leg_costs(edge, fees, pair.kalshi, pair.pm)
            settle = settles_at(pair.kalshi, pair.pm)
            horizon = classify(None if settle is None else settle - now,
                               self.budgets.horizons)
            stale = late or self.behind() or self.stale_leg(pair, now)
            if stale:
                self._refuse(ctx, edge, fees, age, now, stale, horizon.name)
                return
            self.budgets.release(now)
            self.fit_budgets(now)
            allowed, why = self.budgets.max_contracts(
                horizon, pair.key, {c.venue: c.per_contract for c in costs}, now)
            if why:
                self._refuse(ctx, edge, fees, age, now, f"{horizon.name}: {why}", horizon.name)
                return
            sizing = self.executor.treasury.size(edge.contracts, costs)
            if self.on_sizing is not None:
                self.on_sizing(pair, sizing, edge.contracts)
            contracts = min(sizing.contracts, self.limits.max_contracts, allowed)
            if contracts < 1:
                self._refuse(ctx, edge, fees, age, now,
                             f"{horizon.name}: sized to 0 (bound by {sizing.binding})",
                             horizon.name)
                return
            plan = replace(trimmed_plan(ctx, edge, contracts, fees, age, now, horizon.name),
                           available=self.available(ctx, edge, fees, age, now))
            result = await self.executor.execute(plan, queued)
            self.results.append(result)
            self._check_clock(plan, result, episode)
            if result.leg1.contracts > 0:
                paired = result.leg2.contracts
                first = result.first or Venue.POLYMARKET_US
                second = Venue.KALSHI if first is Venue.POLYMARKET_US else Venue.POLYMARKET_US
                spend = {first: result.leg1.per_contract * paired,
                         second: result.leg2.cost + result.leg2.fees}
                self.budgets.record(horizon, pair.key, spend, settle, now)
        except Exception as exc:
            log.warning("paper.trade_failed", pair=pair.key, error=repr(exc)[:300])
        finally:
            self.busy -= markets
            if episode not in self.checking:
                self._settle(episode, None)

    def _check_clock(self, plan, result: TradeResult, episode: tuple | None) -> None:
        """Starts the clock check of result's first-leg buy, or sets episode's outcome now
        when there is none to check."""
        venue = result.first or Venue.POLYMARKET_US
        s = self.sim.get(venue)
        check = None
        if s is not None and s.clock is not None and result.leg1.orders:
            check = s.checks.pop(result.leg1.orders[0], None)
        for sim in self.sim.values():  # buys that were not the first leg are not checked
            for oid in (*result.leg2.orders, *result.unwound.orders):
                if sim.clock is not None and (extra := sim.checks.pop(oid, None)) is not None:
                    sim.clock.finish(extra)
        if check is None:
            self._settle(episode, outcome(result))
            return
        self.checking.add(episode)
        task = asyncio.create_task(self._recheck(plan, result, s.clock, check, episode))
        self.checks.add(task)
        task.add_done_callback(self.checks.discard)

    async def _recheck(self, plan, result: TradeResult, clock: VenueClock, check: ClockCheck,
                       episode: tuple | None) -> None:
        """Waits out the clock's horizon, then journals what the first leg would have filled
        on the venue's clock and corrects the trade when that is less than paper filled."""
        verdict = None
        fixed = result
        try:
            await asyncio.sleep(clock.horizon_s)
            verdict = clock.finish(check)
            if verdict is not None:
                fixed = clock_corrected(result, verdict)
                if self.writer is not None:
                    self.writer.amend(plan, fixed, {"pm_clock": verdict | (
                        {} if fixed is result else {"was": {
                            "status": result.status, "locked_net": str(result.locked_net),
                            "realized_loss": str(result.realized_loss)}})})
                if fixed is not result:
                    log.info("paper.clock_corrected", pair=plan.kalshi.market.venue_market_id,
                             was=result.status, now=fixed.status,
                             contracts=verdict["contracts"], note=verdict.get("note", ""))
        except Exception as exc:
            log.warning("paper.clock_check_failed", error=repr(exc)[:200])
        finally:
            clock.finish(check)
            self.checking.discard(episode)
            self._settle(episode, outcome(fixed, verdict, result))

    def lateness(self, queued: float | None) -> str | None:
        """Returns why the trade task started too late after its signal, or None."""
        if queued is None or self.max_start_delay_s is None:
            return None
        delay = asyncio.get_running_loop().time() - queued
        if delay > self.max_start_delay_s:
            return (f"event loop {delay * 1000:,.0f} ms behind "
                    f"(limit {self.max_start_delay_s * 1000:g} ms)")
        return None

    def stale_leg(self, pair, now: datetime) -> str | None:
        """Returns why a leg's book is too old to trade on, or None when both are fresh.

        A book's age is the time since it last changed at any level; max_book_age_s None
        turns the check off.
        """
        limit = self.limits.max_book_age_s
        if limit is None:
            return None
        for venue, market_id in ((Venue.KALSHI, pair.kalshi.venue_market_id),
                                 (Venue.POLYMARKET_US, pair.pm.venue_market_id)):
            book = self.book(venue, market_id)
            if book is None or book.updated_ts is None:
                return f"{venue.value} book has no update time"
            age = (now - book.updated_ts).total_seconds()
            if age > limit:
                return f"{venue.value} book {age:.1f} s old (limit {limit:g} s)"
        return None

    def available(self, ctx: PairContext, edge: Edge, fees: FeeModel, age: float,
                  now: datetime) -> dict | None:
        """Returns the books' depth and each book's age in seconds at decision time, or None
        when neither can be worked out."""
        out: dict = {}
        try:
            out = available_depth(ctx, edge, fees, self.limits.min_edge_per_contract, age, now)
        except Exception as exc:
            log.warning("paper.available_failed", error=repr(exc)[:200])
        ages = self.book_ages(ctx, now)
        if ages:
            out = {**out, "book_age_s": ages}
        return out or None

    def book_ages(self, ctx: PairContext, now: datetime) -> dict[str, float]:
        """Returns seconds since each leg's book last changed, keyed kalshi and pm, leaving out
        a book with no update time."""
        ages = {}
        for name, venue, market in (("kalshi", Venue.KALSHI, ctx.kalshi),
                                    ("pm", Venue.POLYMARKET_US, ctx.pm)):
            book = self.book(venue, market.venue_market_id)
            if book is not None and book.updated_ts is not None:
                ages[name] = round((now - book.updated_ts).total_seconds(), 3)
        return ages

    def _refuse(self, ctx: PairContext, edge: Edge, fees: FeeModel, age: float, now: datetime,
                reason: str, horizon: str) -> None:
        """Journals a trade the budgets or caps blocked, with what it was expected to make."""
        n = min(edge.contracts, self.limits.max_contracts).to_integral_value(rounding="ROUND_FLOOR")
        if n < 1 or self.executor.journal is None:
            return
        plan = replace(trimmed_plan(ctx, edge, n, fees, age, now, horizon),
                       available=self.available(ctx, edge, fees, age, now))
        result = TradeResult("refused", reason)
        self.results.append(result)
        self._settle(EPISODE.get(), outcome(result))
        self.executor.journal(plan, result)
        log.info("paper.refused", pair=ctx.kalshi.venue_market_id, reason=reason)

    def fit_budgets(self, now: datetime) -> None:
        """Scales the budgets to the series watched now, when watched is set, and raises the
        treasury's venue cap to their total so it never binds before them."""
        if self.watched is None:
            return
        self.budgets.set_markets(self.watched(now))
        treasury = self.executor.treasury
        total = self.budgets.total_budget
        if total > treasury.config.max_venue_notional:
            treasury.config = replace(treasury.config, max_venue_notional=total)

    def refresh_treasury(self, now: datetime) -> None:
        """Loads the simulated balances into the treasury, which clears its reservations."""
        for venue, s in self.sim.items():
            s.release_closed(now)
            self.executor.treasury.snapshot(venue, spendable=s.cash,
                                            positions_value=s.exposure(),
                                            exposure=s.exposure(), started_at=now)

    async def drain(self) -> None:
        """Waits for trades still in flight, then for their clock checks."""
        if self.tasks:
            await asyncio.gather(*list(self.tasks), return_exceptions=True)
        if self.checks:
            await asyncio.gather(*list(self.checks), return_exceptions=True)
