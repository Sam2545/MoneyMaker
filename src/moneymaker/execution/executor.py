from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import ROUND_FLOOR, Decimal
from typing import Any, Protocol

import structlog

from moneymaker.execution.risk import RiskManager
from moneymaker.fees import FeeModel
from moneymaker.models import Market, Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import (
    Action,
    OrderAck,
    OrderNotSent,
    OrderRejected,
    OrderRequest,
    OrderUnknown,
    TimeInForce,
)
from moneymaker.portfolio import Fill, Order
from moneymaker.treasury import Treasury

log = structlog.get_logger(__name__)

ZERO = Decimal(0)
ONE = Decimal(1)
PM_STOPGAP_S = 6.0
KALSHI_LOOKUPS = 3


class OrderVenue(Protocol):
    """The order and account calls the executor needs from a venue client."""

    venue: Venue

    async def place_order(self, req: OrderRequest) -> OrderAck: ...
    async def get_orderbook(self, venue_market_id: str) -> OrderBook: ...
    async def list_fills(self, *, since: datetime | None = None) -> list[Fill]: ...
    async def list_orders(self, **filters: Any) -> list[Order]: ...


BOOK_SLACK_MS = 5.0
"""How far a venue's execution time may fall outside our send-to-answer span (clock offsets
and the venue's millisecond rounding) and still be recorded as the order's book time."""

@dataclass(frozen=True)
class LegPlan:
    """One leg to buy: market, side, and the worst own-side price the signal allowed."""

    market: Market
    side: Side
    price: Decimal


@dataclass(frozen=True)
class PairPlan:
    """A sized two-leg buy that pays $1 per pair, with the signal that produced it."""

    kalshi: LegPlan
    pm: LegPlan
    label: str
    contracts: Decimal
    expected_net: Decimal
    status: str
    signal_age_s: float
    detected_at: datetime
    horizon: str = ""
    available: dict | None = None
    # Market speed at the decision (moneymaker/speed.py), filled in after the trade by the
    # live trader's journal, so working it out never delays an order.
    speed: dict | None = None

    def leg(self, venue: Venue) -> LegPlan:
        """Returns the plan's leg on venue."""
        return self.kalshi if venue is Venue.KALSHI else self.pm


@dataclass
class LegFills:
    """What one leg actually bought or sold across its orders."""

    contracts: Decimal = ZERO
    cost: Decimal = ZERO
    fees: Decimal = ZERO
    orders: list[str] = field(default_factory=list)

    def add(self, contracts: Decimal, price: Decimal | None, fee: Decimal | None,
            order_id: str | None) -> None:
        """Adds one order's fill to the leg."""
        if contracts > 0 and price is not None:
            self.contracts += contracts
            self.cost += contracts * price
        self.fees += fee or ZERO
        if order_id:
            self.orders.append(order_id)

    @property
    def per_contract(self) -> Decimal:
        """Returns cash paid per contract including fees, or 0 when nothing filled."""
        return (self.cost + self.fees) / self.contracts if self.contracts else ZERO


@dataclass
class TradeResult:
    """The outcome of one pair trade, its money and its stage timestamps."""

    status: str
    reason: str = ""
    first: Venue | None = None
    leg1: LegFills = field(default_factory=LegFills)
    leg2: LegFills = field(default_factory=LegFills)
    unwound: LegFills = field(default_factory=LegFills)
    unhedged: Decimal = ZERO
    locked_net: Decimal = ZERO
    realized_loss: Decimal = ZERO
    timings: dict[str, float] = field(default_factory=dict)
    leg1_limit: Decimal | None = None
    notes: dict[str, str] = field(default_factory=dict)

    def summary(self) -> dict[str, Any]:
        """Returns the result as plain values for the journal and logs."""
        def leg(f: LegFills) -> dict[str, str]:
            return {"contracts": str(f.contracts), "cost": str(f.cost), "fees": str(f.fees),
                    "orders": ",".join(f.orders)}
        out = {
            "status": self.status, "reason": self.reason,
            "first": self.first.value if self.first else None,
            "leg1": leg(self.leg1), "leg2": leg(self.leg2), "unwound": leg(self.unwound),
            "unhedged": str(self.unhedged), "locked_net": str(self.locked_net),
            "realized_loss": str(self.realized_loss), "timings": self.timings,
        }
        if self.leg1_limit is not None:
            out["leg1_limit"] = str(self.leg1_limit)
        if self.notes:
            out["notes"] = self.notes
        return out


def floor_tick(price: Decimal, tick: Decimal) -> Decimal:
    """Rounds price down to the market's tick."""
    return (price / tick).to_integral_value(rounding=ROUND_FLOOR) * tick


def max_buy_price(market: Market, fees: FeeModel, budget: Decimal,
                  side: Side = Side.YES) -> Decimal | None:
    """Returns the highest price p of side the market accepts with p plus its per-contract
    fee within budget.

    p + fee(p) rises with p, so the search walks down from budget through the prices the
    market allows (Market.floor_price: Kalshi's steps depend on the price). Returns None when
    even the lowest price exceeds budget.
    """
    low = market.min_tick()
    p = market.floor_price(min(budget, ONE - low), side)
    while p >= low:
        if p + fees.unrounded(market, p, ONE) <= budget:
            return p
        p = market.floor_price(p - low, side)
    return None


def own_bid(book: OrderBook, side: Side) -> Decimal | None:
    """Returns the best price a holder of side can sell at now, or None."""
    if side is Side.YES:
        bid = book.best_bid()
        return bid[0] if bid else None
    ask = book.best_ask()
    return ONE - ask[0] if ask else None


@dataclass
class Executor:
    """Buys both legs of a pair, hedges or unwinds a stuck leg, and enforces risk limits.

    The first leg is sent as an IOC at the plan's worst price, or with first_leg_limit "edge"
    at the highest price that still leaves min_edge_per_contract after fees against the second
    leg's planned price (see first_leg_price). The second is sized to the first leg's actual
    fill and priced at break-even, then retried up to hedge_retries times allowing a loss of
    hedge_allowance per contract. Whatever stays unhedged is sold back with a reduce-only IOC.
    Any order whose outcome cannot be resolved halts trading.
    """

    venues: dict[Venue, OrderVenue]
    fees: FeeModel
    treasury: Treasury
    risk: RiskManager
    first_venue: Venue = Venue.POLYMARKET_US
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    sleep: Callable[[float], Any] = asyncio.sleep
    journal: Callable[[PairPlan, TradeResult], None] | None = None
    first_leg_limit: str = "planned"
    # The live streamed book for (venue, market id), which unwinds price from; the venue's
    # REST book is the fallback (Polymarket's public REST book can trail the stream by seconds).
    books: Callable[[Venue, str], OrderBook | None] | None = None
    # Returns the event loop's worst stall between two loop times (LagProbe.max_between);
    # each trade's timings then record the worst stall while it was queued or running.
    loop_lag: Callable[[float, float], float] | None = None

    def first_leg_price(self, plan: PairPlan, first: LegPlan, second: LegPlan) -> Decimal:
        """Returns the first leg's IOC limit.

        "planned" keeps the worst price the signal saw. "edge" raises it to the highest tick
        whose price plus fee, added to the second leg's planned price plus fee, leaves at least
        min_edge_per_contract below $1, so the order still fills when its level moved but the
        pair still clears the minimum edge; never below the planned price.
        """
        if self.first_leg_limit != "edge":
            return first.price
        second_cost = second.price + self.fees.unrounded(second.market, second.price, ONE)
        budget = ONE - self.risk.limits.min_edge_per_contract - second_cost
        price = max_buy_price(first.market, self.fees, budget, first.side)
        return first.price if price is None else max(price, first.price)

    async def execute(self, plan: PairPlan, queued: float | None = None) -> TradeResult:
        """Runs one pair trade end to end and returns what happened.

        queued is the event loop time the trade's edge was seen; the timings then hold
        start_delay, the milliseconds from then to this call, and loop_lag_max, the worst
        event loop stall from then until the trade ended.
        """
        t0 = time.monotonic()
        loop_t0 = asyncio.get_running_loop().time()
        stamp: dict[str, float] = {}
        if queued is not None:
            stamp["start_delay"] = round((loop_t0 - queued) * 1000, 1)

        def mark(name: str, at_ms: float | None = None) -> float:
            stamp[name] = round((time.monotonic() - t0) * 1000 if at_ms is None else at_ms, 1)
            return stamp[name]

        key = f"trade-{id(stamp)}"
        try:
            result = await self._execute(plan, mark, key)
        finally:
            self.risk.end_exposure(key)
        if self.loop_lag is not None:
            stamp["loop_lag_max"] = round(self.loop_lag(
                loop_t0 if queued is None else queued, asyncio.get_running_loop().time()), 1)
        result.timings = stamp
        if self.journal is not None:
            self.journal(plan, result)
        log.info("executor.trade", pair=f"{plan.kalshi.market.venue_market_id} / "
                 f"{plan.pm.market.venue_market_id}", **result.summary())
        return result

    async def _execute(self, plan: PairPlan, mark: Callable[..., float],
                       key: str = "trade") -> TradeResult:
        """Runs the trade; execute adds timings and journals the result."""
        now = self.clock()
        first_leg = plan.leg(self.first_venue)
        second_venue = (Venue.KALSHI if self.first_venue is Venue.POLYMARKET_US
                        else Venue.POLYMARKET_US)
        second_leg = plan.leg(second_venue)
        price1 = self.first_leg_price(plan, first_leg, second_leg)
        notional = plan.contracts * (plan.kalshi.price + plan.pm.price)
        edge_pc = plan.expected_net / plan.contracts if plan.contracts else ZERO
        refused = self.risk.check(status=plan.status, signal_age_s=plan.signal_age_s,
                                  contracts=plan.contracts, notional=notional,
                                  first_leg_notional=plan.contracts * price1,
                                  edge_per_contract=edge_pc, now=now)
        if refused:
            return TradeResult("refused", refused)
        # Held from here, so trades cleared at the same moment see each other's first legs.
        self.risk.note_exposure(key, plan.contracts * price1)
        mark("checked")
        result = TradeResult("open", first=self.first_venue)
        if price1 != first_leg.price:
            result.leg1_limit = price1

        req1 = self._order(first_leg, Action.BUY, plan.contracts, price1)
        self._reserve(req1, first_leg.market)
        filled1 = await self._send(req1, result.leg1, mark, "leg1", result)
        if filled1 is None:
            result.status, result.reason = "unresolved", "first leg outcome unknown"
            self.risk.leave_unhedged(plan.contracts * first_leg.price)
            self.risk.halt(f"unresolved first leg on {req1.market_id}")
            return result
        if result.leg1.contracts == 0:
            self.treasury.release(req1.client_order_id)
            result.status = "no_fill"
            note = result.notes.get("leg1")
            result.reason = result.reason or (
                f"first leg did not fill: {note}" if note else "first leg did not fill")
            return result
        self.risk.note_exposure(key, result.leg1.cost + result.leg1.fees)

        remaining = result.leg1.contracts
        budget = ONE - result.leg1.per_contract
        for attempt in range(1 + self.risk.limits.hedge_retries):
            allowance = ZERO
            if attempt > 0:
                allowance = await self.hedge_allowance(first_leg, remaining,
                                                       result.leg1.per_contract)
                result.notes[f"leg2_{attempt}_allow"] = str(allowance)
            price = max_buy_price(second_leg.market, self.fees, budget + allowance,
                                  second_leg.side)
            if price is None:
                break
            req2 = self._order(second_leg, Action.BUY, remaining, price)
            self._reserve(req2, second_leg.market)
            got = await self._send(req2, result.leg2, mark, f"leg2_{attempt}", result)
            if got is None:
                result.status, result.reason = "unresolved", "second leg outcome unknown"
                self.risk.halt(f"unresolved second leg on {req2.market_id}")
                return result
            remaining = result.leg1.contracts - result.leg2.contracts
            if remaining <= 0:
                break

        if remaining > 0:
            await self._unwind(first_leg, remaining, result, mark)
        result.unhedged = result.leg1.contracts - result.leg2.contracts - result.unwound.contracts
        self._settle_accounts(result, first_leg)
        if result.unhedged > 0:
            result.status = "unhedged"
            market = first_leg.market.venue_market_id
            self.risk.halt(f"{result.unhedged} contracts left unhedged on {market}")
        elif result.unwound.contracts > 0:
            result.status = "partial_unwound" if result.leg2.contracts > 0 else "unwound"
        else:
            result.status = "hedged"
        return result

    async def hedge_allowance(self, leg: LegPlan, contracts: Decimal,
                              paid_per_contract: Decimal) -> Decimal:
        """Returns how far below break-even, per contract, a second-leg retry may hedge.

        With hedge_rule "fixed" that is hedge_max_loss_per_contract. With "cheaper" it is what
        unwinding contracts of the first leg would lose per contract now, read from the book
        the unwind itself would sell into (unwind_book): paid_per_contract less the proceeds
        after fees of the bids the unwind's limit (unwind_price) reaches. Hedging within it
        loses less than unwinding, so the trade takes whichever loses less. It may be negative
        when the leg would sell back at a profit, and is never above hedge_max_loss_cap. When
        that book has no bids or cannot take every contract, the unwind would leave contracts
        unhedged, which any hedge beats, so the allowance is the cap.
        """
        limits = self.risk.limits
        if limits.hedge_rule != "cheaper":
            return limits.hedge_max_loss_per_contract
        book = await self.unwind_book(leg)
        floor = None if book is None else self.unwind_price(leg, book)
        if floor is None:
            return limits.hedge_max_loss_cap
        left, proceeds, fee = contracts, ZERO, ZERO
        for price, size in book.sell_levels(leg.side):
            if price < floor or left <= 0:
                break
            take = min(left, size)
            proceeds += take * price
            fee += self.fees.unrounded(leg.market, price, take)
            left -= take
        if left > 0:
            return limits.hedge_max_loss_cap
        loss = paid_per_contract - (proceeds - fee) / contracts
        return min(loss, limits.hedge_max_loss_cap)

    async def unwind_book(self, leg: LegPlan) -> OrderBook | None:
        """Returns the book an unwind of leg sells into: the streamed book when synced, else
        the venue's own book, or None when neither can be read."""
        book = self.books(leg.market.venue, leg.market.venue_market_id) if self.books else None
        if book is None or not book.synced:
            try:
                book = await self.venues[leg.market.venue].get_orderbook(
                    leg.market.venue_market_id)
            except Exception as err:
                log.warning("executor.unwind_book_failed", error=repr(err))
                return None
        return book

    def unwind_price(self, leg: LegPlan, book: OrderBook) -> Decimal | None:
        """Returns the unwind's IOC sell limit: the own-side bid less unwind_slippage, at
        least the market's lowest price; None when there is no bid."""
        bid = own_bid(book, leg.side)
        if bid is None:
            return None
        return max(leg.market.floor_price(bid - self.risk.limits.unwind_slippage, leg.side),
                   leg.market.min_tick())

    def _order(self, leg: LegPlan, action: Action, contracts: Decimal,
               price: Decimal) -> OrderRequest:
        """Returns an IOC order for leg."""
        return OrderRequest(leg.market.venue, leg.market.venue_market_id, leg.side, action,
                            contracts, price, TimeInForce.IOC)

    def _reserve(self, req: OrderRequest, market: Market) -> None:
        """Holds the order's worst-case cash in the treasury."""
        fee = self.fees.unrounded(market, req.price, req.contracts)
        self.treasury.reserve(req.client_order_id, req.venue, req.notional + fee, self.clock())

    async def _send(self, req: OrderRequest, fills: LegFills, mark: Callable[..., float],
                    stage: str, result: TradeResult) -> Decimal | None:
        """Sends req and adds its fill to fills; returns contracts filled or None if unknown.

        A refused or rejected order fills nothing and its error becomes result.reason. An
        unknown outcome is looked up before returning; None means the lookup could not settle it.
        """
        client = self.venues[req.venue]
        sent = mark(f"{stage}_send")
        sent_wall = time.time()
        try:
            ack = await client.place_order(req)
        except (OrderNotSent, OrderRejected) as exc:
            mark(f"{stage}_ack")
            self.treasury.release(req.client_order_id)
            log.warning("executor.order_failed", stage=stage, error=str(exc)[:300])
            result.reason = f"{stage}: {str(exc)[:200]}"
            return ZERO
        except OrderUnknown as exc:
            self.treasury.mark_unknown(req.client_order_id)
            resolved = await self._resolve(req, exc)
            mark(f"{stage}_resolved")
            if resolved is None:
                return None
            filled, price, fee, order_id = resolved
            fills.add(filled, price, fee, order_id)
            return filled
        acked = mark(f"{stage}_ack")
        self._mark_book(mark, stage, sent, acked, sent_wall, ack.exchange_ts)
        if ack.note:
            result.notes[stage] = ack.note
        fills.add(ack.filled or ZERO, ack.avg_price, ack.fee, ack.order_id)
        return ack.filled or ZERO

    @staticmethod
    def _mark_book(mark: Callable[..., float], stage: str, sent: float, acked: float,
                   sent_wall: float, exchange_ts: datetime | None) -> None:
        """Records {stage}_book: when the venue says it acted on the order (its execution
        time, about when the order reached the book), on the trade's millisecond clock.

        Skipped when the venue gave no time or it falls outside the send-to-answer span by more
        than BOOK_SLACK_MS (clocks disagree), and clamped into that span otherwise.
        """
        if exchange_ts is None:
            return
        after = (exchange_ts.timestamp() - sent_wall) * 1000
        span = acked - sent
        if after < -BOOK_SLACK_MS or after > span + BOOK_SLACK_MS:
            return
        mark(f"{stage}_book", sent + min(max(after, 0.0), span))

    async def _resolve(
        self, req: OrderRequest, exc: OrderUnknown
    ) -> tuple[Decimal, Decimal | None, Decimal | None, str | None] | None:
        """Finds what an order with an unknown outcome did, from the venue's own records.

        Kalshi orders are matched by client order id. PM US orders have none, so after PM's
        5-second stopgap the market's trades since the send are matched by order id when known,
        otherwise by side; any order still open on the market is reported as unresolved.
        Returns (filled, own-side average price, fee, order id) or None.
        """
        client = self.venues[req.venue]
        sent = self.clock()
        try:
            if req.venue is Venue.KALSHI:
                for _ in range(KALSHI_LOOKUPS):
                    await self.sleep(1.0)
                    orders = await client.list_orders(status=None, ticker=req.market_id)
                    match = next((o for o in orders if o.client_order_id == req.client_order_id),
                                 None)
                    if match is not None and match.status != "resting":
                        fills = [f for f in await client.list_fills(
                            since=sent - timedelta(seconds=30)) if f.order_id == match.order_id]
                        return self._sum_fills(fills, match.order_id)
                return None
            await self.sleep(PM_STOPGAP_S)
            open_here = [o for o in await client.list_orders() if o.market_id == req.market_id]
            if open_here:
                return None
            fills = [f for f in await client.list_fills(since=sent - timedelta(seconds=15))
                     if f.market_id == req.market_id and f.is_taker
                     and (f.order_id == exc.order_id if exc.order_id else f.side is req.side)]
            return self._sum_fills(fills, exc.order_id)
        except Exception as err:
            log.warning("executor.resolve_failed", order=req.client_order_id, error=repr(err))
            return None

    @staticmethod
    def _sum_fills(
        fills: list[Fill], order_id: str | None
    ) -> tuple[Decimal, Decimal | None, Decimal | None, str | None]:
        """Returns total contracts, average own-side price and fee across fills."""
        n = sum((f.contracts for f in fills), ZERO)
        avg = sum((f.contracts * f.price for f in fills), ZERO) / n if n else None
        fee = sum((f.fee or ZERO for f in fills), ZERO)
        return n, avg, fee, order_id

    async def _unwind(self, leg: LegPlan, contracts: Decimal, result: TradeResult,
                      mark: Callable[..., float]) -> None:
        """Sells back contracts of leg with a reduce-only IOC below the current bid."""
        book = await self.unwind_book(leg)
        price = None if book is None else self.unwind_price(leg, book)
        if price is None:
            return
        req = self._order(leg, Action.SELL, contracts, price)
        got = await self._send(req, result.unwound, mark, "unwind", result)
        if got is None:
            result.reason = "unwind outcome unknown"

    def _settle_accounts(self, result: TradeResult, first_leg: LegPlan) -> None:
        """Computes locked net on paired contracts and realized loss on unwound ones."""
        paired = result.leg2.contracts
        l1, l2, uw = result.leg1, result.leg2, result.unwound
        if paired > 0:
            result.locked_net = paired - paired * l1.per_contract - (l2.cost + l2.fees)
        if uw.contracts > 0:
            cost_back = uw.contracts * l1.per_contract
            result.realized_loss = cost_back - (uw.cost - uw.fees)
        loss = result.realized_loss + max(ZERO, -result.locked_net)
        self.risk.record_loss(loss, self.clock())
        if result.unhedged > 0:
            self.risk.leave_unhedged(result.unhedged * l1.per_contract)
        self.treasury.record_spend({
            first_leg.market.venue: l1.cost + l1.fees,
            (Venue.KALSHI if first_leg.market.venue is Venue.POLYMARKET_US
             else Venue.POLYMARKET_US): l2.cost + l2.fees,
        })
