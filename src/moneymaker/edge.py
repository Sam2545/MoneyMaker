from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from moneymaker.fees import FeeModel
from moneymaker.models import Market, Side
from moneymaker.orderbook import OrderBook

ONE = Decimal(1)
ZERO = Decimal(0)
DAY_S = Decimal(86400)
MIN_DAYS = Decimal(1) / Decimal(24)
"""The shortest time to settle annualized returns use: one hour."""
MIN_DAYS_S = 3600.0
AUTO = object()
"""Default of price_pair's days_to_settle: work it out from the markets."""


@dataclass(frozen=True)
class Leg:
    """One side of a pair trade: buy `side` on `market` using `book`."""

    market: Market
    book: OrderBook
    side: Side


@dataclass(frozen=True)
class Edge:
    """The sized, fee-adjusted result of buying both legs of a pair."""

    label: str
    contracts: Decimal
    cost: Decimal
    fees: Decimal
    net: Decimal
    days_to_settle: Decimal | None
    top_marginal: Decimal | None
    fills_a: tuple[tuple[Decimal, Decimal], ...]
    fills_b: tuple[tuple[Decimal, Decimal], ...]

    @property
    def net_per_contract(self) -> Decimal:
        """Returns net profit divided by contracts, or 0 when nothing is sized."""
        return self.net / self.contracts if self.contracts else ZERO

    @property
    def capital(self) -> Decimal:
        """Returns the cash required to open both legs including fees."""
        return self.cost + self.fees

    @property
    def annualized(self) -> Decimal | None:
        """Returns net / capital scaled to a 365-day year, or None without a settle date."""
        if not self.contracts or not self.capital or not self.days_to_settle:
            return None
        return self.net / self.capital * Decimal(365) / self.days_to_settle


def days_until(*markets: Market, now: datetime | None = None) -> Decimal | None:
    """Returns days until the latest expiration (or close) among markets, at least 1/24."""
    latest = None
    for m in markets:
        t = m.expiration_time or m.close_time
        if t is None:
            return None
        if latest is None or t > latest:
            latest = t
    if latest is None:
        raise ValueError("days_until needs at least one market")
    seconds = (latest - (now or datetime.now(UTC))).total_seconds()
    if seconds < MIN_DAYS_S:  # always so for 15-minute markets: skip the Decimal division
        return MIN_DAYS
    return max(Decimal(seconds) / DAY_S, MIN_DAYS)


def price_pair(
    a: Leg,
    b: Leg,
    fees: FeeModel,
    *,
    min_edge_per_contract: Decimal = Decimal("0.002"),
    max_contracts: Decimal | None = None,
    depth_haircut: Decimal = Decimal("0.5"),
    label: str = "",
    days_to_settle: Decimal | object | None = AUTO,
) -> Edge:
    """Sizes a two-leg buy that pays $1 per pair and returns its fee-adjusted edge.

    Walks both ladders together and stops before the first marginal contract whose
    pre-rounding edge is below min_edge_per_contract. Each visible level is used up to
    depth_haircut of its size. Fees are then rounded per leg as one order each.

    When either side is empty, or the best prices already fall short of
    min_edge_per_contract, nothing can be sized: the ladders are not built and the empty
    Edge is returned straight away. Most evaluations end here.

    days_to_settle is worked out from the markets unless given, as best_edge does once
    for both directions of a pair.
    """
    if days_to_settle is AUTO:
        days_to_settle = days_until(a.market, b.market)
    pa, pb = a.book.best_buy_price(a.side), b.book.best_buy_price(b.side)
    if pa is None or pb is None:
        return _unsized(label, None, days_to_settle)
    rate_a, rate_b = fees.rate(a.market), fees.rate(b.market)
    top_marginal = ONE - pa - pb - rate_a * pa * (ONE - pa) - rate_b * pb * (ONE - pb)
    if top_marginal < min_edge_per_contract:
        return _unsized(label, top_marginal, days_to_settle)

    # Only the levels the walk reaches are read and cut by the haircut; it rarely gets
    # past the cached top few, so the sides are seldom sorted whole.
    levels_a = a.book.iter_buy_levels(a.side)
    levels_b = b.book.iter_buy_levels(b.side)
    pa, rem_a = next(levels_a)
    pb, rem_b = next(levels_b)
    rem_a *= depth_haircut
    rem_b *= depth_haircut
    fills_a: list[tuple[Decimal, Decimal]] = []
    fills_b: list[tuple[Decimal, Decimal]] = []
    total = ZERO
    while True:
        marginal = ONE - pa - pb - rate_a * pa * (ONE - pa) - rate_b * pb * (ONE - pb)
        if marginal < min_edge_per_contract:
            break
        take = min(rem_a, rem_b)
        if max_contracts is not None:
            take = min(take, max_contracts - total)
        if take <= 0:
            break
        fills_a.append((pa, take))
        fills_b.append((pb, take))
        total += take
        rem_a -= take
        rem_b -= take
        if rem_a <= 0:
            nxt = next(levels_a, None)
            if nxt is None:
                break
            pa, rem_a = nxt[0], nxt[1] * depth_haircut
        if rem_b <= 0:
            nxt = next(levels_b, None)
            if nxt is None:
                break
            pb, rem_b = nxt[0], nxt[1] * depth_haircut

    cost = sum((p * c for p, c in fills_a + fills_b), ZERO)
    fee_total = (fees.order_fee(a.market, fills_a) if fills_a else ZERO) + (
        fees.order_fee(b.market, fills_b) if fills_b else ZERO
    )
    return Edge(
        label=label,
        contracts=total,
        cost=cost,
        fees=fee_total,
        net=total - cost - fee_total,
        days_to_settle=days_to_settle,  # type: ignore[arg-type]
        top_marginal=top_marginal,
        fills_a=tuple(fills_a),
        fills_b=tuple(fills_b),
    )


def _unsized(label: str, top_marginal: Decimal | None, days_to_settle) -> Edge:
    """Returns the Edge price_pair gives when no contract can be sized."""
    return Edge(
        label=label,
        contracts=ZERO,
        cost=ZERO,
        fees=ZERO,
        net=ZERO,
        days_to_settle=days_to_settle,
        top_marginal=top_marginal,
        fills_a=(),
        fills_b=(),
    )


def pair_legs(
    kalshi: tuple[Market, OrderBook],
    pm: tuple[Market, OrderBook],
    polarity: str,
) -> list[tuple[str, Leg, Leg]]:
    """Returns both trade directions for a pair as (label, kalshi_leg, pm_leg).

    polarity "same" means Kalshi YES pays when PM YES pays; "inverted" means Kalshi YES
    pays when PM NO pays.
    """
    (km, kb), (pm_m, pb) = kalshi, pm
    if polarity == "same":
        return [
            ("K-YES + PM-NO", Leg(km, kb, Side.YES), Leg(pm_m, pb, Side.NO)),
            ("K-NO + PM-YES", Leg(km, kb, Side.NO), Leg(pm_m, pb, Side.YES)),
        ]
    if polarity == "inverted":
        return [
            ("K-YES + PM-YES", Leg(km, kb, Side.YES), Leg(pm_m, pb, Side.YES)),
            ("K-NO + PM-NO", Leg(km, kb, Side.NO), Leg(pm_m, pb, Side.NO)),
        ]
    raise ValueError(f"polarity must be 'same' or 'inverted', got {polarity!r}")


def best_edge(
    kalshi: tuple[Market, OrderBook],
    pm: tuple[Market, OrderBook],
    polarity: str,
    fees: FeeModel,
    **kwargs,
) -> Edge:
    """Returns the better of the two directions, by net dollars then top-of-book marginal edge."""
    days = days_until(kalshi[0], pm[0])
    edges = [
        price_pair(ka, pa, fees, label=label, days_to_settle=days, **kwargs)
        for label, ka, pa in pair_legs(kalshi, pm, polarity)
    ]
    return max(edges, key=lambda e: (e.net, e.top_marginal if e.top_marginal is not None else -ONE))
