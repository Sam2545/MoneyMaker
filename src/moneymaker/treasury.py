from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_FLOOR, Decimal

from moneymaker.edge import Edge
from moneymaker.fees import FeeModel
from moneymaker.models import Market, Venue

ZERO = Decimal(0)
ONE = Decimal(1)
CENT = Decimal("0.01")
VENUES = (Venue.KALSHI, Venue.POLYMARKET_US)


@dataclass(frozen=True)
class TreasuryConfig:
    """Sizing buffers, risk caps and rebalance-alert settings.

    buffer_frac is the share of each venue's equity new trades never spend. A venue is flagged
    for a transfer when its equity share falls below alert_ratio times its target share; the
    target is an exponential average of each venue's share of trade spending over roughly
    target_window trades, clamped to [min_target, 1 - min_target].
    """

    buffer_frac: Decimal = Decimal("0.10")
    max_pair_notional: Decimal = Decimal(50)
    max_venue_notional: Decimal = Decimal(500)
    alert_ratio: Decimal = Decimal("0.6")
    target_window: int = 50
    min_target: Decimal = Decimal("0.2")


@dataclass(frozen=True)
class LegCost:
    """Cash one leg needs per contract on its venue, price plus fee."""

    venue: Venue
    per_contract: Decimal


@dataclass(frozen=True)
class Sizing:
    """How many contracts a trade may take and which limit set that number."""

    contracts: Decimal
    binding: str
    caps: dict[str, Decimal]
    spend: dict[Venue, Decimal]


@dataclass(frozen=True)
class RebalanceAlert:
    """A venue whose equity share is far enough below target to warrant a manual transfer."""

    venue: Venue
    share: Decimal
    target: Decimal
    amount: Decimal


@dataclass
class Reservation:
    """Cash held for an order this process sent that the venue balance may not reflect yet."""

    key: str
    venue: Venue
    amount: Decimal
    created_at: datetime
    unknown: bool = False


@dataclass
class VenueState:
    """The last balance snapshot of one venue."""

    spendable: Decimal = ZERO
    positions_value: Decimal = ZERO
    exposure: Decimal = ZERO
    snapshot_started_at: datetime | None = None


def leg_costs(edge: Edge, fees: FeeModel, market_a: Market, market_b: Market) -> list[LegCost]:
    """Returns each leg's average cash per contract for edge, including its unrounded fee."""
    out = []
    for market, fills in ((market_a, edge.fills_a), (market_b, edge.fills_b)):
        contracts = sum((c for _, c in fills), ZERO)
        if not contracts:
            out.append(LegCost(market.venue, ZERO))
            continue
        cost = sum((p * c for p, c in fills), ZERO)
        fee = sum((fees.unrounded(market, p, c) for p, c in fills), ZERO)
        out.append(LegCost(market.venue, (cost + fee) / contracts))
    return out


def floor_contracts(x: Decimal) -> Decimal:
    """Returns x rounded down to whole contracts, never below zero."""
    return max(ZERO, x.quantize(ONE, rounding=ROUND_FLOOR))


@dataclass
class Treasury:
    """Tracks spendable cash per venue and sizes trades so neither venue is overdrawn."""

    config: TreasuryConfig = field(default_factory=TreasuryConfig)
    venues: dict[Venue, VenueState] = field(
        default_factory=lambda: {v: VenueState() for v in VENUES}
    )
    reservations: dict[str, Reservation] = field(default_factory=dict)
    spend_share: dict[Venue, Decimal] = field(
        default_factory=lambda: {v: Decimal("0.5") for v in VENUES}
    )

    def snapshot(
        self, venue: Venue, *, spendable: Decimal, positions_value: Decimal, exposure: Decimal,
        started_at: datetime,
    ) -> None:
        """Records a balance read that began at started_at.

        Reservations created before started_at are covered by that read and dropped, except
        those whose order outcome is still unknown.
        """
        self.venues[venue] = VenueState(spendable, positions_value, exposure, started_at)
        for key, r in list(self.reservations.items()):
            if r.venue is venue and not r.unknown and r.created_at < started_at:
                del self.reservations[key]

    def reserve(self, key: str, venue: Venue, amount: Decimal, now: datetime) -> None:
        """Holds amount on venue for an order about to be sent."""
        self.reservations[key] = Reservation(key, venue, amount, now)

    def mark_unknown(self, key: str) -> None:
        """Keeps a reservation through balance reads until its order outcome is resolved."""
        if key in self.reservations:
            self.reservations[key].unknown = True

    def release(self, key: str) -> None:
        """Drops a reservation whose order was rejected or whose outcome has been resolved."""
        self.reservations.pop(key, None)

    def reserved(self, venue: Venue) -> Decimal:
        """Returns the cash held by this process's reservations on venue."""
        return sum((r.amount for r in self.reservations.values() if r.venue is venue), ZERO)

    def equity(self, venue: Venue) -> Decimal:
        """Returns spendable cash plus positions marked at the bid.

        Reserved cash is still inside spendable until a balance read reflects the order.
        """
        s = self.venues[venue]
        return s.spendable + s.positions_value

    def free(self, venue: Venue) -> Decimal:
        """Returns cash new trades may spend: spendable minus reservations minus the buffer."""
        buffer = self.config.buffer_frac * self.equity(venue)
        return self.venues[venue].spendable - self.reserved(venue) - buffer

    def size(self, depth: Decimal, legs: Iterable[LegCost]) -> Sizing:
        """Returns the largest whole-contract size every limit allows for a two-leg trade.

        Caps are book depth, each venue's free cash after one cent of per-order fee rounding,
        the per-pair notional limit and each venue's remaining notional limit. binding names the
        smallest cap.
        """
        legs = list(legs)
        cfg = self.config
        caps: dict[str, Decimal] = {"depth": floor_contracts(depth)}
        pair_cost = sum((leg.per_contract for leg in legs), ZERO)
        if pair_cost > 0:
            caps["pair_limit"] = floor_contracts(cfg.max_pair_notional / pair_cost)
        for leg in legs:
            if leg.per_contract <= 0:
                continue
            name = leg.venue.value
            caps[f"cash_{name}"] = floor_contracts((self.free(leg.venue) - CENT) / leg.per_contract)
            room = cfg.max_venue_notional - self.venues[leg.venue].exposure - self.reserved(
                leg.venue
            )
            caps[f"venue_limit_{name}"] = floor_contracts(room / leg.per_contract)
        binding = min(caps, key=lambda k: (caps[k], k != "depth"))
        contracts = caps[binding]
        spend = {leg.venue: leg.per_contract * contracts for leg in legs}
        return Sizing(contracts, binding, caps, spend)

    def record_spend(self, spend: Mapping[Venue, Decimal]) -> None:
        """Folds one executed trade's cash per venue into the target spending shares."""
        total = sum(spend.values(), ZERO)
        if total <= 0:
            return
        alpha = Decimal(2) / Decimal(self.config.target_window + 1)
        for v in VENUES:
            observed = spend.get(v, ZERO) / total
            self.spend_share[v] = (1 - alpha) * self.spend_share[v] + alpha * observed

    def target(self, venue: Venue) -> Decimal:
        """Returns the venue's target equity share, its clamped average spending share."""
        lo = self.config.min_target
        return min(max(self.spend_share[venue], lo), 1 - lo)

    def shares(self) -> dict[Venue, Decimal]:
        """Returns each venue's share of total equity, or the targets when there is none."""
        total = sum((self.equity(v) for v in VENUES), ZERO)
        if total <= 0:
            return {v: self.target(v) for v in VENUES}
        return {v: self.equity(v) / total for v in VENUES}

    def alerts(self) -> list[RebalanceAlert]:
        """Returns venues whose equity share is below alert_ratio times target.

        amount is the transfer into the venue that would bring it to its target share.
        """
        total = sum((self.equity(v) for v in VENUES), ZERO)
        if total <= 0:
            return []
        out = []
        for v, share in self.shares().items():
            target = self.target(v)
            if share < self.config.alert_ratio * target:
                amount = (target * total - self.equity(v)).quantize(CENT)
                out.append(RebalanceAlert(v, share, target, amount))
        return out
