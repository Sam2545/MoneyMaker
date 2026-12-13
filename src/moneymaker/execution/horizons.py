from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal

from moneymaker.models import Market, Venue

ZERO = Decimal(0)


@dataclass(frozen=True)
class Horizon:
    """A class of trades by how long their capital stays locked, with its budget and caps.

    budget is per venue. A market may take at most max_trades trades and max_notional of
    pair cost in this class, at least cooldown_s apart.
    """

    name: str
    max_left: timedelta | None
    budget: Decimal
    max_trades: int
    max_notional: Decimal
    cooldown_s: float = 60.0

    @property
    def tradable(self) -> bool:
        """Returns True when this class may trade at all."""
        return self.budget > 0


DEFAULT_HORIZONS = (
    Horizon("15min", timedelta(minutes=30), Decimal(50), 5, Decimal(50), 30.0),
    Horizon("hourly", timedelta(hours=2), Decimal(35), 2, Decimal(20)),
    Horizon("daily", timedelta(hours=36), Decimal(25), 3, Decimal(30)),
    Horizon("weekly", timedelta(days=8), Decimal(15), 3, Decimal(30)),
    Horizon("long", None, ZERO, 0, ZERO),
)


def settles_at(kalshi: Market, pm: Market) -> datetime | None:
    """Returns when the pair's capital comes back: the earlier of the two close times.

    Both legs settle on the same event, and one venue's listed close can trail the other's.
    """
    times = [t for t in (kalshi.close_time, pm.close_time) if t is not None]
    return min(times) if times else None


def classify(left: timedelta | None, horizons: tuple[Horizon, ...] = DEFAULT_HORIZONS) -> Horizon:
    """Returns the first class whose limit covers the time left; unknown counts as long."""
    for h in horizons:
        if h.max_left is None or (left is not None and left <= h.max_left):
            return h
    return horizons[-1]


@dataclass
class OpenTrade:
    """Capital one trade locks on each venue until its markets settle."""

    horizon: str
    market: tuple[str, str]
    spend: dict[Venue, Decimal]
    settles: datetime | None


@dataclass
class HorizonBudgets:
    """Per-venue budgets by horizon and per-market trade caps for the auto-trader.

    Open trades count against their horizon until their settle time passes.
    """

    horizons: tuple[Horizon, ...] = DEFAULT_HORIZONS
    open: list[OpenTrade] = field(default_factory=list)
    per_market: dict[tuple[str, str], list[tuple[datetime, Decimal]]] = field(
        default_factory=dict)

    @property
    def total_budget(self) -> Decimal:
        """Returns the sum of all budgets, the most one venue can have open."""
        return sum((h.budget for h in self.horizons), ZERO)

    def release(self, now: datetime) -> None:
        """Drops trades whose markets have settled."""
        self.open = [t for t in self.open if t.settles is None or t.settles > now]

    def used(self, venue: Venue, horizon: str) -> Decimal:
        """Returns capital open on venue in horizon."""
        return sum((t.spend.get(venue, ZERO) for t in self.open if t.horizon == horizon), ZERO)

    def max_contracts(
        self, horizon: Horizon, market: tuple[str, str], cost: dict[Venue, Decimal],
        now: datetime,
    ) -> tuple[Decimal, str | None]:
        """Returns how many contracts the horizon and market caps allow, and why when zero.

        cost is cash per contract on each venue, price plus fee.
        """
        if not horizon.tradable:
            return ZERO, f"{horizon.name} trades are not taken"
        history = self.per_market.get(market, [])
        if len(history) >= horizon.max_trades:
            return ZERO, (f"market already traded {len(history)} times "
                          f"(cap {horizon.max_trades} for {horizon.name})")
        if history and (now - history[-1][0]).total_seconds() < horizon.cooldown_s:
            return ZERO, f"market traded less than {horizon.cooldown_s:g} s ago"
        pair_cost = sum(cost.values(), ZERO)
        market_room = horizon.max_notional - sum((n for _, n in history), ZERO)
        caps = [market_room / pair_cost] if pair_cost > 0 else []
        for venue, per in cost.items():
            if per > 0:
                caps.append((horizon.budget - self.used(venue, horizon.name)) / per)
        allowed = max(ZERO, min(caps)).to_integral_value(rounding="ROUND_FLOOR") if caps else ZERO
        if allowed < 1:
            which = ("market cap" if caps and caps[0] == min(caps) else
                     f"{horizon.name} budget")
            return ZERO, f"{which} is full"
        return allowed, None

    def record(self, horizon: Horizon, market: tuple[str, str], spend: dict[Venue, Decimal],
               settles: datetime | None, now: datetime) -> None:
        """Counts an executed trade against its horizon budget and its market's caps."""
        self.open.append(OpenTrade(horizon.name, market, spend, settles))
        self.per_market.setdefault(market, []).append((now, sum(spend.values(), ZERO)))
