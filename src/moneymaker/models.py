from __future__ import annotations

from datetime import datetime
from decimal import ROUND_FLOOR, Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field


class Venue(StrEnum):
    KALSHI = "kalshi"
    POLYMARKET_US = "polymarket_us"


class MarketStatus(StrEnum):
    OPEN = "open"
    CLOSED = "closed"
    SETTLED = "settled"
    UNKNOWN = "unknown"


class Side(StrEnum):
    YES = "yes"
    NO = "no"


class Market(BaseModel):
    """A binary market normalized across venues. Prices are dollars in [0, 1]."""

    model_config = ConfigDict(frozen=True)

    venue: Venue
    venue_market_id: str
    event_id: str | None = None
    title: str
    yes_label: str | None = None
    no_label: str | None = None
    rules: str = ""
    close_time: datetime | None = None
    expiration_time: datetime | None = None
    status: MarketStatus = MarketStatus.UNKNOWN
    tick_size: Decimal = Decimal("0.01")
    # Kalshi's price_ranges as (start, end, step) on the YES price: 15-minute crypto markets
    # allow 0.1-cent steps below 10 cents and above 90 cents but only whole cents in between.
    price_ranges: tuple[tuple[Decimal, Decimal, Decimal], ...] = ()
    fee_coefficient: Decimal | None = None
    exchange_index: int | None = None
    url: str | None = None
    raw: dict = Field(default_factory=dict, repr=False, exclude=True)

    @property
    def key(self) -> str:
        """Returns a globally unique id of the form venue:venue_market_id."""
        return f"{self.venue}:{self.venue_market_id}"

    def tick_at(self, price: Decimal, side: Side = Side.YES) -> Decimal:
        """Returns the price step allowed at an own-side price of side.

        Ranges are on the YES price (1 minus a NO price). Without ranges the market's
        tick_size applies, except that a Kalshi market is held to whole cents, valid in every
        Kalshi price structure (a market stored before ranges were kept may list a finer
        tick that only holds near 0 and 1).
        """
        yes = price if side is Side.YES else 1 - price
        for start, end, step in self.price_ranges:
            if start <= yes < end or yes == end == 1:
                return step
        tick = self.tick_size or Decimal("0.01")
        if self.venue is Venue.KALSHI:
            return max(tick, Decimal("0.01"))
        return tick

    def min_tick(self) -> Decimal:
        """Returns the smallest step allowed anywhere in the market."""
        if self.price_ranges:
            return min(step for _, _, step in self.price_ranges)
        return self.tick_at(Decimal("0.5"))

    def floor_price(self, price: Decimal, side: Side = Side.YES) -> Decimal:
        """Rounds an own-side price down to a price the market accepts at that level."""
        step = self.tick_at(price, side)
        return (price / step).to_integral_value(rounding=ROUND_FLOOR) * step


class PriceLevel(BaseModel):
    model_config = ConfigDict(frozen=True)

    price: Decimal
    size: Decimal


class BookSnapshot(BaseModel):
    """Point-in-time YES-perspective book: bids and asks for the YES contract."""

    model_config = ConfigDict(frozen=True)

    venue: Venue
    venue_market_id: str
    yes_bids: tuple[PriceLevel, ...]
    yes_asks: tuple[PriceLevel, ...]
    exchange_ts: datetime | None = None
    received_ts: datetime
    seq: int | None = None
