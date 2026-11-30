from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any

from moneymaker.models import Side, Venue


@dataclass(frozen=True)
class Balance:
    """Cash on one venue in dollars: what can be spent now and the account's total value."""

    venue: Venue
    spendable: Decimal
    portfolio_value: Decimal | None
    updated_at: datetime | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)


@dataclass(frozen=True)
class Position:
    """Net holding in one market: positive contracts are YES, negative are NO."""

    venue: Venue
    market_id: str
    contracts: Decimal
    exposure: Decimal
    realized_pnl: Decimal
    fees_paid: Decimal
    updated_at: datetime | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def side(self) -> Side | None:
        """Returns the side held, or None when flat."""
        if self.contracts > 0:
            return Side.YES
        if self.contracts < 0:
            return Side.NO
        return None


@dataclass(frozen=True)
class Order:
    """One order with its YES-terms limit price and fill progress."""

    venue: Venue
    order_id: str
    client_order_id: str | None
    market_id: str
    side: Side
    status: str
    yes_price: Decimal
    initial: Decimal
    filled: Decimal
    remaining: Decimal
    fees: Decimal
    created_at: datetime | None
    buy: bool = True
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def price(self) -> Decimal:
        """Returns the price per contract on the order's own side."""
        return self.yes_price if self.side is Side.YES else 1 - self.yes_price

    @property
    def reserved(self) -> Decimal:
        """Returns the cash a resting buy holds for its unfilled contracts, before fees."""
        if self.status != "resting" or not self.buy:
            return Decimal(0)
        return self.remaining * self.price


@dataclass(frozen=True)
class Fill:
    """One execution of an order; venues that omit order id, side or fee leave them None."""

    venue: Venue
    fill_id: str
    order_id: str | None
    market_id: str
    side: Side | None
    contracts: Decimal
    yes_price: Decimal
    is_taker: bool
    fee: Decimal | None
    created_at: datetime | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def price(self) -> Decimal:
        """Returns the price per contract on the fill's own side, or the YES price without one."""
        return 1 - self.yes_price if self.side is Side.NO else self.yes_price


@dataclass(frozen=True)
class Settlement:
    """Payout for one settled market."""

    venue: Venue
    market_id: str
    result: str
    yes_contracts: Decimal
    no_contracts: Decimal
    payout: Decimal
    fees: Decimal
    settled_at: datetime | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
