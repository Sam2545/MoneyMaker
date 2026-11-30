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
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def price(self) -> Decimal:
        """Returns the price paid per contract on the order's own side."""
        return self.yes_price if self.side is Side.YES else 1 - self.yes_price

    @property
    def reserved(self) -> Decimal:
        """Returns the cash a resting order holds for its unfilled contracts, before fees."""
        return self.remaining * self.price if self.status == "resting" else Decimal(0)


@dataclass(frozen=True)
class Fill:
    """One execution of an order."""

    venue: Venue
    fill_id: str
    order_id: str
    market_id: str
    side: Side
    contracts: Decimal
    yes_price: Decimal
    is_taker: bool
    fee: Decimal
    created_at: datetime | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def price(self) -> Decimal:
        """Returns the price per contract on the fill's own side."""
        return self.yes_price if self.side is Side.YES else 1 - self.yes_price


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
