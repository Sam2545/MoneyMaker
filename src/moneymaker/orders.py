from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from moneymaker.models import Side, Venue


class Action(StrEnum):
    BUY = "buy"
    SELL = "sell"


class TimeInForce(StrEnum):
    IOC = "ioc"
    FOK = "fok"
    GTC = "gtc"


class OrderNotSent(Exception):
    """Raised when an order never reached the venue: trading is off, a guard refused it, or the
    connection could not be opened."""


class OrderRejected(Exception):
    """Raised when the venue answered that it did not accept the order."""

    def __init__(self, message: str, *, status: int | None = None, body: Any = None) -> None:
        """Stores the HTTP status and response body alongside the message."""
        super().__init__(message)
        self.status = status
        self.body = body


class OrderUnknown(Exception):
    """Raised when an order may have reached the venue but no definitive answer came back.

    order_id is set when the venue returned one before the outcome was known.
    """

    def __init__(self, message: str, *, order_id: str | None = None) -> None:
        """Stores the venue order id, if any."""
        super().__init__(message)
        self.order_id = order_id


@dataclass(frozen=True)
class OrderRequest:
    """A limit order for contracts on side, priced per contract on that side (not YES terms)."""

    venue: Venue
    market_id: str
    side: Side
    action: Action
    contracts: Decimal
    price: Decimal
    tif: TimeInForce
    client_order_id: str = field(default_factory=lambda: new_client_order_id())

    def __post_init__(self) -> None:
        """Rejects non-positive sizes and prices outside (0, 1)."""
        if self.contracts <= 0:
            raise ValueError("contracts must be positive")
        if not 0 < self.price < 1:
            raise ValueError("price must be between 0 and 1")

    @property
    def yes_price(self) -> Decimal:
        """Returns the order's price expressed in YES terms."""
        return self.price if self.side is Side.YES else 1 - self.price

    @property
    def notional(self) -> Decimal:
        """Returns contracts times price, before fees."""
        return self.contracts * self.price


@dataclass(frozen=True)
class OrderAck:
    """A venue's answer to an order: how much filled at what own-side price and fee.

    status is filled, partial (IOC/FOK remainder canceled), resting, canceled (nothing filled)
    or accepted (sent without waiting for an execution report).
    """

    venue: Venue
    order_id: str
    client_order_id: str | None
    status: str
    filled: Decimal | None
    remaining: Decimal | None
    avg_price: Decimal | None
    fee: Decimal | None
    exchange_ts: datetime | None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    note: str = field(default="", compare=False)


def new_client_order_id() -> str:
    """Returns a unique client order id within Kalshi's 64-character limit."""
    return f"mm-{uuid.uuid4().hex[:24]}"


def ack_status(tif: TimeInForce, requested: Decimal, filled: Decimal, remaining: Decimal) -> str:
    """Returns the OrderAck status from requested, filled and still-resting contracts.

    IOC and FOK orders never rest, so they are filled, partial or canceled by fill alone.
    """
    if filled >= requested:
        return "filled"
    if tif is TimeInForce.GTC and remaining > 0:
        return "resting"
    return "partial" if filled > 0 else "canceled"


def require_live(live_trading: bool, venue: Venue) -> None:
    """Raises OrderNotSent unless live trading is switched on."""
    if not live_trading:
        raise OrderNotSent(f"{venue.value}: LIVE_TRADING is off; no order was sent")
