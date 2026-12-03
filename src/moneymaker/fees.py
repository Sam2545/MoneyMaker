from __future__ import annotations

from collections.abc import Iterable
from decimal import ROUND_CEILING, ROUND_HALF_EVEN, Decimal

from moneymaker.models import Market, Venue

CENT = Decimal("0.01")
KALSHI_TAKER_RATE = Decimal("0.07")
PM_US_DEFAULT_THETA = Decimal("0.0695")


def series_ticker(kalshi_ticker: str) -> str:
    """Returns the series prefix of a Kalshi ticker, e.g. KXBTCY for KXBTCY-27JAN0100-B22500."""
    return kalshi_ticker.split("-", 1)[0]


class FeeModel:
    """Computes taker fees per order for each venue.

    Kalshi: 0.07 x series multiplier x C x p x (1 - p), rounded up to kalshi_quantum (default
    the cent; direct members are charged to $0.0001). Polymarket US: theta x C x p x (1 - p),
    banker's-rounded to the cent, with theta from pm_theta when set, otherwise the market's
    feeCoefficient. The defaults are the higher of the documented possibilities until the
    fee-check command shows which one the account is charged.
    """

    def __init__(self, kalshi_multipliers: dict[str, Decimal] | None = None, *,
                 pm_theta: Decimal | None = None, kalshi_quantum: Decimal = CENT) -> None:
        """Stores per-series Kalshi multipliers (unknown series use 1) and the fee settings."""
        self.kalshi_multipliers = kalshi_multipliers or {}
        self.pm_theta = pm_theta
        self.kalshi_quantum = kalshi_quantum

    def rate(self, market: Market) -> Decimal:
        """Returns the fee coefficient applied to C x p x (1 - p) for market."""
        if market.venue is Venue.KALSHI:
            mult = self.kalshi_multipliers.get(series_ticker(market.venue_market_id), Decimal(1))
            return KALSHI_TAKER_RATE * mult
        if self.pm_theta is not None:
            return self.pm_theta
        return market.fee_coefficient if market.fee_coefficient is not None else PM_US_DEFAULT_THETA

    def unrounded(self, market: Market, price: Decimal, contracts: Decimal) -> Decimal:
        """Returns the exact fee for contracts at price before per-order rounding."""
        return self.rate(market) * contracts * price * (1 - price)

    def order_fee(self, market: Market, fills: Iterable[tuple[Decimal, Decimal]]) -> Decimal:
        """Returns the rounded fee for one order filled as (price, contracts) pieces."""
        exact = sum((self.unrounded(market, p, c) for p, c in fills), Decimal(0))
        if market.venue is Venue.KALSHI:
            return exact.quantize(self.kalshi_quantum, rounding=ROUND_CEILING)
        return exact.quantize(CENT, rounding=ROUND_HALF_EVEN)


def fee_model(kalshi_multipliers: dict[str, Decimal] | None = None) -> FeeModel:
    """Returns a FeeModel with the PM_FEE_THETA and KALSHI_FEE_QUANTUM settings applied."""
    from moneymaker.config import get_settings

    s = get_settings()
    return FeeModel(kalshi_multipliers, pm_theta=s.pm_fee_theta,
                    kalshi_quantum=s.kalshi_fee_quantum)
