from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal

from moneymaker.models import Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import Action, OrderAck, OrderRequest, TimeInForce

ONE_CONTRACT = Decimal(1)
TICK = Decimal("0.01")
PROBE_MARGIN = Decimal("0.03")


@dataclass(frozen=True)
class ProbeResult:
    """Where a PM short-intent probe order rested, and what that says about its price terms."""

    sent: Decimal
    yes_terms_level: Decimal
    no_terms_level: Decimal
    grew_at_yes_terms: Decimal
    grew_at_no_terms: Decimal
    verdict: str


def own_ask(book: OrderBook, side: Side) -> Decimal | None:
    """Returns the best price to buy side now, or None when nothing is offered."""
    if side is Side.YES:
        ask = book.best_ask()
        return ask[0] if ask else None
    bid = book.best_bid()
    return 1 - bid[0] if bid else None


def is_marketable(book: OrderBook, side: Side, price: Decimal) -> bool:
    """Returns True when buying side at price would trade against the current book."""
    ask = own_ask(book, side)
    return ask is not None and price >= ask


def probe_price(best_yes_bid: Decimal | None) -> Decimal | None:
    """Returns a price that rests unfilled whether PM reads it in YES or NO terms.

    As YES terms a short-intent order at v sells YES at v, which is safe above the best YES bid
    b; as NO terms it buys NO at v, which is safe below the best NO ask 1 - b. The price sits a
    third of the way into (b, 1 - b), at least PROBE_MARGIN from both ends and from 0.50 so the
    two readings rest at distinguishable levels. Returns None when the book leaves no room.
    """
    b = best_yes_bid or Decimal(0)
    lo, hi = b + PROBE_MARGIN, 1 - b - PROBE_MARGIN
    v = (b + (1 - 2 * b) / 3).quantize(TICK, rounding=ROUND_FLOOR)
    v = max(v, lo.quantize(TICK, rounding=ROUND_FLOOR) + TICK)
    if not lo < v < hi or abs(v - Decimal("0.5")) < PROBE_MARGIN:
        return None
    return v


def ask_size(book: OrderBook, yes_price: Decimal) -> Decimal:
    """Returns the YES ask size resting at yes_price."""
    return book.yes_asks.get(yes_price, Decimal(0))


def probe_verdict(before: OrderBook, after: OrderBook, sent: Decimal) -> ProbeResult:
    """Compares YES asks before and after a 1-contract short-intent probe sent at price sent.

    Read as YES terms it rests as a YES ask at sent; read as NO terms it is a NO bid at sent,
    which is a YES ask at 1 - sent.
    """
    yes_lvl, no_lvl = sent, 1 - sent
    grew_yes = ask_size(after, yes_lvl) - ask_size(before, yes_lvl)
    grew_no = ask_size(after, no_lvl) - ask_size(before, no_lvl)
    if grew_yes >= ONE_CONTRACT and grew_no < ONE_CONTRACT:
        verdict = "yes_terms"
    elif grew_no >= ONE_CONTRACT and grew_yes < ONE_CONTRACT:
        verdict = "no_terms"
    else:
        verdict = "inconclusive"
    return ProbeResult(sent, yes_lvl, no_lvl, grew_yes, grew_no, verdict)


def implied_fee_rate(ack: OrderAck) -> Decimal | None:
    """Returns fee / (contracts x p x (1 - p)) for a fill, the coefficient the venue charged."""
    if not ack.filled or ack.fee is None or ack.avg_price is None:
        return None
    base = ack.filled * ack.avg_price * (1 - ack.avg_price)
    return ack.fee / base if base else None


def one_contract(venue: Venue, market_id: str, side: Side, price: Decimal,
                 tif: TimeInForce) -> OrderRequest:
    """Returns a 1-contract buy, the only size the venue checks place."""
    return OrderRequest(venue, market_id, side, Action.BUY, ONE_CONTRACT, price, tif)


async def settle(seconds: float) -> None:
    """Waits for the venue to reflect an order in its book and order state."""
    await asyncio.sleep(seconds)


@dataclass(frozen=True)
class LatencySample:
    """One timed request: local round trip, and its split around the venue's own timestamp.

    to_exchange_ms is the venue timestamp minus the local send time and from_exchange_ms the
    local receive time minus the venue timestamp; both include the clock offset between this
    machine and the venue.
    """

    kind: str
    rtt_ms: float
    to_exchange_ms: float | None = None
    from_exchange_ms: float | None = None


async def timed(kind: str, call, exchange_ts=None):
    """Awaits call() and returns (result, LatencySample).

    exchange_ts, when given, maps the result to the venue's timestamp for the request.
    """
    import time
    from datetime import UTC, datetime

    sent = datetime.now(UTC)
    t0 = time.perf_counter()
    result = await call()
    rtt = (time.perf_counter() - t0) * 1000
    received = datetime.now(UTC)
    ts = exchange_ts(result) if exchange_ts else None
    if ts is None:
        return result, LatencySample(kind, rtt)
    return result, LatencySample(kind, rtt, (ts - sent).total_seconds() * 1000,
                                 (received - ts).total_seconds() * 1000)


def latency_report(samples: list[LatencySample]) -> list[str]:
    """Returns one line per request kind with min / median / max round trip and the split."""
    import statistics

    lines = []
    for kind in dict.fromkeys(s.kind for s in samples):
        rows = [s for s in samples if s.kind == kind]
        rtts = [s.rtt_ms for s in rows]
        line = (f"  {kind:<12} n={len(rows):<3} round trip ms: min {min(rtts):7.1f}  median "
                f"{statistics.median(rtts):7.1f}  max {max(rtts):7.1f}")
        tos = [s.to_exchange_ms for s in rows if s.to_exchange_ms is not None]
        backs = [s.from_exchange_ms for s in rows if s.from_exchange_ms is not None]
        if tos:
            line += (f"  |  to exchange {statistics.median(tos):6.1f}, back "
                     f"{statistics.median(backs):6.1f} (medians, include clock offset)")
        lines.append(line)
    return lines


KALSHI_RATE = Decimal("0.07")
PM_API_THETA = Decimal("0.0695")
PM_APP_TIER1_THETA = Decimal("0.11")
MAX_FEE_CHECK_CONTRACTS = Decimal(10)


def fee_candidates(
    venue: Venue, price: Decimal, contracts: Decimal, *, kalshi_multiplier: Decimal = Decimal(1),
    pm_market_theta: Decimal | None = None,
) -> dict[str, Decimal]:
    """Returns the fee each documented rule would charge for one order, keyed by rule name.

    Kalshi: 0.07 x series multiplier x C x p(1 - p), rounded up to $0.0001 for direct members
    or to the cent otherwise. PM US: theta x C x p(1 - p) with banker's rounding to the cent,
    for the API rate, the app tier-1 rate and the market's own feeCoefficient.
    """
    from decimal import ROUND_CEILING, ROUND_HALF_EVEN

    base = contracts * price * (1 - price)
    if venue is Venue.KALSHI:
        exact = KALSHI_RATE * kalshi_multiplier * base
        return {
            f"0.07 x {kalshi_multiplier} to 0.01c": exact.quantize(Decimal("0.0001"),
                                                                     rounding=ROUND_CEILING),
            f"0.07 x {kalshi_multiplier} to the cent": exact.quantize(Decimal("0.01"),
                                                                        rounding=ROUND_CEILING),
        }
    thetas = {"API 0.0695": PM_API_THETA, "app tier 1 0.11": PM_APP_TIER1_THETA}
    if pm_market_theta is not None:
        thetas[f"market feeCoefficient {pm_market_theta}"] = pm_market_theta
    return {name: (t * base).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
            for name, t in thetas.items()}


def matching_rules(candidates: dict[str, Decimal], charged: Decimal) -> list[str]:
    """Returns the rules whose predicted fee equals the fee charged."""
    return [name for name, fee in candidates.items() if fee == charged]
