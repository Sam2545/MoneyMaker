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
