from decimal import Decimal as D

import pytest

from moneymaker.models import Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import OrderAck
from moneymaker.venue_checks import (
    implied_fee_rate,
    is_marketable,
    probe_price,
    probe_verdict,
)


def book(bids, asks) -> OrderBook:
    """Returns a synced PM book from (price, size) YES bids and asks."""
    b = OrderBook(Venue.POLYMARKET_US, "m")
    b.replace([(D(p), D(s)) for p, s in bids], [(D(p), D(s)) for p, s in asks])
    return b


@pytest.mark.parametrize("bid", [None, "0.05", "0.20", "0.35"])
def test_probe_price_rests_under_either_reading(bid):
    """The probe price should sit above the YES bid and below the NO ask, away from 0.50."""
    v = probe_price(None if bid is None else D(bid))
    b = D(bid or 0)
    assert v is not None
    assert b < v < 1 - b
    assert v - b >= D("0.03") and (1 - b) - v >= D("0.03")
    assert abs(v - D("0.5")) >= D("0.03")


@pytest.mark.parametrize("bid", ["0.45", "0.50", "0.70"])
def test_probe_refuses_books_without_a_safe_price(bid):
    """When the YES bid leaves no safe gap, there should be no probe price."""
    assert probe_price(D(bid)) is None


def test_verdict_reads_which_level_grew():
    """The level that gained a contract should decide YES vs NO terms."""
    before = book([("0.20", 10)], [("0.40", 5), ("0.60", 5)])
    yes = book([("0.20", 10)], [("0.40", 6), ("0.60", 5)])
    no = book([("0.20", 10)], [("0.40", 5), ("0.60", 6)])
    assert probe_verdict(before, yes, D("0.40")).verdict == "yes_terms"
    assert probe_verdict(before, no, D("0.40")).verdict == "no_terms"
    assert probe_verdict(before, before, D("0.40")).verdict == "inconclusive"


def test_marketable_checks_own_side_ask():
    """A YES buy at the YES ask, or a NO buy at 1 - YES bid, should count as marketable."""
    b = book([("0.30", 10)], [("0.35", 10)])
    assert is_marketable(b, Side.YES, D("0.35")) and not is_marketable(b, Side.YES, D("0.34"))
    assert is_marketable(b, Side.NO, D("0.70")) and not is_marketable(b, Side.NO, D("0.69"))


def test_implied_fee_rate_from_a_fill():
    """The real 26.08 @ 0.345 fill with a $0.65 fee should imply a coefficient near 0.110."""
    ack = OrderAck(Venue.POLYMARKET_US, "o", None, "filled", D("26.08"), D(0), D("0.345"),
                   D("0.65"), None)
    assert D("0.1095") < implied_fee_rate(ack) < D("0.1112")


async def test_timed_splits_round_trip_around_the_exchange_time():
    """A timed call should report its round trip and, with a venue time, both halves."""
    from datetime import UTC, datetime, timedelta

    from moneymaker.venue_checks import latency_report, timed

    stamp = {}

    async def call():
        stamp["t"] = datetime.now(UTC) + timedelta(milliseconds=5)
        return "ok"

    result, s = await timed("order", call, lambda _r: stamp["t"])
    assert result == "ok" and s.rtt_ms >= 0
    assert s.to_exchange_ms is not None and s.from_exchange_ms is not None
    _, plain = await timed("read warm", call)
    assert plain.to_exchange_ms is None
    lines = latency_report([s, plain, plain])
    assert lines[0].lstrip().startswith("order") and "to exchange" in lines[0]
    assert "n=2" in lines[1]
