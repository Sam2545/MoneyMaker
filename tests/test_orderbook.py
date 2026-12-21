import random
from decimal import Decimal as D

import pytest

from moneymaker.models import Side, Venue
from moneymaker.orderbook import OrderBook, SequenceGap


def make_book() -> OrderBook:
    """Returns a two-level-per-side book at seq 1 for the tests below."""
    book = OrderBook(Venue.KALSHI, "TEST")
    book.replace(
        yes_bids=[(D("0.40"), D(100)), (D("0.38"), D(50))],
        yes_asks=[(D("0.43"), D(30)), (D("0.45"), D(200))],
        seq=1,
    )
    return book


def test_best_levels():
    """When the book has bids and asks, it should report the best of each and not be crossed."""
    book = make_book()
    assert book.best_bid() == (D("0.40"), D(100))
    assert book.best_ask() == (D("0.43"), D(30))
    assert not book.is_crossed()


def test_walk_yes_across_levels():
    """When buying YES past the best ask's size, it should fill across levels."""
    fill = make_book().walk(Side.YES, D(50))
    assert fill.size == D(50)
    assert fill.cost == D(30) * D("0.43") + D(20) * D("0.45")
    assert fill.worst_price == D("0.45")


def test_walk_no_uses_inverted_bids():
    """When buying NO, it should fill against YES bids at 1 - bid price."""
    fill = make_book().walk(Side.NO, D(120))
    assert fill.size == D(120)
    assert fill.cost == D(100) * D("0.60") + D(20) * D("0.62")


def test_walk_respects_limit_and_depth():
    """When a limit price or the book's depth is reached, it should stop filling there."""
    book = make_book()
    assert book.walk(Side.YES, D(100), limit=D("0.44")).size == D(30)
    assert book.walk(Side.YES, D(1000)).size == D(230)


def test_delta_and_removal():
    """When a delta empties a level or sets a new one, it should update the best prices and seq."""
    book = make_book()
    book.apply_delta("bid", D("0.40"), D(-100), seq=2)
    assert book.best_bid() == (D("0.38"), D(50))
    book.set_level("ask", D("0.42"), D(5), seq=3)
    assert book.best_ask() == (D("0.42"), D(5))
    assert book.seq == 3


def test_sequence_gap_raises():
    """When a delta skips a sequence number, it should raise SequenceGap."""
    book = make_book()
    with pytest.raises(SequenceGap):
        book.apply_delta("bid", D("0.40"), D(1), seq=5)


def test_snapshot_ordering():
    """When snapshotted, it should order bids high-to-low and asks low-to-high."""
    snap = make_book().snapshot()
    assert [lvl.price for lvl in snap.yes_bids] == [D("0.40"), D("0.38")]
    assert [lvl.price for lvl in snap.yes_asks] == [D("0.43"), D("0.45")]


def test_cached_top_levels_match_a_full_rank_after_any_change():
    """top(n) should always equal ranking every level, whatever changed and wherever."""
    import heapq
    import random

    rng = random.Random(7)
    book = OrderBook(Venue.KALSHI, "K")
    book.replace([(D("0.40"), D(5))], [(D("0.60"), D(5))])
    for step in range(5000):
        side = rng.choice(("bid", "ask"))
        price = D(rng.randint(1, 99)) / 100
        if rng.random() < 0.5:
            book.set_level(side, price, D(rng.choice((0, 0, 1, 3, 10))))
        else:
            book.apply_delta(side, price, D(rng.randint(-5, 5)))
        if step % 997 == 0:
            book.invalidate()
            book.replace([(D("0.30"), D(1))], [(D("0.70"), D(1))])
        n = rng.choice((1, 3, 5))
        expect = (tuple(heapq.nlargest(n, book.yes_bids.items())),
                  tuple(heapq.nsmallest(n, book.yes_asks.items())))
        assert book.top(n) == expect, step


def test_tracked_best_prices_match_a_full_scan_through_random_changes():
    """When levels are set, changed, removed, replaced and cleared in any order, the tracked
    best bid and ask should always equal the highest bid and lowest ask in the levels."""
    rng = random.Random(1220)
    prices = [D(i) / 100 for i in range(1, 100)]
    for _ in range(300):
        book = OrderBook(Venue.KALSHI, "x")
        for _ in range(200):
            op = rng.random()
            side = rng.choice(["bid", "ask"])
            price = rng.choice(prices[:12] if rng.random() < 0.5 else prices)
            if op < 0.35:
                book.set_level(side, price, D(rng.choice([0, 0, 1, 7, 30])))
            elif op < 0.7:
                book.apply_delta(side, price, D(rng.choice([-50, -5, -1, 1, 5, 20])))
            elif op < 0.8:
                levels = book.yes_bids if side == "bid" else book.yes_asks
                if levels:  # remove exactly the best level, the case that loses the best
                    best = max(levels) if side == "bid" else min(levels)
                    book.set_level(side, best, D(0))
            elif op < 0.9:
                bids, asks = (rng.sample(prices, rng.randint(0, 8)) for _ in range(2))
                book.replace([(p, D(rng.randint(0, 9))) for p in bids],
                             [(p, D(rng.randint(0, 9))) for p in asks])
            elif op < 0.95:
                book.top(rng.choice([1, 5]))
            else:
                book.invalidate()
            if rng.random() < 0.6:  # read sometimes, so changes land on known and unknown bests
                want_bid = max(book.yes_bids) if book.yes_bids else None
                want_ask = min(book.yes_asks) if book.yes_asks else None
                assert book.best_bid() == (None if want_bid is None
                                           else (want_bid, book.yes_bids[want_bid]))
                assert book.best_ask() == (None if want_ask is None
                                           else (want_ask, book.yes_asks[want_ask]))
                levels = book.buy_levels(Side.NO)
                assert book.best_buy_price(Side.NO) == (levels[0][0] if levels else None)
                levels = book.buy_levels(Side.YES)
                assert book.best_buy_price(Side.YES) == (levels[0][0] if levels else None)
