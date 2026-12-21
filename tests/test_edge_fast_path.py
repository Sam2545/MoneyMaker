"""The no-edge shortcut in price_pair must give exactly the Edge the full walk gives."""

import random
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from decimal import Decimal as D

from moneymaker.edge import (
    MIN_DAYS,
    ONE,
    ZERO,
    Edge,
    Leg,
    best_edge,
    days_until,
    price_pair,
)
from moneymaker.fees import FeeModel
from moneymaker.models import Market, Side, Venue
from moneymaker.orderbook import OrderBook


def reference_days_until(*markets, now=None):
    """days_until as it was: Decimal division every time, floored at 1/24."""
    now = now or datetime.now(UTC)
    times = [m.expiration_time or m.close_time for m in markets]
    if any(t is None for t in times):
        return None
    seconds = max((t - now).total_seconds() for t in times)
    return max(Decimal(seconds) / Decimal(86400), Decimal(1) / Decimal(24))


def reference_price_pair(a, b, fees, *, min_edge_per_contract=D("0.002"),
                         max_contracts=None, depth_haircut=D("0.5"), label=""):
    """price_pair as it was before the shortcut: always sorts and walks both ladders."""
    ladder_a = [(p, s * depth_haircut) for p, s in a.book.buy_levels(a.side)]
    ladder_b = [(p, s * depth_haircut) for p, s in b.book.buy_levels(b.side)]
    rate_a, rate_b = fees.rate(a.market), fees.rate(b.market)
    fills_a, fills_b = [], []
    total = ZERO
    i = j = 0
    rem_a = ladder_a[0][1] if ladder_a else ZERO
    rem_b = ladder_b[0][1] if ladder_b else ZERO
    top_marginal = None
    if ladder_a and ladder_b:
        pa, pb = ladder_a[0][0], ladder_b[0][0]
        top_marginal = ONE - pa - pb - rate_a * pa * (ONE - pa) - rate_b * pb * (ONE - pb)
    while i < len(ladder_a) and j < len(ladder_b):
        pa, pb = ladder_a[i][0], ladder_b[j][0]
        marginal = ONE - pa - pb - rate_a * pa * (ONE - pa) - rate_b * pb * (ONE - pb)
        if marginal < min_edge_per_contract:
            break
        take = min(rem_a, rem_b)
        if max_contracts is not None:
            take = min(take, max_contracts - total)
        if take <= 0:
            break
        fills_a.append((pa, take))
        fills_b.append((pb, take))
        total += take
        rem_a -= take
        rem_b -= take
        if rem_a <= 0:
            i += 1
            rem_a = ladder_a[i][1] if i < len(ladder_a) else ZERO
        if rem_b <= 0:
            j += 1
            rem_b = ladder_b[j][1] if j < len(ladder_b) else ZERO
    cost = sum((p * c for p, c in fills_a + fills_b), ZERO)
    fee_total = (fees.order_fee(a.market, fills_a) if fills_a else ZERO) + (
        fees.order_fee(b.market, fills_b) if fills_b else ZERO
    )
    return Edge(label=label, contracts=total, cost=cost, fees=fee_total,
                net=total - cost - fee_total,
                days_to_settle=reference_days_until(a.market, b.market),
                top_marginal=top_marginal, fills_a=tuple(fills_a), fills_b=tuple(fills_b))


SOON = datetime.now(UTC) + timedelta(minutes=12)
KALSHI = Market(venue=Venue.KALSHI, venue_market_id="KXBTC15M-26DEC200415-15",
                title="t", expiration_time=SOON)
PM = Market(venue=Venue.POLYMARKET_US, venue_market_id="btc-updown-15m", title="t",
            fee_coefficient=D("0.0695"), close_time=SOON)
UNDATED = Market(venue=Venue.POLYMARKET_US, venue_market_id="undated", title="t")
FEES = [FeeModel(), FeeModel({"KXBTC15M": D(0)}), FeeModel({"KXBTC15M": D("0.5")})]


def random_side(rng, centre, tick):
    """Returns up to 30 distinct (price, size) levels near centre on a tick grid."""
    n = rng.choice([0, 1, 1, 2, 3, 5, 8, 20, 30])
    steps = int(D("0.15") / tick)
    prices = {(centre + tick * rng.randint(-steps, steps)).quantize(tick) for _ in range(n)}
    sizes = [D(rng.choice([1, 2, 5, 10, 37, 100, 250])) / rng.choice([1, 1, 4, 100])
             for _ in prices]
    return [(p, s) for p, s in zip(sorted(prices), sizes, strict=True) if D(0) < p < ONE]


def random_book(rng, venue):
    """Returns a synced book whose YES mid sits anywhere from 0.25 to 0.75."""
    tick = rng.choice([D("0.01"), D("0.001")])
    mid = D(rng.randint(25, 75)) / 100
    spread = tick * rng.randint(-3, 6)  # sometimes crossed, as a stale snapshot can be
    book = OrderBook(venue, "x")
    book.replace(random_side(rng, mid - spread / 2, tick),
                 random_side(rng, mid + spread / 2, tick))
    return book


def stir(rng, book):
    """Warms the cached top levels and changes some levels, as live updates do."""
    if rng.random() < 0.5:
        book.top(rng.choice([1, 3, 5]))
    for _ in range(rng.choice([0, 0, 1, 3])):
        side = rng.choice(["bid", "ask"])
        levels = book.yes_bids if side == "bid" else book.yes_asks
        if levels and rng.random() < 0.5:
            book.set_level(side, rng.choice(list(levels)), D(0))
        else:
            book.set_level(side, D(rng.randint(1, 99)) / 100, D(rng.randint(1, 50)))
    if rng.random() < 0.3:
        book.top(5)


def same(got: Edge, want: Edge) -> None:
    """Asserts two Edges are identical, Decimal exponents included, up to the clock."""
    assert repr(replace(got, days_to_settle=None)) == repr(replace(want, days_to_settle=None))
    if want.days_to_settle is None:
        assert got.days_to_settle is None
    else:
        assert abs(got.days_to_settle - want.days_to_settle) < D("0.0001")


def test_price_pair_matches_the_full_walk_on_random_books():
    """When pricing random books both ways, it should return the Edge the full walk returns."""
    rng = random.Random(20261220)
    sized = shortcut = deep = 0
    for _ in range(20000):
        kb, pb = random_book(rng, Venue.KALSHI), random_book(rng, Venue.POLYMARKET_US)
        stir(rng, kb)
        stir(rng, pb)
        pm = UNDATED if rng.random() < 0.1 else PM
        a = Leg(KALSHI, kb, rng.choice([Side.YES, Side.NO]))
        b = Leg(pm, pb, rng.choice([Side.YES, Side.NO]))
        kwargs = {
            "min_edge_per_contract": rng.choice([D("0.002"), D("0.01"), D(0), D("-0.05")]),
            "max_contracts": rng.choice([None, None, D(0), D(1), D("7.5"), D(50)]),
            "depth_haircut": rng.choice([D("0.5"), D(1), D("0.25")]),
            "label": "L",
        }
        fees = rng.choice(FEES)
        if rng.random() < 0.2:
            # Put the threshold exactly on the best prices' edge, where < and <= differ.
            top = reference_price_pair(a, b, fees, **kwargs).top_marginal
            if top is not None:
                kwargs["min_edge_per_contract"] = top
        want = reference_price_pair(a, b, fees, **kwargs)
        got = price_pair(a, b, fees, **kwargs)
        same(got, want)
        sized += bool(want.contracts)
        deep += max(len({p for p, _ in want.fills_a}), len({p for p, _ in want.fills_b})) > 5
        shortcut += want.top_marginal is None or want.top_marginal < kwargs["min_edge_per_contract"]
    # Both branches must have been exercised for the comparison to mean anything.
    assert sized > 2000
    assert shortcut > 5000
    assert deep > 100, "walks past the cached top levels must be covered too"


def test_best_edge_picks_the_same_direction_as_before():
    """When both directions are priced, it should keep the old choice and its tie-break."""
    rng = random.Random(7)
    for _ in range(5000):
        kb, pb = random_book(rng, Venue.KALSHI), random_book(rng, Venue.POLYMARKET_US)
        stir(rng, kb)
        stir(rng, pb)
        polarity = rng.choice(["same", "inverted"])
        got = best_edge((KALSHI, kb), (PM, pb), polarity, FEES[0])
        legs = [(Leg(KALSHI, kb, ks), Leg(PM, pb, ps), lbl) for lbl, ks, ps in (
            [("K-YES + PM-NO", Side.YES, Side.NO), ("K-NO + PM-YES", Side.NO, Side.YES)]
            if polarity == "same" else
            [("K-YES + PM-YES", Side.YES, Side.YES), ("K-NO + PM-NO", Side.NO, Side.NO)])]
        edges = [reference_price_pair(ka, pa, FEES[0], label=lbl) for ka, pa, lbl in legs]
        want = max(edges, key=lambda e: (e.net, e.top_marginal
                                         if e.top_marginal is not None else -ONE))
        same(got, want)


def test_best_buy_price_matches_the_sorted_ladder():
    """When the top levels are cached or not, it should give the first buy_levels price."""
    rng = random.Random(3)
    for _ in range(5000):
        book = random_book(rng, Venue.KALSHI)
        stir(rng, book)
        if rng.random() < 0.2:
            book.top(0)
        for side in (Side.YES, Side.NO):
            levels = book.buy_levels(side)
            assert book.best_buy_price(side) == (levels[0][0] if levels else None)


def test_days_until_matches_the_old_division_everywhere():
    """When settling from minutes to months away, around the one-hour floor and past it,
    it should return exactly what the plain Decimal division returned."""
    rng = random.Random(11)
    now = datetime(2026, 12, 20, 22, 0, tzinfo=UTC)
    offsets = [-60.0, 0.0, 1e-6, 900.0, 3599.999999, 3600.0, 3600.000001, 3601.0, 86400.0,
               *(rng.uniform(-600, 40 * 86400) for _ in range(5000)),
               *(3600 + rng.uniform(-1e-3, 1e-3) for _ in range(2000))]
    for s in offsets:
        when = now + timedelta(seconds=s)
        later = when + timedelta(seconds=rng.uniform(0, 7200))
        markets = [
            (Market(venue=Venue.KALSHI, venue_market_id="K-1", title="t", expiration_time=when),),
            (Market(venue=Venue.KALSHI, venue_market_id="K-1", title="t", expiration_time=when),
             Market(venue=Venue.POLYMARKET_US, venue_market_id="p", title="t", close_time=later)),
            (Market(venue=Venue.KALSHI, venue_market_id="K-1", title="t", close_time=later,
                    expiration_time=when), UNDATED),
        ]
        for ms in markets:
            got, want = days_until(*ms, now=now), reference_days_until(*ms, now=now)
            assert repr(got) == repr(want), (s, ms)


def test_best_edge_gives_both_directions_the_same_days_to_settle():
    """When best_edge prices a pair, it should work out the time to settle once for both."""
    rng = random.Random(5)
    kb, pb = random_book(rng, Venue.KALSHI), random_book(rng, Venue.POLYMARKET_US)
    a, b = Leg(KALSHI, kb, Side.YES), Leg(PM, pb, Side.NO)
    days = D("0.75")
    assert price_pair(a, b, FEES[0], days_to_settle=days).days_to_settle == days
    assert price_pair(a, b, FEES[0], days_to_settle=None).days_to_settle is None
    assert best_edge((KALSHI, kb), (PM, pb), "same", FEES[0]).days_to_settle == MIN_DAYS


def test_iter_buy_levels_matches_the_sorted_ladder():
    """When the top levels are cached at any depth or not at all, it should yield exactly
    the levels buy_levels returns, in the same order."""
    rng = random.Random(9)
    for _ in range(5000):
        book = random_book(rng, Venue.KALSHI)
        stir(rng, book)
        if rng.random() < 0.2:
            book.top(rng.choice([0, 1, 2, 7]))
        for side in (Side.YES, Side.NO):
            assert list(book.iter_buy_levels(side)) == book.buy_levels(side)
