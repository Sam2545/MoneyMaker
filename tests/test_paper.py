import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

import pytest

from moneymaker.edge import Leg, price_pair
from moneymaker.execution.executor import Executor
from moneymaker.execution.journal import TradeJournal
from moneymaker.execution.paper import AutoTrader, SimulatedVenue
from moneymaker.execution.risk import RiskLimits, RiskManager
from moneymaker.fees import FeeModel
from moneymaker.matching.store import Routed
from moneymaker.models import Market, MarketStatus, Side, Venue
from moneymaker.monitor import MonitoredPair
from moneymaker.orderbook import OrderBook
from moneymaker.orders import Action, OrderRejected, OrderRequest, TimeInForce
from moneymaker.treasury import Treasury

K, P = Venue.KALSHI, Venue.POLYMARKET_US
T0 = datetime(2026, 12, 2, 12, tzinfo=UTC)


def market(venue, mid, theta=None, close=timedelta(minutes=10)):
    """Returns an open market snapshot with a cent tick, closing close after T0."""
    return Market(venue=venue, venue_market_id=mid, event_id=None, title="t", yes_label=None,
                  rules="", close_time=T0 + close, expiration_time=None,
                  status=MarketStatus.OPEN, tick_size=D("0.01"), fee_coefficient=theta, url="")


KM, PM = market(K, "KX"), market(P, "pm", D("0.0695"))


def book(venue, mid, bid, ask, size=100):
    """Returns a one-level synced YES book."""
    b = OrderBook(venue, mid)
    b.replace([(D(bid), D(size))], [(D(ask), D(size))])
    return b


def sim(venue, books, sleep=None, **kw):
    """Returns a simulated venue over a dict of books keyed by market id."""
    async def no_sleep(_):
        return None
    mk = {"KX": KM, "pm": PM}
    return SimulatedVenue(venue, lambda v, m: books.get(m), lambda v, m: mk.get(m),
                          lambda: FeeModel(), sleep=sleep or no_sleep, **kw)


def buy(venue, mid, side, n, price):
    """Returns an IOC buy request."""
    return OrderRequest(venue, mid, side, Action.BUY, D(n), D(price), TimeInForce.IOC)


async def test_fills_use_the_book_as_it_is_after_the_delay():
    """A cross that disappears during the latency window should not fill."""
    books = {"KX": book(K, "KX", "0.39", "0.40")}

    async def book_moves(_):
        books["KX"].replace([(D("0.44"), D(100))], [(D("0.45"), D(100))])

    v = sim(K, books, sleep=book_moves)
    ack = await v.place_order(buy(K, "KX", Side.YES, 5, "0.41"))
    assert (ack.filled, ack.status) == (D(0), "canceled")


async def test_orders_wait_a_drawn_probe_time_or_the_fixed_delay_without_samples():
    """With probe samples each order should wait one of them, chosen at random; without
    samples it should wait latency_s."""
    import random

    books = {"KX": book(K, "KX", "0.39", "0.40")}
    slept = []

    async def record(s):
        slept.append(s)

    samples = (0.040, 0.050, 0.110)
    v = sim(K, books, sleep=record, latency_s=0.02, latency_samples_s=samples,
            rng=random.Random(7))
    for _ in range(40):
        await v.place_order(buy(K, "KX", Side.YES, 1, "0.41"))
    assert set(slept) == set(samples)
    slept.clear()
    await sim(K, books, sleep=record, latency_s=0.02).place_order(
        buy(K, "KX", Side.YES, 1, "0.41"))
    assert slept == [0.02]


async def test_orders_fill_at_the_book_time_and_answer_at_the_reply_time():
    """With book samples an order should fill after its book time, against the book as it is
    then, and answer after the rest of its reply time; without them it fills return_s before
    the reply."""
    books = {"KX": book(K, "KX", "0.39", "0.40")}
    slept = []

    async def record(s):
        slept.append(round(s, 6))
        if len(slept) == 2:  # the book moves after the fill, before the answer
            books["KX"].replace([(D("0.44"), D(100))], [(D("0.45"), D(100))])

    v = sim(K, books, sleep=record, latency_samples_s=(0.049,), book_samples_s=(0.014,))
    ack = await v.place_order(buy(K, "KX", Side.YES, 1, "0.41"))
    assert ack.filled == 1 and slept == [0.014, 0.035]
    slept.clear()
    books["KX"] = book(K, "KX", "0.39", "0.40")
    v = sim(K, books, sleep=record, latency_s=0.05, return_s=0.035)
    await v.place_order(buy(K, "KX", Side.YES, 1, "0.41"))
    assert slept == [0.015, 0.035]


async def test_fills_take_half_of_each_level_within_the_limit_and_charge_fees():
    """Each level should fill at most half its size, never past the limit price."""
    b = OrderBook(K, "KX")
    b.replace([(D("0.30"), D(10))], [(D("0.40"), D(4)), (D("0.41"), D(4)), (D("0.43"), D(50))])
    v = sim(K, {"KX": b})
    ack = await v.place_order(buy(K, "KX", Side.YES, 10, "0.41"))
    assert ack.filled == D(4) and ack.status == "partial"
    assert ack.avg_price == (D("0.40") * 2 + D("0.41") * 2) / 4
    assert ack.fee == FeeModel().order_fee(KM, [(D("0.40"), D(2)), (D("0.41"), D(2))])
    assert v.cash == D(1000) - (D("0.80") + D("0.82") + ack.fee)


async def test_sells_hit_bids_and_reduce_the_position():
    """Selling a held NO should hit the YES asks as NO bids and reduce the position."""
    v = sim(P, {"pm": book(P, "pm", "0.48", "0.50")})
    await v.place_order(buy(P, "pm", Side.NO, 4, "0.53"))
    assert v.positions[("pm", Side.NO)] == D(4)
    sell = OrderRequest(P, "pm", Side.NO, Action.SELL, D(10), D("0.45"), TimeInForce.IOC)
    ack = await v.place_order(sell)
    assert ack.filled == D(4) and ack.avg_price == D("0.50")
    assert v.positions[("pm", Side.NO)] == D(0)


async def test_unsynced_book_and_resting_orders_are_rejected():
    """Orders on an unsynced book, or resting orders, should be rejected."""
    b = book(K, "KX", "0.39", "0.40")
    b.invalidate()
    with pytest.raises(OrderRejected):
        await sim(K, {"KX": b}).place_order(buy(K, "KX", Side.YES, 1, "0.40"))
    rest = OrderRequest(K, "KX", Side.YES, Action.BUY, D(1), D("0.40"), TimeInForce.GTC)
    with pytest.raises(OrderRejected):
        await sim(K, {"KX": book(K, "KX", "0.39", "0.40")}).place_order(rest)


def pair(status="auto_approved"):
    """Returns a monitored pair over KM and PM."""
    return MonitoredPair(KM, PM, status, Routed(status, "equivalent", "same"), "btc", "t")


def trader(books, tmp_path, **limits):
    """Returns an AutoTrader over simulated venues sharing books, journaling to memory."""
    venues = {K: sim(K, books), P: sim(P, books)}
    lim = RiskLimits(allowed_statuses=frozenset({"auto_approved", "approved_equivalent"}),
                     **limits)
    db = sqlite3.connect(":memory:")
    journal = TradeJournal(db, "paper_trades")
    ex = Executor(dict(venues), FeeModel(), Treasury(), RiskManager(lim, tmp_path / "H"),
                  journal=journal.record)
    return AutoTrader(ex, lim, lambda: FeeModel(), venues), db


def live_edge(books):
    """Returns the edge buying Kalshi YES and PM NO on the given books."""
    return price_pair(Leg(KM, books["KX"], Side.YES), Leg(PM, books["pm"], Side.NO),
                      FeeModel(), label="K-YES + PM-NO")


async def test_episode_trades_once_after_min_age_and_is_journaled(tmp_path):
    """An episode should trade once after 2 s, hedge both legs, and land in paper_trades."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db = trader(books, tmp_path)
    e = live_edge(books)
    t.on_edge(pair(), e, T0, T0 + timedelta(seconds=1))
    assert not t.tasks
    t.on_edge(pair(), e, T0, T0 + timedelta(seconds=3))
    t.on_edge(pair(), e, T0, T0 + timedelta(seconds=4))
    await t.drain()
    assert [r.status for r in t.results] == ["hedged"]
    assert t.results[0].locked_net > 0
    [(status, n)] = db.execute("SELECT status, planned FROM paper_trades").fetchall()
    assert status == "hedged" and n == 5.0


async def test_late_entry_age_applies_only_near_close(tmp_path):
    """With a late age set, an episode far from close trades at min_signal_age_s, but one in the
    last late_window_s seconds waits for late_age_s; without it, the close does not matter."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    e = live_edge(books)
    ms = timedelta(milliseconds=1)
    early, _ = trader(books, tmp_path, min_signal_age_s=0.04)
    early.late_age_s, early.late_window_s = 0.15, 300.0
    assert early.entry_age(pair(), T0) == 0.04                      # 10 min left
    assert early.entry_age(pair(), T0 + timedelta(minutes=6)) == 0.15   # 4 min left
    early.on_edge(pair(), e, T0, T0 + 50 * ms)
    await early.drain()
    assert [r.status for r in early.results] == ["hedged"]

    late, _ = trader(books, tmp_path, min_signal_age_s=0.04)
    late.late_age_s, late.late_window_s = 0.15, 300.0
    start = T0 + timedelta(minutes=8)                                # 2 min left
    late.on_edge(pair(), e, start, start + 50 * ms)
    assert not late.tasks
    late.on_edge(pair(), e, start, start + 200 * ms)
    await late.drain()
    assert [r.status for r in late.results] == ["hedged"]

    off, _ = trader(books, tmp_path, min_signal_age_s=0.04)
    assert off.entry_age(pair(), start) == 0.04


async def test_trades_record_the_depth_the_books_offered(tmp_path):
    """Each journaled trade should keep the contracts available at >= 1c an edge and what
    20 and 50 of them were expected to make, while the trade itself stays at its size."""
    import json

    b = OrderBook(P, "pm")
    b.replace([(D("0.50"), D(100)), (D("0.42"), D(100))], [(D("0.51"), D(100))])
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": b}
    books["KX"].updated_ts = T0 + timedelta(seconds=1)
    b.updated_ts = T0 + timedelta(seconds=2.5)
    t, db = trader(books, tmp_path)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await t.drain()
    [(planned, detail)] = db.execute("SELECT planned, detail FROM paper_trades").fetchall()
    avail = json.loads(detail)["available"]
    assert planned == 5.0
    assert avail["contracts"] == 50.0 and avail["levels"] == [[0.4, 0.5, 50.0]]
    assert 0 < avail["at_size"]["20"] < avail["at_size"]["50"] == avail["net"]
    assert avail["book_age_s"] == {"kalshi": 2.0, "pm": 0.5}


async def test_new_episode_trades_again_but_busy_markets_and_bad_status_do_not(tmp_path):
    """A later episode may trade; a busy market or a disallowed status should not."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _ = trader(books, tmp_path)
    e = live_edge(books)
    t.busy.add((P, "pm"))
    t.on_edge(pair(), e, T0, T0 + timedelta(seconds=3))
    assert not t.tasks
    t.busy.clear()
    t.on_edge(pair("rejected"), e, T0, T0 + timedelta(seconds=3))
    assert not t.tasks
    t.on_edge(pair(), e, T0, T0 + timedelta(seconds=3))
    later = T0 + timedelta(minutes=1)
    await t.drain()
    t.on_edge(pair(), e, later, later + timedelta(seconds=3))
    await t.drain()
    assert len(t.results) == 2


async def test_vanishing_second_leg_is_unwound_in_paper(tmp_path):
    """When the Kalshi cross is gone by the second leg, the PM leg should be sold back."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _ = trader(books, tmp_path)
    e = live_edge(books)

    async def kalshi_moves(_):
        books["KX"].replace([(D("0.55"), D(100))], [(D("0.60"), D(100))])

    t.sim[K].sleep = kalshi_moves
    t.on_edge(pair(), e, T0, T0 + timedelta(seconds=3))
    await t.drain()
    [r] = t.results
    assert r.status == "unwound" and r.realized_loss > 0 and r.unhedged == 0


async def test_trades_summary_reports_net_and_completion(tmp_path):
    """The summary should count statuses and compute net and second-leg completion."""
    from moneymaker.execution.journal import summarize_trades

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db = trader(books, tmp_path)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await t.drain()
    s = summarize_trades(db, "paper_trades", T0 - timedelta(hours=1))
    assert s["trades"] == 1 and s["by_status"] == {"hedged": 1}
    assert s["completion"] == 1.0 and s["net"] > 0
    assert "leg1_ack" in s["median_ack_ms"]


async def test_closed_markets_release_simulated_capital():
    """Once a market closes, its position should stop counting and its cost return to cash."""
    closing = market(K, "KX").model_copy(update={"close_time": T0})
    books = {"KX": book(K, "KX", "0.39", "0.40")}

    async def no_sleep(_):
        return None

    v = SimulatedVenue(K, lambda vv, m: books.get(m), lambda vv, m: closing, lambda: FeeModel(),
                       sleep=no_sleep)
    await v.place_order(buy(K, "KX", Side.YES, 4, "0.40"))
    assert v.exposure() > 0 and v.cash < D(1000)
    assert v.release_closed(T0 - timedelta(seconds=1)) == 0
    assert v.release_closed(T0) > 0
    assert v.exposure() == 0 and v.cash == D(1000)


def test_classes_follow_time_left_until_the_earlier_close():
    """Trades should be classed by time to the earlier close; unknown or far counts as long."""
    from moneymaker.execution.horizons import classify, settles_at

    assert classify(timedelta(minutes=12)).name == "15min"
    assert classify(timedelta(minutes=90)).name == "hourly"
    assert classify(timedelta(hours=20)).name == "daily"
    assert classify(timedelta(days=5)).name == "weekly"
    assert classify(timedelta(days=30)).name == "long"
    assert classify(None).name == "long"
    k = market(K, "KX", close=timedelta(minutes=15))
    p = market(P, "pm", close=timedelta(minutes=45))
    assert settles_at(k, p) == T0 + timedelta(minutes=15)


def test_budgets_cap_each_market_and_each_class():
    """Per-market trade count, cooldown, market notional and class budget should each bind."""
    from moneymaker.execution.horizons import DEFAULT_HORIZONS, HorizonBudgets

    fifteen = DEFAULT_HORIZONS[0]
    b = HorizonBudgets()
    cost = {K: D("0.47"), P: D("0.52")}
    n, why = b.max_contracts(fifteen, ("a", "x"), cost, T0)
    assert why is None and n == D(50)
    spend = {K: D("2.35"), P: D("2.60")}
    b.record(fifteen, ("a", "x"), spend, T0 + timedelta(minutes=5), T0)
    assert "less than 30 s" in b.max_contracts(fifteen, ("a", "x"), cost,
                                               T0 + timedelta(seconds=15))[1]
    n, _ = b.max_contracts(fifteen, ("a", "x"), cost, T0 + timedelta(seconds=31))
    assert n == D(45)
    for _ in range(4):
        b.record(fifteen, ("a", "x"), spend, T0 + timedelta(minutes=5), T0)
    assert "already traded 5 times" in b.max_contracts(fifteen, ("a", "x"), cost,
                                                       T0 + timedelta(minutes=2))[1]
    hourly = DEFAULT_HORIZONS[1]
    b.record(hourly, ("h", "x"), spend, T0 + timedelta(hours=1), T0)
    assert "less than 60 s" in b.max_contracts(hourly, ("h", "x"), cost,
                                               T0 + timedelta(seconds=45))[1]
    b.record(hourly, ("h", "x"), spend, T0 + timedelta(hours=1), T0)
    assert "already traded 2 times" in b.max_contracts(hourly, ("h", "x"), cost,
                                                       T0 + timedelta(minutes=2))[1]
    for i in range(9):
        b.record(fifteen, (f"m{i}", "y"), {K: D("4.70"), P: D("5.20")},
                 T0 + timedelta(minutes=5), T0)
    assert "budget is full" in b.max_contracts(fifteen, ("new", "z"), cost, T0)[1]
    b.release(T0 + timedelta(minutes=6))
    assert b.max_contracts(fifteen, ("new", "z"), cost, T0 + timedelta(minutes=6))[0] == D(50)
    assert "not taken" in b.max_contracts(DEFAULT_HORIZONS[-1], ("l", "q"), cost, T0)[1]


async def test_long_dated_pairs_are_journaled_as_refused_not_traded(tmp_path):
    """A pair closing in weeks should be refused with its reason and expected profit kept."""
    global KM, PM
    saved = KM, PM
    KM, PM = market(K, "KX", close=timedelta(days=30)), market(P, "pm", D("0.0695"),
                                                               close=timedelta(days=30))
    try:
        books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
        t, db = trader(books, tmp_path)
        t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
        await t.drain()
        [(status, reason, exp)] = db.execute(
            "SELECT status, reason, expected_net FROM paper_trades").fetchall()
        assert status == "refused" and "long" in reason and exp > 0
        assert t.sim[P].positions == {}
    finally:
        KM, PM = saved


async def test_a_stale_book_is_refused_and_journaled(tmp_path):
    """A leg whose book has not changed for longer than max_book_age_s should not trade."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db = trader(books, tmp_path)
    signal = T0 + timedelta(seconds=3)
    books["KX"].updated_ts = signal - timedelta(seconds=10.5)
    books["pm"].updated_ts = signal
    t.on_edge(pair(), live_edge(books), T0, signal)
    await t.drain()
    [(status, reason)] = db.execute("SELECT status, reason FROM paper_trades").fetchall()
    assert status == "refused" and reason == "kalshi book 10.5 s old (limit 10 s)"


async def test_a_book_within_the_age_limit_trades(tmp_path):
    """A quiet book younger than max_book_age_s should still trade."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _ = trader(books, tmp_path)
    signal = T0 + timedelta(seconds=3)
    books["KX"].updated_ts = signal - timedelta(seconds=8)
    books["pm"].updated_ts = signal
    t.on_edge(pair(), live_edge(books), T0, signal)
    await t.drain()
    assert [r.status for r in t.results] == ["hedged"]


async def test_a_missed_order_says_why():
    """A simulated IOC that fills nothing should note the best price against its limit, and a
    partial fill how much the levels within the limit held."""
    v = sim(P, {"pm": book(P, "pm", "0.48", "0.52", size=10)})
    a = await v.place_order(buy(P, "pm", Side.YES, 5, "0.50"))
    assert a.filled == 0 and a.note == "best 0.52 (10 ct) beyond limit 0.50"
    a = await v.place_order(buy(P, "pm", Side.YES, 8, "0.52"))
    assert a.filled == D(5) and a.note == "only 5.0 of 8 ct within limit 0.52"
    empty = OrderBook(P, "pm")
    empty.replace([], [])
    a = await sim(P, {"pm": empty}).place_order(buy(P, "pm", Side.YES, 5, "0.50"))
    assert a.note == "no offers"


@pytest.mark.parametrize(("mode", "status"), [("planned", "no_fill"), ("edge", "hedged")])
async def test_edge_limit_fills_after_the_level_moves_a_cent(tmp_path, mode, status):
    """When the PM level moves a cent during the delay but the pair still clears the minimum
    edge, the planned limit should miss and the edge limit should fill and hedge."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}

    async def move(_s):
        books["pm"] = book(P, "pm", "0.49", "0.51")

    venues = {K: sim(K, books), P: sim(P, books, sleep=move)}
    lim = RiskLimits(allowed_statuses=frozenset({"auto_approved"}))
    ex = Executor(dict(venues), FeeModel(), Treasury(), RiskManager(lim, tmp_path / "H"),
                  first_leg_limit=mode)
    t = AutoTrader(ex, lim, lambda: FeeModel(), venues)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await t.drain()
    [r] = t.results
    assert r.status == status
    if mode == "planned":
        assert r.reason.startswith("first leg did not fill: best 0.51")
    else:
        assert r.leg1.cost == D("0.51") * r.leg1.contracts and r.locked_net > 0


async def test_a_trade_is_refused_while_a_feed_is_read_late(tmp_path):
    """When behind() names a venue feed being read late, the signal should be refused."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db = trader(books, tmp_path)
    t.behind = lambda: "kalshi feed 549 ms behind (limit 150 ms)"
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await t.drain()
    [(status, reason)] = db.execute("SELECT status, reason FROM paper_trades").fetchall()
    assert status == "refused" and reason == "kalshi feed 549 ms behind (limit 150 ms)"


async def test_a_trade_that_starts_late_is_refused(tmp_path):
    """When the event loop was busy past max_start_delay_s between the signal and the trade
    task starting, the signal should be refused."""
    import time as _time

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db = trader(books, tmp_path)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    _time.sleep(0.15)
    await t.drain()
    [(status, reason)] = db.execute("SELECT status, reason FROM paper_trades").fetchall()
    assert status == "refused" and reason.startswith("event loop ")
    assert reason.endswith(" ms behind (limit 100 ms)")


def clocked(books, tmp_path):
    """Returns a paper trader whose PM venue checks each buy on PM's clock, and the check."""
    from moneymaker.execution.paper import VenueClock

    t, db = trader(books, tmp_path)
    clock = VenueClock(horizon_s=0.01)
    t.sim[P].clock = clock
    t.writer = TradeJournal(db, "paper_trades")
    return t, db, clock


async def test_a_fill_pm_had_already_moved_past_on_its_own_clock_is_journaled_as_no_fill(
        tmp_path):
    """Paper fills PM NO at 50c on the book it has. An update PM stamped before the order
    arrived but published after it puts NO at 70c, so on PM's clock the order fills nothing:
    the row becomes a no fill, keeping what paper first made of it."""
    import asyncio
    import json


    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    books["pm"].exchange_ts = datetime.now(UTC) - timedelta(seconds=1)
    t, db, clock = clocked(books, tmp_path)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await asyncio.gather(*list(t.tasks))
    [check] = clock.pending["pm"]
    books["pm"].replace([(D("0.30"), D(100))], [(D("0.31"), D(100))],
                        exchange_ts=check.target - timedelta(milliseconds=50))
    clock.observe(books["pm"])
    await t.drain()
    [(status, net, detail)] = db.execute(
        "SELECT status, locked_net, detail FROM paper_trades").fetchall()
    assert status == "no_fill" and net == 0
    d = json.loads(detail)
    assert d["reason"].startswith("PM clock: best 0.70")
    pc = d["pm_clock"]
    assert pc["contracts"] == "0" and pc["paper_contracts"] == "5"
    assert pc["was"]["status"] == "hedged" and pc["unseen"] is True
    assert 40 <= pc["book_ms"] <= 60
    assert not clock.pending
    out = t.outcome((pair().key, T0)).result()
    assert out["status"] == "no_fill" and out["was"]["status"] == "hedged"


async def test_a_fill_pm_agrees_with_stays_and_notes_the_check(tmp_path):
    """Without a late update, PM's clock fills what paper did and the trade stands."""
    import json

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    books["pm"].exchange_ts = datetime.now(UTC) - timedelta(milliseconds=30)
    t, db, _ = clocked(books, tmp_path)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await t.drain()
    [(status, detail)] = db.execute("SELECT status, detail FROM paper_trades").fetchall()
    pc = json.loads(detail)["pm_clock"]
    assert status == "hedged" and pc["contracts"] == "5" and "was" not in pc
    out = t.outcome((pair().key, T0)).result()
    assert out["status"] == "hedged" and "was" not in out and out["clock"] == pc


async def test_a_refused_paper_trade_still_settles_its_outcome(tmp_path):
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, _ = clocked(books, tmp_path)
    t.behind = lambda: "pm feed 300 ms late"
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
    await t.drain()
    out = t.outcome((pair().key, T0)).result()
    assert out["status"] == "refused" and out["reason"] == "pm feed 300 ms late"


def test_the_background_journal_amends_a_row_after_its_insert(tmp_path):
    """An amend queued right behind its insert rewrites the row on the writer thread."""
    from moneymaker.execution.executor import TradeResult
    from moneymaker.execution.journal import BackgroundJournal
    from moneymaker.execution.manual import PairContext, trimmed_plan

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    db = sqlite3.connect(tmp_path / "j.db")
    j = BackgroundJournal(db, "paper_trades")
    plan = trimmed_plan(PairContext(KM, PM, "auto_approved", None), live_edge(books), D(5),
                        FeeModel(), 1.0, T0)
    j.record(plan, TradeResult("hedged", locked_net=D("0.3")))
    j.amend(plan, TradeResult("no_fill", "PM clock: best 0.70"), {"pm_clock": {"x": 1}})
    j.close()
    [(status, reason, net, detail)] = db.execute(
        "SELECT status, reason, locked_net, detail FROM paper_trades").fetchall()
    assert (status, reason, net) == ("no_fill", "PM clock: best 0.70", 0.0)
    assert '"pm_clock": {"x": 1}' in detail


async def test_the_pm_fill_delay_counts_a_move_pm_made_just_after_the_order_arrived(tmp_path):
    """With a 200 ms fill delay the check reads PM's book 200 ms after the order arrived, so a
    move PM stamped 100 ms after arrival (a faster trader taking the quote) makes it a no fill;
    without the delay the same move is too late to matter."""
    import asyncio
    import json

    for delay_s, want in ((0.2, "no_fill"), (0.0, "hedged")):
        books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
        books["pm"].exchange_ts = datetime.now(UTC) - timedelta(milliseconds=30)
        (tmp_path / str(delay_s)).mkdir()
        t, db, clock = clocked(books, tmp_path / str(delay_s))
        clock.fill_delay_s = delay_s
        t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=3))
        await asyncio.gather(*list(t.tasks))
        [check] = clock.pending["pm"]
        arrived = check.target - timedelta(seconds=delay_s)
        books["pm"].replace([(D("0.30"), D(100))], [(D("0.31"), D(100))],
                            exchange_ts=arrived + timedelta(milliseconds=100))
        clock.observe(books["pm"])
        await t.drain()
        [(status, detail)] = db.execute("SELECT status, detail FROM paper_trades").fetchall()
        assert status == want, delay_s
        assert json.loads(detail)["pm_clock"]["contracts"] == ("0" if delay_s else "5")


async def test_waiting_for_the_minimum_edge_keeps_the_episode_for_when_it_widens(tmp_path):
    """With wait_min_edge, a 0.6 c edge past its entry age is passed over and the episode stays
    unused; once it widens to 1.6 c the same episode trades. Without it, the thin edge is sent,
    refused and the episode is spent."""
    for wait, statuses in ((True, ["hedged"]), (False, ["refused"])):
        books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.44", "0.60")}
        t, db = trader(books, tmp_path)
        t.wait_min_edge = wait
        later = T0 + timedelta(seconds=3)
        t.on_edge(pair(), live_edge(books), T0, later)
        await t.drain()
        books["pm"].replace([(D("0.45"), D(100))], [(D("0.60"), D(100))])
        t.on_edge(pair(), live_edge(books), T0, later + timedelta(seconds=1))
        await t.drain()
        assert [s for (s,) in db.execute("SELECT status FROM paper_trades ORDER BY id")] \
            == statuses, wait


def test_fifteen_minute_budget_grows_with_the_series_watched():
    """The 15-minute budget should stay $50 for up to three series and add $17 a series beyond,
    so a fourth to sixth market does not crowd the first three out; other classes stay put."""
    from types import SimpleNamespace

    from moneymaker.execution.horizons import (
        DEFAULT_HORIZONS,
        HorizonBudgets,
        series_by_horizon,
    )

    fifteen, hourly = DEFAULT_HORIZONS[0], DEFAULT_HORIZONS[1]
    b = HorizonBudgets()
    assert b.budget(fifteen) == D(50) and b.total_budget == D(125)

    def watched(series, minutes):
        return SimpleNamespace(kalshi=market(K, f"{series}-26NOV060400-00",
                                             close=timedelta(minutes=minutes)),
                               pm=market(P, f"pm-{series}", close=timedelta(minutes=minutes)))

    pairs = [watched(s, 10) for s in ("KXBTC15M", "KXETH15M", "KXSOL15M", "KXDOGE15M",
                                      "KXHYPE15M", "KXZEC15M")]
    pairs += [watched("KXBTC15M", 25), watched("KXETHD", 50)]  # next window; an hourly pair
    counts = series_by_horizon(pairs, T0)
    assert counts == {"15min": 6, "hourly": 1}
    b.set_markets(counts)
    assert b.budget(fifteen) == D(102) and b.budget(hourly) == D(35)
    assert b.total_budget == D(177)
    cost = {K: D("0.47"), P: D("0.52")}
    for i in range(9):  # $44.70 / $49.50 open: full at $50, room at $102
        b.record(fifteen, (f"m{i}", "y"), {K: D("4.70"), P: D("5.50")},
                 T0 + timedelta(minutes=5), T0)
    n, why = b.max_contracts(fifteen, ("new", "z"), cost, T0)
    assert why is None and n == D(50)
    b.set_markets({"15min": 2})
    assert b.budget(fifteen) == D(50)
    assert "budget is full" in b.max_contracts(fifteen, ("new", "z"), cost, T0)[1]


def test_fit_budgets_raises_the_treasury_venue_cap_to_the_scaled_total():
    """With watched set, the paper trader's treasury cap should follow the grown budgets, so
    it never refuses before them; without it nothing changes (the live trader)."""
    from types import SimpleNamespace

    from moneymaker.execution.horizons import HorizonBudgets
    from moneymaker.execution.paper import AutoTrader
    from moneymaker.treasury import Treasury, TreasuryConfig

    b = HorizonBudgets()
    t = SimpleNamespace(budgets=b, watched=None, executor=SimpleNamespace(
        treasury=Treasury(TreasuryConfig(max_venue_notional=b.total_budget))))
    AutoTrader.fit_budgets(t, T0)
    assert t.executor.treasury.config.max_venue_notional == D(125)
    t.watched = lambda now: {"15min": 6}
    AutoTrader.fit_budgets(t, T0)
    assert t.executor.treasury.config.max_venue_notional == D(177)
    t.watched = lambda now: {"15min": 3}
    AutoTrader.fit_budgets(t, T0)  # never lowered below what open trades were sized against
    assert t.executor.treasury.config.max_venue_notional == D(177)
