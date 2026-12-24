import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

import pytest

from moneymaker.execution.executor import Executor, LegPlan, PairPlan, max_buy_price
from moneymaker.execution.journal import TradeJournal
from moneymaker.execution.risk import RiskLimits, RiskManager
from moneymaker.fees import FeeModel
from moneymaker.models import Market, MarketStatus, Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import (
    Action,
    OrderAck,
    OrderRejected,
    OrderRequest,
    OrderUnknown,
)
from moneymaker.portfolio import Fill, Order
from moneymaker.treasury import Treasury

K, P = Venue.KALSHI, Venue.POLYMARKET_US
T0 = datetime(2026, 12, 2, 12, tzinfo=UTC)


def market(venue, mid, theta=None):
    """Returns an open market with a cent tick."""
    return Market(venue=venue, venue_market_id=mid, event_id=None, title="t", yes_label=None,
                  rules="", close_time=None, expiration_time=None, status=MarketStatus.OPEN,
                  tick_size=D("0.01"), fee_coefficient=theta, url="")


KM, PM = market(K, "KX"), market(P, "pm-slug", D("0.095"))


def ack(venue, filled, price, fee="0.01", oid="o"):
    """Returns an IOC acknowledgement for filled contracts at an own-side price."""
    f = D(filled)
    return OrderAck(venue, oid, None, "filled" if f else "canceled", f, D(0),
                    D(price) if f else None, D(fee) if f else None, None)


class FakeVenue:
    """A venue whose order outcomes are scripted: OrderAcks, exceptions or callables."""

    def __init__(self, venue, script, book=None, orders=(), fills=()):
        """Stores the script and what account reads return."""
        self.venue, self.script = venue, list(script)
        self.book = book
        self.orders, self.fills = list(orders), list(fills)
        self.sent: list[OrderRequest] = []

    async def place_order(self, req):
        """Returns or raises the next scripted outcome."""
        self.sent.append(req)
        out = self.script.pop(0)
        if callable(out):
            out = out(req)
        if isinstance(out, Exception):
            raise out
        return out

    async def get_orderbook(self, mid):
        """Returns the configured book."""
        return self.book

    async def list_orders(self, **filters):
        """Returns the configured orders."""
        return self.orders

    async def list_fills(self, *, since=None):
        """Returns the configured fills."""
        return self.fills


def plan(contracts="4", k_price="0.45", p_price="0.50", status="approved_equivalent", age=5.0):
    """Returns a plan buying Kalshi YES and PM NO."""
    return PairPlan(LegPlan(KM, Side.YES, D(k_price)), LegPlan(PM, Side.NO, D(p_price)),
                    "K-YES + PM-NO", D(contracts), D("0.12"), status, age, T0)


def executor(kalshi, pm, tmp_path, **limits):
    """Returns an executor over fake venues with funded treasury and no-op sleep."""
    t = Treasury()
    for v in (K, P):
        t.snapshot(v, spendable=D(100), positions_value=D(0), exposure=D(0), started_at=T0)

    async def no_sleep(_s):
        return None

    risk = RiskManager(RiskLimits(**limits), halt_path=tmp_path / "HALT")
    return Executor({K: kalshi, P: pm}, FeeModel(), t, risk, clock=lambda: T0, sleep=no_sleep)


async def test_both_legs_fill_and_lock_the_edge(tmp_path):
    """When both legs fill, the trade should be hedged with the second leg sized to the first."""
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10")])
    kalshi = FakeVenue(K, [ack(K, "4", "0.45", "0.07")])
    ex = executor(kalshi, pm, tmp_path)
    r = await ex.execute(plan())
    assert (r.status, r.first) == ("hedged", P)
    assert pm.sent[0].side is Side.NO and pm.sent[0].contracts == D(4)
    assert kalshi.sent[0].contracts == D(4)
    assert r.locked_net == D(4) - D("2.10") - D("1.87")
    assert r.unhedged == 0 and ex.risk.halted() is None
    assert {"leg1_send", "leg1_ack", "leg2_0_send", "leg2_0_ack"} <= set(r.timings)


async def test_second_leg_is_capped_at_break_even(tmp_path):
    """The second leg's limit should be the highest price that still nets zero after fees."""
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10")])
    kalshi = FakeVenue(K, [ack(K, "4", "0.45")])
    await executor(kalshi, pm, tmp_path).execute(plan())
    limit = kalshi.sent[0].price
    assert limit + FeeModel().unrounded(KM, limit, D(1)) <= D(1) - D("0.525")
    nxt = limit + D("0.01")
    assert nxt + FeeModel().unrounded(KM, nxt, D(1)) > D(1) - D("0.525")


async def test_second_leg_sized_to_partial_first_fill(tmp_path):
    """When the first leg fills 2 of 4, the second leg should ask for exactly 2."""
    pm = FakeVenue(P, [ack(P, "2", "0.50")])
    kalshi = FakeVenue(K, [ack(K, "2", "0.45")])
    r = await executor(kalshi, pm, tmp_path).execute(plan())
    assert kalshi.sent[0].contracts == D(2) and r.status == "hedged"


@pytest.mark.parametrize(("kw", "why"), [
    ({"status": "auto_approved"}, "status"),
    ({"age": 0.5}, "signal"),
    ({"contracts": "9"}, "exceeds 5"),
])
async def test_risk_limits_refuse_before_any_order(tmp_path, kw, why):
    """A trade outside the limits should be refused without sending anything."""
    pm, kalshi = FakeVenue(P, []), FakeVenue(K, [])
    r = await executor(kalshi, pm, tmp_path).execute(plan(**kw))
    assert r.status == "refused" and why in r.reason
    assert pm.sent == [] and kalshi.sent == []


async def test_first_leg_larger_than_unhedged_cap_is_refused(tmp_path):
    """A trade whose first leg alone could exceed the unhedged cap should not start."""
    pm, kalshi = FakeVenue(P, []), FakeVenue(K, [])
    ex = executor(kalshi, pm, tmp_path, max_unhedged_notional=D("1.50"))
    r = await ex.execute(plan())
    assert r.status == "refused" and "first leg" in r.reason and pm.sent == []


async def test_rejected_first_leg_leaves_no_exposure(tmp_path):
    """When the first leg is rejected, nothing is held and its reservation is released."""
    pm = FakeVenue(P, [OrderRejected("stopgap")])
    ex = executor(FakeVenue(K, []), pm, tmp_path)
    r = await ex.execute(plan())
    assert (r.status, r.unhedged) == ("no_fill", 0)
    assert "stopgap" in r.reason and ex.treasury.reserved(P) == 0


async def test_failed_hedge_retries_then_unwinds(tmp_path):
    """When the second leg never fills, it should retry with a looser limit, then sell back."""
    book = OrderBook(P, "pm-slug")
    book.replace([(D("0.40"), D(50))], [(D("0.48"), D(50))])
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.47", "0.08")], book=book)
    kalshi = FakeVenue(K, [ack(K, "0", "0"), ack(K, "0", "0"), ack(K, "0", "0")])
    ex = executor(kalshi, pm, tmp_path)
    r = await ex.execute(plan())
    assert len(kalshi.sent) == 3
    assert kalshi.sent[1].price > kalshi.sent[0].price
    unwind = pm.sent[1]
    assert (unwind.action, unwind.side, unwind.contracts) == (Action.SELL, Side.NO, D(4))
    assert unwind.price == D("0.47")
    assert r.status == "unwound" and r.unhedged == 0
    assert r.realized_loss == D("2.10") - (D("1.88") - D("0.08"))
    assert ex.risk.daily_loss == r.realized_loss


async def test_unwind_failure_halts_with_unhedged_contracts(tmp_path):
    """When the unwind also fails, trading should halt and record the naked contracts."""
    book = OrderBook(P, "pm-slug")
    book.replace([(D("0.40"), D(50))], [(D("0.48"), D(50))])
    pm = FakeVenue(P, [ack(P, "4", "0.50"), OrderRejected("no")], book=book)
    kalshi = FakeVenue(K, [ack(K, "0", "0")] * 3)
    ex = executor(kalshi, pm, tmp_path)
    r = await ex.execute(plan())
    assert (r.status, r.unhedged) == ("unhedged", D(4))
    assert "unhedged" in ex.risk.halted()
    assert (tmp_path / "HALT").exists()
    assert (await ex.execute(plan())).status == "refused"


async def test_unknown_kalshi_leg_is_resolved_by_client_order_id(tmp_path):
    """A timed-out Kalshi order should be found by client order id and its fills counted."""
    pm = FakeVenue(P, [ack(P, "4", "0.50")])
    kalshi = FakeVenue(K, [OrderUnknown("timeout")])

    def found(_):
        req = kalshi.sent[0]
        kalshi.orders = [Order(K, "ko1", req.client_order_id, "KX", Side.YES, "executed",
                               D("0.45"), D(4), D(4), D(0), D("0.07"), None)]
        kalshi.fills = [Fill(K, "f1", "ko1", "KX", Side.YES, D(4), D("0.45"), True,
                             D("0.07"), T0)]

    kalshi.script.insert(0, lambda req: (found(req), OrderUnknown("timeout"))[1])
    kalshi.script.pop()
    r = await executor(kalshi, pm, tmp_path).execute(plan())
    assert r.status == "hedged" and r.leg2.contracts == D(4)


async def test_unresolvable_first_leg_halts(tmp_path):
    """When a first-leg outcome cannot be found, it should halt rather than guess."""
    pm = FakeVenue(P, [OrderUnknown("timeout")],
                   orders=[Order(P, "x", None, "pm-slug", Side.NO, "resting", D("0.5"), D(4),
                                 D(0), D(4), D(0), None)])
    ex = executor(FakeVenue(K, []), pm, tmp_path)
    r = await ex.execute(plan())
    assert r.status == "unresolved" and "unresolved" in ex.risk.halted()


async def test_daily_loss_cap_halts_trading(tmp_path):
    """Once realized losses reach the daily cap, new trades should be refused."""
    ex = executor(FakeVenue(K, []), FakeVenue(P, []), tmp_path, max_daily_loss=D(1))
    ex.risk.record_loss(D("1.20"), T0)
    r = await ex.execute(plan())
    assert r.status == "refused" and "daily loss" in r.reason


def test_halt_file_halts_until_removed_and_resumed(tmp_path):
    """A HALT file written by hand should stop trading until it is removed and resumed."""
    risk = RiskManager(halt_path=tmp_path / "HALT")
    (tmp_path / "HALT").write_text("manual\n")
    assert risk.halted() == "manual"
    (tmp_path / "HALT").unlink()
    assert risk.halted() is None
    risk.halt("x")
    (tmp_path / "HALT").unlink()
    risk.resume()
    assert risk.halted() is None


def test_max_buy_price_includes_fees():
    """The break-even price should leave room for the fee at that price."""
    p = max_buy_price(KM, FeeModel(), D("0.5"))
    assert p == D("0.48")
    assert max_buy_price(KM, FeeModel(), D("0.005")) is None


async def test_journal_records_trades_and_sums_losses(tmp_path):
    """Each trade should be journaled, and losses summed for the daily limit."""
    db = sqlite3.connect(":memory:")
    journal = TradeJournal(db)
    book = OrderBook(P, "pm-slug")
    book.replace([(D("0.40"), D(50))], [(D("0.48"), D(50))])
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.47", "0.08")], book=book)
    ex = executor(FakeVenue(K, [ack(K, "0", "0")] * 3), pm, tmp_path)
    ex.journal = journal.record
    r = await ex.execute(plan())
    [(status, loss)] = db.execute("SELECT status, realized_loss FROM trades").fetchall()
    assert status == "unwound" and D(str(loss)) == r.realized_loss
    assert journal.loss_since(T0 - timedelta(hours=1)) == r.realized_loss


def edge_executor(kalshi, pm, tmp_path, mode="edge"):
    """Returns executor() with first_leg_limit set to mode."""
    ex = executor(kalshi, pm, tmp_path)
    ex.first_leg_limit = mode
    return ex


async def test_edge_limit_lets_the_first_leg_pay_up_to_the_minimum_edge(tmp_path):
    """With first_leg_limit "edge", the first leg's limit should be the highest tick that still
    leaves the minimum edge against the second leg's planned price, and be journaled."""
    pm = FakeVenue(P, [ack(P, "4", "0.52", "0.10")])
    kalshi = FakeVenue(K, [ack(K, "4", "0.40")])
    r = await edge_executor(kalshi, pm, tmp_path).execute(plan(k_price="0.40"))
    fees = FeeModel()
    budget = D(1) - D("0.01") - (D("0.40") + fees.unrounded(KM, D("0.40"), D(1)))
    limit = pm.sent[0].price
    assert limit > D("0.50")
    assert limit + fees.unrounded(PM, limit, D(1)) <= budget
    nxt = limit + D("0.01")
    assert nxt + fees.unrounded(PM, nxt, D(1)) > budget
    assert r.status == "hedged" and r.summary()["leg1_limit"] == str(limit)


async def test_planned_limit_is_the_default_and_not_journaled(tmp_path):
    """By default the first leg should keep the plan's worst price, with no leg1_limit."""
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10")])
    kalshi = FakeVenue(K, [ack(K, "4", "0.45")])
    r = await executor(kalshi, pm, tmp_path).execute(plan())
    assert pm.sent[0].price == D("0.50") and "leg1_limit" not in r.summary()


async def test_edge_limit_never_goes_below_the_planned_price(tmp_path):
    """When the planned price already uses up the edge budget, the limit should stay planned."""
    pm = FakeVenue(P, [ack(P, "0", "0.56")])
    kalshi = FakeVenue(K, [])
    await edge_executor(kalshi, pm, tmp_path).execute(plan(p_price="0.56"))
    assert pm.sent[0].price == D("0.56")


async def test_no_fill_reason_carries_the_venue_note(tmp_path):
    """A first leg that fills nothing should say why when the venue gave a note."""
    from dataclasses import replace

    pm = FakeVenue(P, [replace(ack(P, "0", "0.50"), note="best 0.52 (9 ct) beyond limit 0.50")])
    r = await executor(FakeVenue(K, []), pm, tmp_path).execute(plan())
    assert r.status == "no_fill"
    assert r.reason == "first leg did not fill: best 0.52 (9 ct) beyond limit 0.50"
    assert r.summary()["notes"] == {"leg1": "best 0.52 (9 ct) beyond limit 0.50"}


async def test_trade_timings_hold_start_delay_and_worst_loop_stall(tmp_path):
    """A trade queued 30 ms before execute should record that delay and the stall it saw."""
    import asyncio

    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10")])
    kalshi = FakeVenue(K, [ack(K, "4", "0.45", "0.07")])
    ex = executor(kalshi, pm, tmp_path)
    spans = []

    def lag(start, end):
        spans.append((start, end))
        return 12.34

    ex.loop_lag = lag
    queued = asyncio.get_running_loop().time() - 0.03
    r = await ex.execute(plan(), queued)
    assert 29 <= r.timings["start_delay"] < 100
    assert r.timings["loop_lag_max"] == 12.3
    assert spans[0][0] == queued and spans[0][1] >= queued
    r = await executor(FakeVenue(K, [ack(K, "4", "0.45", "0.07")]),
                       FakeVenue(P, [ack(P, "4", "0.50", "0.10")]), tmp_path).execute(plan())
    assert "start_delay" not in r.timings and "loop_lag_max" not in r.timings


async def test_orders_record_the_venue_book_time_when_clocks_agree(tmp_path):
    """An answer stamped inside the send-to-answer span should be recorded as legN_book; one
    far outside it (clocks disagree) should not."""
    import dataclasses

    def stamped(a, offset_s=0.0):
        return lambda req: dataclasses.replace(
            a, exchange_ts=datetime.now(UTC) + timedelta(seconds=offset_s))

    pm = FakeVenue(P, [stamped(ack(P, "4", "0.50", "0.10"))])
    kalshi = FakeVenue(K, [stamped(ack(K, "4", "0.45", "0.07"), offset_s=60)])
    r = await executor(kalshi, pm, tmp_path).execute(plan())
    t = r.timings
    assert t["leg1_send"] <= t["leg1_book"] <= t["leg1_ack"]
    assert "leg2_0_book" not in t


def kalshi_tapered(mid="KX15"):
    """A Kalshi 15-minute crypto market: 0.1-cent steps near 0 and 1, whole cents between."""
    from moneymaker.venues.kalshi.client import parse_market

    return parse_market({"ticker": mid, "title": "t", "price_ranges": [
        {"start": "0.0000", "end": "0.1000", "step": "0.0010"},
        {"start": "0.1000", "end": "0.9000", "step": "0.0100"},
        {"start": "0.9000", "end": "1.0000", "step": "0.0010"}]})


def test_tapered_kalshi_ticks_by_price_and_side():
    """Whole cents between 10 and 90 cents, tenths near 0 and 1, read on the YES price."""
    m = kalshi_tapered()
    assert m.tick_size == D("0.01") and m.min_tick() == D("0.001")
    assert m.tick_at(D("0.565")) == D("0.01") and m.tick_at(D("0.095")) == D("0.001")
    assert m.tick_at(D("0.095"), Side.NO) == D("0.001")  # YES 0.905
    assert m.tick_at(D("0.5"), Side.NO) == D("0.01")
    assert m.floor_price(D("0.5873")) == D("0.58")
    assert m.floor_price(D("0.0987")) == D("0.098")
    assert m.floor_price(D("0.9456"), Side.NO) == D("0.945")  # YES 0.0544: tenths
    assert m.floor_price(D("0.4567"), Side.NO) == D("0.45")
    old = m.model_copy(update={"price_ranges": (), "tick_size": D("0.001")})
    assert old.tick_at(D("0.95")) == D("0.01")  # stored without ranges: whole cents


def test_hedge_price_on_a_tapered_kalshi_market_is_a_whole_cent_mid_book():
    """The break-even hedge price must be one Kalshi accepts: 0.584 budget -> whole cents."""
    m = kalshi_tapered()
    p = max_buy_price(m, FeeModel(), D("0.584"))
    assert p is not None and p == p.quantize(D("0.01")) and D("0.1") <= p < D("0.584")
    tail = max_buy_price(m, FeeModel(), D("0.0985"))
    assert tail is not None and tail < D("0.0985") and tail == tail.quantize(D("0.001"))
    no = max_buy_price(m, FeeModel(), D("0.584"), Side.NO)
    assert no == no.quantize(D("0.01"))


async def test_unwind_prices_from_the_streamed_book_over_the_rest_one(tmp_path):
    """A stale REST book (YES 0.40/0.48) must not set the unwind price when the streamed book
    has moved (YES 0.88/0.92): the NO sell goes out under the streamed NO bid of 0.08, not
    the stale 0.52."""
    stale = OrderBook(P, "pm-slug")
    stale.replace([(D("0.40"), D(50))], [(D("0.48"), D(50))])
    live = OrderBook(P, "pm-slug")
    live.replace([(D("0.88"), D(50))], [(D("0.92"), D(50))])
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.07", "0.01")], book=stale)
    kalshi = FakeVenue(K, [ack(K, "0", "0"), ack(K, "0", "0"), ack(K, "0", "0")])
    ex = executor(kalshi, pm, tmp_path)
    ex.books = lambda v, m: live if v is P else None
    r = await ex.execute(plan())
    unwind = pm.sent[1]
    assert unwind.action is Action.SELL and unwind.price == D("0.03")  # 0.08 bid - 0.05 slip
    assert r.status == "unwound"


def pm_book(yes_bid="0.40", yes_ask="0.55", size="50"):
    """Returns a synced PM book; a NO holder sells into the YES asks (NO bid = 1 - YES ask)."""
    book = OrderBook(P, "pm-slug")
    book.replace([(D(yes_bid), D(size))], [(D(yes_ask), D(size))])
    return book


def unwind_loss(book, contracts=D(4), paid=D("0.525")):
    """Returns what selling contracts of PM NO into book loses per contract after fees."""
    fees, left, proceeds, fee = FeeModel(), contracts, D(0), D(0)
    for price, size in book.sell_levels(Side.NO):
        take = min(left, size)
        proceeds, fee, left = proceeds + take * price, fee + fees.unrounded(PM, price, take), \
            left - take
    return paid - (proceeds - fee) / contracts


async def run_failed_hedge(tmp_path, book, **limits):
    """Runs a trade whose PM leg fills 4 at 0.50 (fee 0.10) and whose Kalshi tries all miss;
    returns the result and the Kalshi orders sent."""
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.40", "0.08")], book=book)
    kalshi = FakeVenue(K, [ack(K, "0", "0")] * 3)
    ex = executor(kalshi, pm, tmp_path, **limits)
    ex.books = lambda v, m: book if v is P else None
    return await ex.execute(plan()), kalshi.sent


async def test_cheaper_rule_lets_retries_hedge_up_to_the_unwind_loss(tmp_path):
    """Selling the PM leg back at NO 0.45 would lose about 9.9c/ct, so the retries may pay
    that far over break-even instead of the fixed 3c."""
    book = pm_book()
    loss = unwind_loss(book)
    assert D("0.03") < loss < D("0.10")
    r, sent = await run_failed_hedge(tmp_path, book, hedge_rule="cheaper")
    budget = D(1) - D("0.525")
    assert sent[0].price == max_buy_price(KM, FeeModel(), budget)
    assert sent[1].price == max_buy_price(KM, FeeModel(), budget + loss)
    assert sent[1].price > max_buy_price(KM, FeeModel(), budget + D("0.03"))
    assert r.summary()["notes"]["leg2_1_allow"] == str(loss)
    assert r.status == "unwound"


async def test_cheaper_rule_caps_the_allowance(tmp_path):
    """An unwind that would lose more than hedge_max_loss_cap allows only the cap."""
    r, sent = await run_failed_hedge(tmp_path, pm_book("0.10", "0.80"), hedge_rule="cheaper",
                                     hedge_max_loss_cap=D("0.08"))
    assert r.notes["leg2_1_allow"] == "0.08"
    assert sent[1].price == max_buy_price(KM, FeeModel(), D(1) - D("0.525") + D("0.08"))


async def test_cheaper_rule_unwinds_rather_than_hedge_at_a_bigger_loss(tmp_path):
    """When the PM leg sells back for about what it cost, the retries allow less than the
    fixed 3c: hedging must beat that cheap unwind."""
    book = pm_book("0.40", "0.45")  # NO bid 0.55: sells back at about cost
    loss = unwind_loss(book)
    assert loss < D("0.03")
    _, sent = await run_failed_hedge(tmp_path, book, hedge_rule="cheaper")
    assert sent[1].price == max_buy_price(KM, FeeModel(), D(1) - D("0.525") + loss)
    assert sent[1].price < max_buy_price(KM, FeeModel(), D(1) - D("0.525") + D("0.03"))


async def test_cheaper_rule_reads_the_venue_book_when_the_stream_is_not_synced(tmp_path):
    """An unsynced streamed book is not used; the venue's own book, which the unwind would
    also sell into, prices the allowance."""
    venue_book = pm_book()
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.40", "0.08")],
                   book=venue_book)
    kalshi = FakeVenue(K, [ack(K, "0", "0")] * 3)
    ex = executor(kalshi, pm, tmp_path, hedge_rule="cheaper")
    unsynced = OrderBook(P, "pm-slug")
    ex.books = lambda v, m: unsynced if v is P else None
    r = await ex.execute(plan())
    assert r.notes["leg2_1_allow"] == str(unwind_loss(venue_book))


@pytest.mark.parametrize(("book", "why"), [
    (pm_book(size="2"), "only 2 of 4 contracts bid"),
    (None, "no book at all"),
])
async def test_cheaper_rule_allows_the_cap_when_the_unwind_cannot_complete(tmp_path, book, why):
    """When the book could not take the whole unwind, unwinding would leave contracts
    unhedged, so the retries may hedge up to the cap."""
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "2", "0.45", "0.02")], book=book)
    kalshi = FakeVenue(K, [ack(K, "0", "0")] * 3)
    ex = executor(kalshi, pm, tmp_path, hedge_rule="cheaper")
    ex.books = lambda v, m: book if v is P else None
    r = await ex.execute(plan())
    assert r.notes["leg2_1_allow"] == "0.10", why
    assert kalshi.sent[1].price == max_buy_price(KM, FeeModel(), D(1) - D("0.525") + D("0.10"))


async def test_cheaper_rule_counts_only_bids_the_unwind_limit_reaches(tmp_path):
    """Bids more than unwind_slippage below the best are out of the unwind's reach: with 2
    contracts at NO 0.55 and the rest at NO 0.30, the unwind could not finish, so the cap."""
    book = OrderBook(P, "pm-slug")
    book.replace([(D("0.20"), D(50))], [(D("0.45"), D(2)), (D("0.70"), D(50))])
    r, _ = await run_failed_hedge(tmp_path, book, hedge_rule="cheaper")
    assert r.notes["leg2_1_allow"] == "0.10"


async def test_fixed_rule_ignores_the_book(tmp_path):
    """The default rule keeps the fixed 3c whatever the unwind would cost."""
    r, sent = await run_failed_hedge(tmp_path, pm_book())
    assert r.notes["leg2_1_allow"] == "0.03"
    assert sent[1].price == max_buy_price(KM, FeeModel(), D(1) - D("0.525") + D("0.03"))


async def test_cheaper_rule_reads_the_venue_book_when_no_stream_is_given(tmp_path):
    """Paper's executor has no streamed books; its simulated venue's book prices the unwind."""
    book = pm_book()
    pm = FakeVenue(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.40", "0.08")], book=book)
    kalshi = FakeVenue(K, [ack(K, "0", "0")] * 3)
    r = await executor(kalshi, pm, tmp_path, hedge_rule="cheaper").execute(plan())
    assert r.notes["leg2_1_allow"] == str(unwind_loss(book))
