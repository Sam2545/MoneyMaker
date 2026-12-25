import asyncio
import json
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from test_paper import KM, PM, T0, book, buy, live_edge, pair, sim

from moneymaker.config import Settings
from moneymaker.execution.executor import Executor, PairPlan, TradeResult
from moneymaker.execution.journal import TradeJournal, twin_rows
from moneymaker.execution.live import (
    BalanceWatch,
    DryRunVenue,
    LiveTrader,
    Reconciler,
    SlowVenuePause,
    live_limits,
    live_problems,
    trade_positions,
)
from moneymaker.execution.risk import RiskLimits, RiskManager
from moneymaker.execution.settlement import settle_trade, venue_cash
from moneymaker.fees import FeeModel
from moneymaker.models import Side, Venue
from moneymaker.orders import OrderNotSent
from moneymaker.portfolio import Balance, Order, Position
from moneymaker.treasury import Sizing, Treasury

K, P = Venue.KALSHI, Venue.POLYMARKET_US
NOW = datetime(2026, 12, 21, 18, tzinfo=UTC)


# --- start-up checks -------------------------------------------------------------------------

def settings(**kw) -> Settings:
    base = {"ntfy_topic": "t", "kalshi_key_id": "k", "polymarket_us_key_id": "p"}
    return Settings(_env_file=None, **(base | kw))


def test_live_refuses_to_start_without_every_verification():
    """Live needs trading on, fees and PM short pricing verified, and somewhere to alert."""
    assert set(live_problems(settings(), "live")) == {
        "LIVE_TRADING is not true", "FEES_VERIFIED is not true",
        "PM_SHORT_PRICE_VERIFIED is not true"}
    ok = settings(live_trading=True, fees_verified=True, pm_short_price_verified=True)
    assert live_problems(ok, "live") == []
    no_topic = settings(live_trading=True, fees_verified=True, pm_short_price_verified=True,
                        ntfy_topic=None)
    assert any("NTFY_TOPIC" in p for p in live_problems(no_topic, "live"))


def test_dry_run_refuses_live_trading_so_it_can_never_send():
    """A dry-run with LIVE_TRADING=true should not start; without it, it needs nothing else."""
    assert live_problems(settings(), "dry-run") == []
    assert live_problems(settings(live_trading=True), "dry-run")


def test_live_limits_take_sizes_from_live_settings_and_entry_from_paper():
    lim = live_limits(settings(paper_min_signal_age_s=0.04, live_max_contracts=D(3),
                               live_max_daily_loss=D(7)))
    assert lim.min_signal_age_s == 0.04
    assert (lim.max_contracts, lim.max_daily_loss) == (D(3), D(7))
    assert "auto_approved" in lim.allowed_statuses


# --- positions --------------------------------------------------------------------------------

def detail(k_side="yes", pm_side="no", n1="10", n2="10", unwound="0"):
    leg = {"cost": "1", "fees": "0.1", "orders": ""}
    return {"first": "polymarket_us", "plan": {"kalshi": [k_side, "0.40"], "pm": [pm_side, "0.5"]},
            "leg1": leg | {"contracts": n1}, "leg2": leg | {"contracts": n2},
            "unwound": {"contracts": unwound, "cost": "0", "fees": "0", "orders": ""}}


def test_trade_positions_sign_yes_positive_and_no_negative():
    """Both venues report NO as a negative net position; unwound contracts are gone."""
    assert trade_positions(detail()) == {P: D(-10), K: D(10)}
    assert trade_positions(detail("no", "yes", "5", "3", "2")) == {P: D(3), K: D(-3)}


def test_venue_cash_sums_to_the_settled_net():
    """Per-venue cash should add up to the trade's settled net."""
    d = detail() | {"realized_loss": 0}
    for kr, pr in (("yes", "yes"), ("no", "no")):
        cash = venue_cash(d, kr, pr)
        assert sum(cash.values()) == settle_trade(1, d, kr, pr).settled_net


@dataclass
class FakeClient:
    venue: Venue
    cash: D = D(100)
    positions: list = None
    orders: list = None
    fail: bool = False

    async def get_balance(self, exchange_index=None):
        if self.fail:
            raise RuntimeError("down")
        return Balance(self.venue, self.cash, None, None)

    async def list_positions(self):
        return list(self.positions or [])

    async def list_orders(self):
        return list(self.orders or [])


def pos(venue, market, n):
    return Position(venue, market, D(n), abs(D(n)) / 2, D(0), D(0), None)


def reconciler(tmp_path, k=None, p=None, scope=None, clock=lambda: NOW, **kw):
    sent = []
    r = Reconciler({K: k or FakeClient(K), P: p or FakeClient(P)},
                   RiskManager(RiskLimits(), tmp_path / "HALT"),
                   lambda: scope if scope is not None else {(K, "KX"): NOW + timedelta(minutes=5),
                                                            (P, "pm"): NOW + timedelta(minutes=5)},
                   lambda: {2}, notify=lambda *a, **k: sent.append((a, k)), clock=clock, **kw)
    return r, sent


async def test_trades_wait_for_the_first_reconciliation(tmp_path):
    r, _ = reconciler(tmp_path)
    assert r.stale_reason(NOW) == "positions not yet reconciled"
    assert await r.check() == []
    assert r.stale_reason(NOW) is None
    assert "reconciled 200 s ago" in r.stale_reason(NOW + timedelta(seconds=200))
    assert r.readings[K].spendable == D(100)


async def test_positions_matching_the_bots_fills_pass(tmp_path):
    r, sent = reconciler(tmp_path, k=FakeClient(K, positions=[pos(K, "KX", 10)]),
                         p=FakeClient(P, positions=[pos(P, "pm", -10)]))
    r.expected = {(K, "KX"): D(10), (P, "pm"): D(-10)}
    assert await r.check() == [] and await r.check() == []
    assert not r.risk.halted() and not sent


async def test_a_difference_halts_only_when_it_persists(tmp_path):
    """One check that disagrees (a fill racing the read) waits; the second one halts, writes
    the HALT file and sends an urgent alert."""
    k = FakeClient(K, positions=[pos(K, "KX", 7)])
    r, sent = reconciler(tmp_path, k=k)
    r.expected = {(K, "KX"): D(10)}
    assert await r.check()
    assert not r.risk.halted()
    assert "checking again" in r.stale_reason(NOW)
    await r.check()
    assert "venue holds 7, bot expects 10" in r.risk.halted()
    assert (tmp_path / "HALT").exists()
    assert sent and sent[0][1]["urgent"] is True


async def test_a_difference_that_clears_does_not_halt(tmp_path):
    k = FakeClient(K, positions=[pos(K, "KX", 7)])
    r, _ = reconciler(tmp_path, k=k)
    r.expected = {(K, "KX"): D(10)}
    await r.check()
    k.positions = [pos(K, "KX", 10)]
    await r.check()
    await r.check()
    assert not r.risk.halted() and r.stale_reason(NOW) is None


async def test_positions_outside_the_watched_markets_are_ignored(tmp_path):
    """Manual positions in other markets (sports on PM) must not halt the bot."""
    p = FakeClient(P, positions=[pos(P, "aec-nba-gs-mil", 13)])
    r, _ = reconciler(tmp_path, p=p)
    await r.check()
    await r.check()
    assert not r.risk.halted()


async def test_an_unexpected_position_in_a_watched_market_halts(tmp_path):
    r, _ = reconciler(tmp_path, p=FakeClient(P, positions=[pos(P, "pm", 2)]))
    await r.check()
    await r.check()
    assert "venue holds 2, bot expects 0" in r.risk.halted()


async def test_closed_markets_are_not_compared_while_settling(tmp_path):
    """After close plus a grace period, a position may vanish at settlement at any time."""
    closed = {(K, "KX"): NOW - timedelta(minutes=5)}
    r, _ = reconciler(tmp_path, k=FakeClient(K), scope=closed)
    r.expected = {(K, "KX"): D(10)}
    r.closes = {(K, "KX"): NOW - timedelta(minutes=5)}
    await r.check()
    await r.check()
    assert not r.risk.halted()


async def test_expected_positions_are_forgotten_after_settlement(tmp_path):
    r, _ = reconciler(tmp_path, scope={})
    r.expected = {(K, "KX"): D(10)}
    r.closes = {(K, "KX"): NOW - timedelta(hours=3)}
    await r.check()
    assert r.expected == {}


async def test_a_resting_order_in_a_watched_market_halts(tmp_path):
    """The bot only sends IOC orders, so anything resting there is not its own."""
    o = Order(K, "o1", None, "KX", Side.YES, "resting", D("0.4"), D(5), D(0), D(5), D(0), None)
    r, _ = reconciler(tmp_path, k=FakeClient(K, orders=[o]))
    await r.check()
    await r.check()
    assert "resting order o1" in r.risk.halted()


async def test_checks_during_a_trade_and_failed_reads_change_nothing(tmp_path):
    r, _ = reconciler(tmp_path, busy=lambda: True)
    assert await r.check() == [] and r.last_ok is None and r.checks == 0
    r2, _ = reconciler(tmp_path, k=FakeClient(K, fail=True))
    await r2.check()
    assert r2.last_ok is None and r2.failures == 1


async def test_expected_positions_are_rebuilt_from_the_journal(tmp_path):
    db = sqlite3.connect(":memory:")
    TradeJournal(db, "trades")
    for status, d in (("hedged", detail()), ("refused", detail()), ("unwound",
                                                                   detail(n2="0", unwound="10"))):
        db.execute("INSERT INTO trades (started_at, kalshi_id, pm_id, label, status, planned, "
                   "expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
                   "(?, 'KX', 'pm', 'K-YES + PM-NO', ?, 10, 1, 1, 0, 0, ?)",
                   ((NOW - timedelta(minutes=3)).isoformat(), status, json.dumps(d)))
    r, _ = reconciler(tmp_path)
    assert r.rebuild(db, "trades", NOW) == 1
    assert r.expected == {(K, "KX"): D(10), (P, "pm"): D(-10)}


# --- slow venues ------------------------------------------------------------------------------

def timed(leg1_ms, leg2_ms, reason=""):
    r = TradeResult("hedged", reason, first=P)
    r.timings = {"leg1_send": 0.0, "leg1_ack": leg1_ms, "leg2_0_send": leg1_ms,
                 "leg2_0_ack": leg1_ms + leg2_ms}
    return r


def test_slow_round_trips_pause_entries():
    pause = SlowVenuePause(max_ack_ms=1000, window=5, pause_s=300)
    for i in range(4):
        pause.note(None, timed(1500, 20), NOW + timedelta(seconds=i))
    assert pause.reason(NOW) is None
    pause.note(None, timed(1500, 20), NOW + timedelta(seconds=5))
    assert "Polymarket order round trips p90 1,500 ms" in pause.reason(NOW + timedelta(seconds=6))
    assert pause.reason(NOW + timedelta(seconds=400)) is None


def test_polymarket_max_delay_rejection_pauses_entries():
    pause = SlowVenuePause()
    pause.note(None, timed(80, 20, "leg1: polymarket_us: 400 Order Processing Max Delay "
                                   "Exceeded"), NOW)
    assert "Polymarket rejected an order for latency" in pause.reason(NOW)


class FakeClock:
    def __init__(self):
        self.now = NOW
        self.slept: list[float] = []

    async def sleep(self, s):
        self.slept.append(s)
        self.now += timedelta(seconds=s)


async def _settle(pause):
    for _ in range(50):
        if pause.task is None or pause.task.done():
            return
        await asyncio.sleep(0)


def test_pause_checks_after_30s_and_resumes_when_reads_are_fast():
    async def go():
        clk = FakeClock()
        reads = iter([50.0, 60.0, 40.0])

        async def check():
            return next(reads)

        pause = SlowVenuePause(health={P: check}, clock=lambda: clk.now, sleep=clk.sleep)
        pause.note(None, timed(80, 20, "leg1: polymarket_us: rejected: Max Delay Exceeded"), NOW)
        assert pause.reason(NOW) is not None
        await _settle(pause)
        assert clk.slept == [30.0]
        assert pause.reason(clk.now) is None and pause.resumed_at == clk.now
    asyncio.run(go())


def test_pause_doubles_its_wait_while_reads_stay_slow_and_caps_it():
    async def go():
        clk = FakeClock()
        slow = [900.0] * 3 * 4  # four failed checks
        fast = [20.0] * 3
        reads = iter(slow + fast)

        async def check():
            return next(reads)

        pause = SlowVenuePause(health={P: check}, clock=lambda: clk.now, sleep=clk.sleep,
                               max_pause_s=200)
        pause.note(None, timed(80, 20, "leg1: polymarket_us: high latency"), NOW)
        await _settle(pause)
        assert clk.slept == [30.0, 60.0, 120.0, 200.0, 200.0]
        assert pause.reason(clk.now) is None
    asyncio.run(go())


def test_failed_health_read_counts_as_slow():
    async def go():
        clk = FakeClock()
        calls = []

        async def check():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("boom")
            return 10.0

        pause = SlowVenuePause(health={P: check}, clock=lambda: clk.now, sleep=clk.sleep)
        pause.note(None, timed(80, 20, "leg1: polymarket_us: high latency"), NOW)
        await _settle(pause)
        assert clk.slept == [30.0, 60.0] and pause.reason(clk.now) is None
    asyncio.run(go())


def test_one_slow_order_on_probation_pauses_again_at_double_wait():
    async def go():
        clk = FakeClock()

        async def check():
            return 10.0

        pause = SlowVenuePause(health={P: check}, clock=lambda: clk.now, sleep=clk.sleep)
        pause.note(None, timed(80, 20, "leg1: polymarket_us: high latency"), NOW)
        await _settle(pause)
        assert pause.reason(clk.now) is None
        later = clk.now + timedelta(seconds=10)
        pause.note(None, timed(1500, 20), later)  # one slow order, not five
        assert "right after resuming" in pause.reason(later)
        assert pause.wait_s == 60.0
        await _settle(pause)
        # well after probation, a new pause starts from 30 s again
        far = clk.now + timedelta(minutes=10)
        pause.note(None, timed(80, 20, "leg1: polymarket_us: high latency"), far)
        assert pause.wait_s == 30.0
        await _settle(pause)
    asyncio.run(go())


def test_fast_round_trips_and_old_slow_ones_do_not_pause():
    pause = SlowVenuePause(window=3)
    for i in range(3):
        pause.note(None, timed(80, 20), NOW + timedelta(seconds=i))
    assert pause.reason(NOW) is None


def test_a_latency_rejection_pauses_entries():
    pause = SlowVenuePause()
    pause.note(None, timed(80, 20, "leg1: polymarket_us: 400 order rejected: high latency"), NOW)
    assert "Polymarket rejected an order for latency" in pause.reason(NOW)


# --- balances ---------------------------------------------------------------------------------

def settled_db(trades: list[tuple[datetime, dict, str, str]]) -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    from moneymaker.execution.settlement import SETTLE_SCHEMA

    TradeJournal(db, "trades")
    db.executescript(SETTLE_SCHEMA.format(table="trade_settlements"))
    for i, (at, d, kr, pr) in enumerate(trades, 1):
        db.execute("INSERT INTO trades (id, started_at, kalshi_id, pm_id, label, status, "
                   "planned, expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
                   "(?, ?, 'KX', 'pm', 'l', 'hedged', 1, 1, 1, 0, 0, ?)",
                   (i, at.isoformat(), json.dumps(d)))
        db.execute("INSERT INTO trade_settlements VALUES (?, ?, ?, 0, 0, ?)",
                   (i, kr, pr, at.isoformat()))
    return db


def kalshi_loser(at):
    """A trade whose Kalshi YES (cost $1.10) loses and PM NO (cost $1.10) pays $10."""
    return (at, detail(), "no", "no")


def funded(k, p):
    t = Treasury()
    for v, cash in ((K, k), (P, p)):
        t.snapshot(v, spendable=D(cash), positions_value=D(0), exposure=D(0), started_at=NOW)
    return t


def test_draining_venue_warns_once_with_days_left():
    """Kalshi losing $1.10 a trade, 10 trades over 2 days ($5.50/day) with $30 free after the
    buffer and $10 needed per trade should warn: about 3.6 days left."""
    trades = [kalshi_loser(NOW - timedelta(days=2) + timedelta(hours=4 * i)) for i in range(10)]
    sent = []
    w = BalanceWatch(settled_db(trades), "trades", funded("33.34", "300"), D(10),
                     notify=lambda *a, **k: sent.append(a), alert_days=5)
    _free, rate, days = w.outlook(NOW)[K]
    assert rate < 0 and 3 < days < 4.5
    assert w.outlook(NOW)[P][2] is None  # PM gains cash
    w.check(NOW)
    w.check(NOW + timedelta(hours=1))
    assert len(sent) == 1 and "Kalshi cash low" in sent[0][0]
    w.check(NOW + timedelta(hours=13))
    assert len(sent) == 2


def test_no_settled_trades_means_no_drain_and_no_warning():
    sent = []
    w = BalanceWatch(settled_db([]), "trades", funded(5, 5), D(10),
                     notify=lambda *a, **k: sent.append(a))
    w.check(NOW)
    assert not sent and w.outlook(NOW)[K][1] is None
    assert w.lines(NOW) == []


def test_cash_cutting_a_trade_alerts_urgently_once_an_hour():
    sent = []
    w = BalanceWatch(settled_db([]), "trades", funded(5, 50), D(10),
                     notify=lambda *a, **k: sent.append((a, k)))
    cut = Sizing(D(2), "cash_kalshi", {}, {})
    w.sized(None, cut, D(40), D(5), NOW)
    w.sized(None, cut, D(40), D(5), NOW + timedelta(minutes=5))
    assert len(sent) == 1 and sent[0][1]["urgent"] and "cut to 2 of 5" in sent[0][0][1]
    w.sized(None, Sizing(D(0), "cash_kalshi", {}, {}), D(40), D(5),
            NOW + timedelta(minutes=61))
    assert "refused" in sent[1][0][1]


def test_depth_or_a_full_size_trade_does_not_alert():
    sent = []
    w = BalanceWatch(settled_db([]), "trades", funded(5, 50), D(10),
                     notify=lambda *a, **k: sent.append(a))
    w.sized(None, Sizing(D(2), "depth", {}, {}), D(2), D(5), NOW)
    w.sized(None, Sizing(D(5), "cash_kalshi", {}, {}), D(40), D(5), NOW)
    assert not sent


# --- dry-run ----------------------------------------------------------------------------------

class NeverSend:
    """A real client stand-in whose send path fails the test if touched."""

    def __init__(self, verified=True):
        self.signer = None
        self._rest_path = "/trade-api/v2"
        self.settings = SimpleNamespace(pm_short_price_verified=verified)

    async def place_order(self, req):
        raise AssertionError("dry-run sent a real order")


async def test_dry_run_builds_the_real_order_and_fills_in_the_simulator():
    books = {"KX": book(K, "KX", "0.39", "0.40")}
    v = DryRunVenue(NeverSend(), sim(K, books))
    ack = await v.place_order(buy(K, "KX", Side.YES, 3, "0.41"))
    assert ack.filled == D(3)
    [order] = v.orders
    assert order["body"]["ticker"] == "KX" and order["contracts"] == "3"


async def test_dry_run_refuses_what_the_real_client_would():
    books = {"pm": book(P, "pm", "0.48", "0.50")}
    v = DryRunVenue(NeverSend(verified=False), sim(P, books))
    with pytest.raises(OrderNotSent):
        await v.place_order(buy(P, "pm", Side.NO, 1, "0.53"))


# --- the trader -------------------------------------------------------------------------------

def live_trader(books, tmp_path, mode="live", **kw):
    venues = {K: sim(K, books), P: sim(P, books)}
    lim = RiskLimits(allowed_statuses=frozenset({"auto_approved"}), min_signal_age_s=0.0,
                     max_contracts=D(5), max_pair_notional=D(50), max_unhedged_notional=D(50))
    db = sqlite3.connect(":memory:")
    journal = TradeJournal(db, "trades" if mode == "live" else "dry_trades")
    risk = RiskManager(lim, tmp_path / "HALT")
    ex = Executor(dict(venues), FeeModel(), Treasury(), risk)
    sent = []
    t = LiveTrader(ex, lim, lambda: FeeModel(), {} if mode == "live" else venues,
                   books=lambda v, m: books.get(m), max_in_flight=1, mode=mode,
                   notify=lambda *a, **k: sent.append(a), record=journal.record, **kw)
    t.reconciler, _ = reconciler(tmp_path, clock=lambda: datetime.now(UTC))
    t.reconciler.readings = {}
    t.reconciler.last_ok = datetime.now(UTC)
    for v in (K, P):
        t.reconciler.readings[v] = SimpleNamespace(spendable=D(100), positions_value=D(0),
                                                   started_at=datetime.now(UTC))
    ex.journal = t.journal
    t.behind = t.gate(lambda: None)
    return t, db, sent


async def test_a_live_trade_is_journaled_tracked_and_announced_with_fresh_cash(tmp_path):
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, sent = live_trader(books, tmp_path)

    async def read_cash(plan):
        return {K: D("97.91"), P: D("47.41")}

    t.read_cash = read_cash
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    [(status,)] = db.execute("SELECT status FROM trades").fetchall()
    assert status == "hedged"
    assert t.reconciler.expected == {(K, "KX"): D(5), (P, "pm"): D(-5)}
    [(title, body)] = sent
    assert title == "MoneyMaker live: 5 ct hedged +$0.32"
    lines = body.splitlines()
    assert lines[1] == "at 4:00:01 AM PT"
    del lines[1]
    assert lines[1:5] == [
        "Polymarket NO 5 ct at 50¢", "Kalshi YES 5 ct at 40¢", "planned 5 ct, expected +$0.32",
        "fees $0.18 · net +$0.32"]
    # latency: signal age and start delay, each order's answer (and book) time, the total
    assert lines[5].startswith("timing: signal 1000 ms old, start +")
    assert lines[6].startswith("  Polymarket ") and lines[6].endswith(")")
    assert lines[7].startswith("  Kalshi ") and lines[8].startswith("  total ")
    assert lines[9:] == ["", "cash left", "  Kalshi $97.91 (-$2.09)",
                         "  Polymarket $47.41 (-$2.59)", "  total $145.32 (-$4.68)"]
    assert max(len(line) for line in [title, *lines]) <= 40


async def test_a_failed_cash_read_falls_back_to_an_estimate(tmp_path):
    """Without a fresh read, cash is the last position check's balance minus this trade's
    spend: Kalshi $100 - $2.09, PM $100 - $2.59."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, sent = live_trader(books, tmp_path)

    async def broken(plan):
        raise RuntimeError("429")

    t.read_cash = broken
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    assert sent[0][1].endswith(
        "cash left (estimated)\n  Kalshi $97.91 (-$2.09)\n  Polymarket $97.41 (-$2.59)\n"
        "  total $195.32 (-$4.68)")


async def test_a_slow_cash_read_does_not_hold_up_the_next_trade(tmp_path):
    import asyncio

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, sent = live_trader(books, tmp_path)
    gate = asyncio.Event()

    async def slow(plan):
        await gate.wait()
        return {K: D(1), P: D(2)}

    t.read_cash = slow
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await asyncio.gather(*list(t.tasks))
    assert not t.tasks and t.alerts and not sent
    gate.set()
    await t.drain()
    assert "  Kalshi $1.00 (-$2.09)\n  Polymarket $2.00 (-$2.59)\n  total $3.00 (-$4.68)" \
        in sent[0][1]


async def test_a_first_leg_that_fills_nothing_sends_a_short_no_fill_alert(tmp_path):
    """A first leg that buys nothing moves no money; its alert says what was sent, the limit,
    the venue's answer time and why, in lines that fit a phone, and it does not count toward
    the trade cap."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, sent = live_trader(books, tmp_path, trade_cap=1)
    edge = live_edge(books)
    books["pm"].replace([(D("0.30"), D(100))], [(D("0.31"), D(100))])  # PM NO now costs 0.70
    t.on_edge(pair(), edge, T0, T0 + timedelta(seconds=1))
    await t.drain()
    [(status,)] = db.execute("SELECT status FROM trades").fetchall()
    assert status == "no_fill"
    assert sent == []  # no-fills go out as one summary an hour
    [(_, lines, _paper)] = t.no_fills.entries
    lines = list(lines)
    assert lines[1] == "at 4:00:01 AM PT"
    del lines[1]
    assert lines[1] == "Polymarket NO 5 ct up to 50¢: none filled"
    assert lines[2].startswith("answered in ") and "(book " in lines[2]
    assert lines[3] == "expected +$0.32 · no money moved"
    assert lines[4] == "first leg did not fill: best 0.70 (100 ct) beyond limit 0.50"
    assert t.filled == 0 and t.executor.risk.halted() is None
    t.flush_no_fills(datetime.now(UTC))
    assert sent == []  # its hour is not over
    t.flush_no_fills(datetime.now(UTC) + timedelta(hours=1))
    [(title, body)] = sent
    assert title.startswith("MoneyMaker live: 1 no-fill, ") and title.endswith(" PT")
    assert "Polymarket NO 5 ct up to 50¢" in body and not t.no_fills.entries


def dry_trader(books, tmp_path, kalshi_cash, pm_cash, **kw):
    """Returns a dry-run trader with virtual cash starting at the given amounts."""
    t, db, sent = live_trader(books, tmp_path, mode="dry-run", **kw)
    t.cash_db, t.cash_table, t.cash_since = db, "dry_trades", T0 - timedelta(hours=1)
    t.start_cash = {K: D(kalshi_cash), P: D(pm_cash)}
    return t, db, sent


async def test_dry_run_spends_virtual_cash_and_expects_no_real_positions(tmp_path):
    """A dry-run trade takes its legs' cost from the virtual cash at once: Kalshi
    $20 - $2.09, PM $20 - $2.59."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, sent = dry_trader(books, tmp_path, 20, 20)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    assert db.execute("SELECT count(*) FROM dry_trades").fetchone()[0] == 1
    assert t.reconciler.expected == {}
    [(title, body)] = sent
    assert title == "MoneyMaker dry-run: 5 ct hedged +$0.32"
    # The trade's cost and fees leave each venue now; its payout comes only at settlement.
    assert body.endswith("cash left (dry-run, virtual)\n  Kalshi $17.91 (-$2.09)\n"
                         "  Polymarket $17.41 (-$2.59)\n  total $35.32 (-$4.68)")
    assert t.status_lines(T0) == ["  Kalshi $17.91 (-$2.09)", "  Polymarket $17.41 (-$2.59)"]
    assert max(len(line) for line in body.splitlines()) <= 40
    assert t.cash() == {K: D("17.91"), P: D("17.41")}


async def test_dry_run_settlement_pays_the_winning_venue(tmp_path):
    """When the markets settle NO, the PM NO leg pays $5 on PM and the Kalshi YES leg nothing,
    so the cash moves toward PM as it would in real accounts."""
    from moneymaker.execution.settlement import SETTLE_SCHEMA

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, _ = dry_trader(books, tmp_path, 20, 20)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    assert t.held == {K: D("2.09"), P: D("2.59")}
    db.executescript(SETTLE_SCHEMA.format(table="dry_trade_settlements"))
    db.execute("INSERT INTO dry_trade_settlements VALUES (1, 'no', 'no', 5, 0.32, 'x')")
    t.recount()
    assert t.cash() == {K: D("17.91"), P: D("22.41")}
    assert t.held == {K: D(0), P: D(0)}


async def test_dry_run_runs_out_of_kalshi_cash_and_says_so(tmp_path):
    """With $3 virtual on Kalshi and nothing settling, trades shrink, then stop, and the phone
    gets the urgent cash alert, as it would live."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, sent = dry_trader(books, tmp_path, 3, 100)
    t.watch = BalanceWatch(db, "dry_trades", t.executor.treasury, D(10),
                           notify=lambda *a, **k: sent.append(a), label=" dry-run")
    t.on_sizing = t.sizing_hook
    for i in range(4):
        t.on_edge(pair(), live_edge(books), T0 + timedelta(minutes=i),
                  T0 + timedelta(minutes=i, seconds=1))
        await t.drain()
    sizes = [r[0] for r in db.execute("SELECT planned FROM dry_trades ORDER BY id")]
    statuses = [r[0] for r in db.execute("SELECT status FROM dry_trades ORDER BY id")]
    # $2.69 usable after the buffer fits one full trade ($2.09 on Kalshi), then one contract,
    # then nothing.
    assert sizes[:2] == [5.0, 1.0] and statuses == ["hedged", "hedged", "refused", "refused"]
    assert "cash_kalshi" in db.execute(
        "SELECT reason FROM dry_trades ORDER BY id DESC").fetchone()[0]
    assert t.cash()[K] < D(1)
    assert any("Kalshi cash is limiting trades" in a[0] for a in sent)


async def test_sizing_uses_the_real_balances(tmp_path):
    """$1.80 free on Kalshi (after the 10% buffer of $2) fits 4 legs at about $0.42, fewer
    than the 5 the limits allow."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, _ = live_trader(books, tmp_path)
    t.reconciler.readings[K] = SimpleNamespace(spendable=D("2.00"), positions_value=D(0),
                                               started_at=datetime.now(UTC))
    seen = []
    t.on_sizing = lambda p, s, d: seen.append(s)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    assert seen[0].binding == "cash_kalshi" and seen[0].contracts == 4
    [(planned,)] = db.execute("SELECT planned FROM trades").fetchall()
    assert planned == float(seen[0].contracts)


async def test_trades_wait_while_positions_are_unreconciled(tmp_path):
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, _ = live_trader(books, tmp_path)
    t.reconciler.last_ok = None
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    [(status, reason)] = db.execute("SELECT status, reason FROM trades").fetchall()
    assert status == "refused" and "not yet reconciled" in reason


async def test_the_trade_cap_halts_after_n_trades(tmp_path):
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, _ = live_trader(books, tmp_path, trade_cap=1)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    assert "trade cap reached: 1 live trades filled" in t.executor.risk.halted()


async def test_one_trade_at_a_time(tmp_path):
    """While a trade is in flight a new edge is skipped and its episode is not used up."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, _ = live_trader(books, tmp_path)
    t.tasks.add(object())
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    assert not t.traded


def test_twins_pair_each_trade_with_the_paper_trade_of_the_same_moment():
    db = sqlite3.connect(":memory:")
    live, paper = TradeJournal(db, "trades"), TradeJournal(db, "paper_trades")
    from moneymaker.execution.executor import LegPlan

    plan = PairPlan(LegPlan(KM, Side.YES, D("0.40")), LegPlan(PM, Side.NO, D("0.50")),
                    "K-YES + PM-NO", D(1), D("0.05"), "auto_approved", 0.1, NOW)
    r = TradeResult("hedged", first=P)
    r.leg1.add(D(1), D("0.50"), D("0.02"), "a")
    r.leg2.add(D(1), D("0.40"), D("0.02"), "b")
    r.locked_net = D("0.06")
    live.record(plan, r)
    paper.record(plan, r)
    later = PairPlan(plan.kalshi, plan.pm, plan.label, D(1), D("0.05"), "auto_approved", 0.1,
                     NOW + timedelta(seconds=1))
    live.record(later, r)
    rows = twin_rows(db, "trades", NOW - timedelta(hours=1))
    assert rows[0]["paper"]["status"] == "hedged" and rows[1]["paper"] is None


def test_monitor_gives_edges_to_the_live_trader_first_and_shows_it_in_status(monkeypatch,
                                                                            tmp_path):
    """Dry-run attaches after paper and shadow but trades each edge before them, journals to
    dry_trades through venues that never send, and adds its line to the status."""
    from test_monitor import Clock

    from moneymaker.execution.paper import AutoTrader
    from moneymaker.matching.store import MatchStore
    from moneymaker.monitor import (
        Monitor,
        PhoneUpdates,
        attach_live_trader,
        attach_paper_trader,
        status_lines,
    )

    monkeypatch.chdir(tmp_path)
    seen = []
    monkeypatch.setattr(AutoTrader, "on_edge", lambda self, *a: seen.append(self))
    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    s = settings(auto_trading="dry-run", paper_min_signal_age_s=0.04,
                 paper_shadow_min_signal_age_s=0.15, paper_late_min_signal_age_s=0.15)
    main = attach_paper_trader(mon, store, s)
    shadow = attach_paper_trader(mon, store, s, shadow=True)
    updates = PhoneUpdates(None, tmp_path / "status.txt", 3600)
    live = attach_live_trader(mon, store, s, FakeClient(K), FakeClient(P), updates)
    mon.on_edge("pair", "edge", "start", "now")
    assert seen == [live, main, shadow]
    assert live.record.__self__.table == "dry_trades"
    assert all(isinstance(v, DryRunVenue) for v in live.executor.venues.values())
    assert live.max_in_flight == 3 and live.late_age_s == 0.15
    assert live.executor.risk.halt_path.name == "HALT.dry"
    summary = {"episodes": 0, "filtered_episodes": 0, "min_seconds": 2.0,
               "filtered_total_net": 0.0}
    lines = status_lines(mon, summary, datetime.now(UTC))
    assert lines[2:5] == ["", "DRY-RUN (since " + lines[3][15:], "  0 trades · +$0.00 (exp +$0.00)"]
    assert lines[3].startswith("DRY-RUN (since ")


@pytest.mark.parametrize("ticker, name", [
    ("KXBTC15M-26DEC211215-15", "BTC 15-min up/down · closes 9:15 AM PT"),
    ("KXSOL15M-26DEC211215-15", "SOL 15-min up/down · closes 9:15 AM PT"),
])
def test_alerts_name_markets_by_asset_and_pacific_close(ticker, name):
    from moneymaker.execution.executor import LegPlan
    from moneymaker.execution.live import market_name

    km = KM.model_copy(update={"venue_market_id": ticker,
                               "close_time": datetime(2026, 12, 21, 17, 15, tzinfo=UTC)})
    plan = PairPlan(LegPlan(km, Side.YES, D("0.4")), LegPlan(PM, Side.NO, D("0.5")), "l", D(1),
                    D(0), "s", 0.1, NOW)
    assert market_name(plan) == name


@pytest.mark.parametrize("ticker, day, name", [
    ("KXBTC15M-26DEC211215-15", False, "BTC 15-min up/down · closes 9:15 AM PT"),
    ("KXETH15M-26DEC211230-30", True, "ETH 15-min up/down · closes Dec 21 9:30 AM PT"),
    ("KXBTCD-26DEC1317-T47999.99", False, "BTC daily above $47,999.99 · closes 2 PM PT"),
    ("something-else", False, "something-else"),
])
def test_kalshi_tickers_read_as_plain_names(ticker, day, name):
    from moneymaker.names import market_label

    assert market_label(ticker, day=day) == name


def test_unhedged_exposure_adds_up_across_trades_in_flight(tmp_path):
    """Each trade in flight holds its first leg's exposure under its own key; the open cap
    counts them all, and a hedged trade never clears what another trade left unhedged."""
    lim = RiskLimits(max_unhedged_notional=D(10), max_open_unhedged_notional=D(20))
    r = RiskManager(lim, tmp_path / "HALT")

    def check(first_leg):
        return r.check(status="approved_equivalent", signal_age_s=5, contracts=D(1),
                       notional=D(1), first_leg_notional=D(first_leg), edge_per_contract=D(1),
                       now=T0)

    assert check(9) is None
    r.note_exposure("a", D(9))
    assert check(9) is None
    r.note_exposure("b", D(9))
    assert r.unhedged == 18
    assert check(9) == "first legs in flight $18.00 + $9.00 would exceed $20"
    assert check(2) is None
    r.end_exposure("a")
    assert check(9) is None
    r.leave_unhedged(D(3))
    r.end_exposure("b")
    assert r.unhedged == 3 and r.left == 3 and r.halted() is None
    r.leave_unhedged(D(8))
    assert r.halted() == "unhedged $11.00 exceeds $10"


def test_live_limits_cap_open_unhedged_at_the_per_trade_cap_times_trades_in_flight():
    """By default three trades in flight may hold three first legs' worth."""
    s = Settings(_env_file=None, live_max_unhedged_notional=D(10), live_max_in_flight=3)
    assert live_limits(s).max_open_unhedged_notional == 30
    s = Settings(_env_file=None, live_max_open_unhedged_notional=D(12))
    assert live_limits(s).max_open_unhedged_notional == 12


async def test_two_trades_run_at_once_and_each_holds_its_exposure_until_done(tmp_path):
    """Two executions overlap on one executor; while both are in flight the risk manager
    holds both first legs, and both are released when they end."""
    import asyncio

    from test_executor import FakeVenue, ack, executor, plan

    seen = []

    class Slow(FakeVenue):
        async def place_order(self, req):
            seen.append(dict(ex.risk.open))
            await asyncio.sleep(0.01)
            return await super().place_order(req)

    pm = Slow(P, [ack(P, "4", "0.50", "0.10"), ack(P, "4", "0.50", "0.10")])
    kalshi = Slow(K, [ack(K, "4", "0.45", "0.07"), ack(K, "4", "0.45", "0.07")])
    ex = executor(kalshi, pm, tmp_path, max_open_unhedged_notional=D(10))
    a, b = await asyncio.gather(ex.execute(plan()), ex.execute(plan()))
    assert a.status == b.status == "hedged"
    assert max(len(s) for s in seen) == 2
    assert ex.risk.open == {} and ex.risk.unhedged == 0


def test_dry_run_keeps_reservations_of_trades_still_in_flight(tmp_path):
    """Virtual cash counts only journaled trades, so a refresh while another trade is in
    flight must keep that trade's reservations; with nothing in flight they are dropped."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, _ = dry_trader(books, tmp_path, 20, 20)
    treasury = t.executor.treasury
    now = datetime.now(UTC)
    t.inflight[1] = now - timedelta(seconds=1)
    treasury.reserve("leg1", P, D(5), now - timedelta(milliseconds=500))
    t.refresh_treasury(now)
    assert treasury.reserved(P) == 5
    del t.inflight[1]
    t.refresh_treasury(now + timedelta(seconds=1))
    assert treasury.reserved(P) == 0


def test_dry_run_cash_counts_from_dry_run_since_across_restarts(monkeypatch, tmp_path):
    """With DRY_RUN_SINCE set, a monitor started later still counts the dry-run trades
    journaled since then, and the status names that start."""
    from test_monitor import Clock

    from moneymaker.matching.store import MatchStore
    from moneymaker.monitor import Monitor, PhoneUpdates, attach_live_trader, status_lines

    monkeypatch.chdir(tmp_path)
    store = MatchStore(":memory:")
    since = datetime(2026, 12, 21, 19, 51, 34, tzinfo=UTC)
    journal = TradeJournal(store.db, "dry_trades")
    detail = {"first": "polymarket_us", "plan": {"kalshi": ["yes"], "pm": ["no"]},
              "leg1": {"contracts": "10", "cost": "4.60", "fees": "0.17"},
              "leg2": {"contracts": "10", "cost": "4.30", "fees": "0.10"},
              "unwound": {"contracts": "0", "cost": "0", "fees": "0"}}
    for at in (since - timedelta(minutes=5), since + timedelta(hours=2)):
        store.db.execute(
            "INSERT INTO dry_trades (started_at, kalshi_id, pm_id, label, status, reason, "
            "planned, expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
            "(?, 'KX', 'pm', 'L', 'hedged', '', 10, 0.8, 0.83, 0, 0, ?)",
            (at.isoformat(timespec="milliseconds"), json.dumps(detail)))
    assert journal.table == "dry_trades"
    mon = Monitor(store, clock=Clock())
    s = settings(auto_trading="dry-run", dry_run_kalshi_cash=D(150), dry_run_pm_cash=D(75),
                 dry_run_since=since)
    live = attach_live_trader(mon, store, s, FakeClient(K), FakeClient(P),
                              PhoneUpdates(None, tmp_path / "status.txt", 3600))
    assert live.cash_since == since and live.watch.since == since
    live.recount()
    # Only the trade after since: PM paid $4.77, Kalshi $4.40.
    assert live.moved == {K: D("-4.40"), P: D("-4.77")}
    mon.paper_active = True
    lines = status_lines(mon, {"episodes": 0, "filtered_episodes": 0, "min_seconds": 2.0,
                               "filtered_total_net": 0.0}, since + timedelta(hours=3))
    assert "DRY-RUN (since 11:51 AM)" in lines
    assert "  1 trades · +$0.83 (exp +$0.80)" in lines


async def test_refresh_recount_off_the_loop_credits_settlements_but_never_overwrites_newer(
        tmp_path, monkeypatch):
    """The refresh's recount reads the journal on a worker thread; a recount made on the loop
    meanwhile (after a trade) saw newer rows, so the worker's older read is dropped."""
    import moneymaker.matching.store as store_mod
    from moneymaker.execution.settlement import SETTLE_SCHEMA

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, _ = dry_trader(books, tmp_path, 20, 20)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    db.executescript(SETTLE_SCHEMA.format(table="dry_trade_settlements"))
    db.execute("INSERT INTO dry_trade_settlements VALUES (1, 'no', 'no', 5, 0.32, 'x')")
    db.commit()
    await t.recount_off_loop()
    assert t.cash() == {K: D("17.91"), P: D("22.41")} and t.held == {K: D(0), P: D(0)}

    real = store_mod.run_read_only

    async def racing(conn, work):
        out = await real(conn, work)
        t.moved = {K: D(1), P: D(1)}   # a loop recount after a trade lands meanwhile
        t.recounts += 1
        return out

    monkeypatch.setattr(store_mod, "run_read_only", racing)
    await t.recount_off_loop()
    assert t.moved == {K: D(1), P: D(1)}


# --- a PM 15-minute market lists its close 30 minutes after its window ------------------------

def test_a_pair_settles_at_its_earlier_close():
    """Both legs settle when the window ends, even though PM lists a close 30 minutes later."""
    from types import SimpleNamespace

    from moneymaker.execution.live import pair_close, watched_closes

    end = NOW + timedelta(minutes=5)
    assert pair_close(end, end + timedelta(minutes=30)) == end
    assert pair_close(None, end) == end and pair_close(None, None) is None
    late = end + timedelta(minutes=30)
    p = SimpleNamespace(kalshi=SimpleNamespace(venue_market_id="KX", close_time=end),
                        pm=SimpleNamespace(venue_market_id="pm", close_time=late))
    assert watched_closes([p]) == {(K, "KX"): end, (P, "pm"): end}


async def test_a_hedged_trade_settled_at_the_window_end_does_not_halt(tmp_path):
    """The 2026-12-22 halt: a hedged trade's window closed at 10:30 and both venues settled it
    at once, while PM's market listed 11:00. The check went on comparing PM until 11:01, saw 0
    held against -5 expected and halted. Now both legs stop being compared after the window."""
    from moneymaker.execution.executor import LegPlan

    end = NOW + timedelta(minutes=1)
    km = KM.model_copy(update={"close_time": end})
    pm = PM.model_copy(update={"close_time": end + timedelta(minutes=30)})
    plan = PairPlan(LegPlan(km, Side.YES, D("0.67")), LegPlan(pm, Side.NO, D("0.28")),
                    "K-YES + PM-NO", D(5), D("0.05"), "auto_approved", 0.15, NOW)
    from types import SimpleNamespace

    from moneymaker.execution.live import watched_closes

    clock = [NOW]
    r, sent = reconciler(tmp_path, clock=lambda: clock[0],
                         scope=watched_closes([SimpleNamespace(kalshi=km, pm=pm)]))
    r.add(detail(n1="5", n2="5"), plan, NOW)
    assert r.closes[(P, pm.venue_market_id)] == end
    clock[0] = end + timedelta(seconds=90)  # both venues have settled and hold nothing
    assert await r.check() == [] and await r.check() == []
    assert not r.risk.halted() and not sent


async def test_a_trade_just_before_close_does_not_halt_when_the_venue_clears_it(tmp_path):
    """The second 2026-12-22 halt: a trade hedged 8 s before close, and Kalshi showed 0 held
    8 s after close. Positions are compared only until close, so it does not halt."""
    from types import SimpleNamespace

    from moneymaker.execution.executor import LegPlan
    from moneymaker.execution.live import watched_closes

    end = NOW + timedelta(seconds=8)
    km = KM.model_copy(update={"close_time": end})
    pm = PM.model_copy(update={"close_time": end + timedelta(minutes=30)})
    plan = PairPlan(LegPlan(km, Side.NO, D("0.11")), LegPlan(pm, Side.YES, D("0.87")),
                    "K-NO + PM-YES", D(1), D("0.003"), "auto_approved", 0.15, NOW)
    clock = [NOW]
    r, sent = reconciler(tmp_path, clock=lambda: clock[0],
                         p=FakeClient(P, positions=[pos(P, pm.venue_market_id, 1)]),
                         scope=watched_closes([SimpleNamespace(kalshi=km, pm=pm)]))
    r.add(detail("no", "yes", "1", "1"), plan, NOW)
    clock[0] = end + timedelta(seconds=8)  # Kalshi has cleared its leg; PM still shows its
    assert await r.check() == [] and await r.check() == []
    assert not r.risk.halted() and not sent


async def test_positions_are_still_compared_right_up_to_close(tmp_path):
    """A difference before close still halts."""
    end = NOW + timedelta(seconds=10)
    r, _ = reconciler(tmp_path, k=FakeClient(K), scope={(K, "KX"): end})
    r.expected = {(K, "KX"): D(-1)}
    await r.check()
    await r.check()
    assert "venue holds 0, bot expects -1" in r.risk.halted()


# --- resume alerts ------------------------------------------------------------------------------

def test_the_first_good_check_after_a_start_sends_the_resume_alert(tmp_path):
    t, _, sent = live_trader({}, tmp_path)
    t.watch_resume(datetime.now(UTC))
    assert sent == [("MoneyMaker: trading resumed", "Was stopped: the monitor (re)started")]
    t.watch_resume(datetime.now(UTC))
    assert len(sent) == 1  # only once


def test_a_halt_ending_sends_the_resume_alert_with_its_reason(tmp_path):
    t, _, sent = live_trader({}, tmp_path)
    t.watch_resume(datetime.now(UTC))
    (tmp_path / "HALT").write_text("paused by hand\n")
    t.watch_resume(datetime.now(UTC))
    assert len(sent) == 1  # halting itself is not a resume
    (tmp_path / "HALT").unlink()
    t.watch_resume(datetime.now(UTC))
    assert sent[-1] == ("MoneyMaker: trading resumed", "Was stopped: halted: paused by hand")


def test_stale_position_checks_recovering_send_the_resume_alert(tmp_path):
    t, _, sent = live_trader({}, tmp_path)
    t.watch_resume(datetime.now(UTC))
    t.reconciler.last_ok = datetime.now(UTC) - timedelta(seconds=500)
    t.watch_resume(datetime.now(UTC))
    t.reconciler.last_ok = datetime.now(UTC)
    t.watch_resume(datetime.now(UTC))
    assert len(sent) == 2 and "positions last reconciled 500 s ago" in sent[-1][1]


def test_a_position_difference_being_checked_again_does_not_alert(tmp_path):
    """A one-check difference holds trades for about 30 s; it is not a stop worth an alert."""
    t, _, sent = live_trader({}, tmp_path)
    t.watch_resume(datetime.now(UTC))
    t.reconciler.strikes = {"pos:x": 1}
    t.watch_resume(datetime.now(UTC))
    t.reconciler.strikes = {}
    t.watch_resume(datetime.now(UTC))
    assert len(sent) == 1


def test_a_slow_venue_pause_ending_calls_on_resume():
    async def go():
        clk = FakeClock()
        reads = iter([50.0, 60.0, 40.0])

        async def check():
            return next(reads)

        resumed = []
        pause = SlowVenuePause(health={P: check}, clock=lambda: clk.now, sleep=clk.sleep,
                               on_resume=lambda v, why: resumed.append((v, why)))
        pause.note(None, timed(80, 20, "leg1: polymarket_us: rejected: Max Delay Exceeded"), NOW)
        await _settle(pause)
        assert resumed == [(P, "Polymarket rejected an order for latency")]
    asyncio.run(go())


def test_a_timed_pause_ending_calls_on_resume_once():
    resumed = []
    pause = SlowVenuePause(max_ack_ms=1000, window=5, pause_s=300,
                           on_resume=lambda v, why: resumed.append(v))
    for i in range(5):
        pause.note(None, timed(1500, 20), NOW + timedelta(seconds=i))
    assert pause.reason(NOW + timedelta(seconds=6)) and not resumed
    assert pause.reason(NOW + timedelta(seconds=400)) is None
    assert pause.reason(NOW + timedelta(seconds=401)) is None
    assert resumed == [P]


def test_the_trader_turns_a_venue_resume_into_an_alert(tmp_path):
    t, _, sent = live_trader({}, tmp_path)
    t.venue_resumed(P, "Polymarket order round trips p90 1,500 ms (limit 1000 ms)")
    assert sent[-1][0] == "MoneyMaker: trading resumed" and "Polymarket answers" in sent[-1][1]


def test_a_restart_while_halted_names_the_halt_when_trading_resumes(tmp_path):
    (tmp_path / "HALT").write_text("trade cap reached\n")
    t, _, sent = live_trader({}, tmp_path)
    t.watch_resume(datetime.now(UTC))
    assert sent == []
    (tmp_path / "HALT").unlink()
    t.watch_resume(datetime.now(UTC))
    assert sent == [("MoneyMaker: trading resumed",
                     "Was stopped: the monitor (re)started; halted: trade cap reached")]


def test_paper_lines_show_only_paper_after_its_pm_clock_check():
    from moneymaker.execution.live import paper_lines

    corrected = {"status": "no_fill", "contracts": D(0), "net": D(0), "reason": "",
                 "clock": {"contracts": "0", "paper_contracts": "5", "late_ms": 412.0,
                           "unseen": True},
                 "was": {"status": "hedged", "contracts": D(5), "net": D("0.32")}}
    assert paper_lines(corrected) == ["paper: no fill"]
    agrees = {"status": "hedged", "contracts": D(5), "net": D("0.32"), "reason": "",
              "clock": {"contracts": "5", "paper_contracts": "5", "late_ms": 30.0,
                        "unseen": False}}
    assert paper_lines(agrees) == ["paper: filled 5 ct +$0.32"]
    refused = {"status": "refused", "contracts": D(0), "net": D(0),
               "reason": "edge 0.0084/ct is below 0.01"}
    assert paper_lines(refused) == ["paper: refused"]
    assert paper_lines(None, missing="no attempt") == ["paper: no attempt"]


async def test_live_alerts_wait_for_the_paper_twin_and_show_it(tmp_path):
    """Both the trade alert and the no-fill alert carry the paper trade on the same signal,
    found by the episode, once paper has it."""
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, sent = live_trader(books, tmp_path)
    loop = asyncio.get_running_loop()
    futures = {}

    def twin(episode):
        return futures.setdefault(episode, loop.create_future())

    t.twin = twin
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await asyncio.gather(*list(t.tasks))
    assert not sent  # the alert waits for paper
    [fut] = futures.values()
    assert list(futures) == [(pair().key, T0)]
    fut.set_result({"status": "hedged", "contracts": D(5), "net": D("0.30"), "reason": ""})
    await t.drain()
    [(_, body)] = sent
    assert "paper: filled 5 ct +$0.30" in body.splitlines()

    t2, _, sent2 = live_trader(books, tmp_path)
    t2.twin, t2.twin_wait_s = (lambda ep: None), 0.01
    edge = live_edge(books)
    books["pm"].replace([(D("0.30"), D(100))], [(D("0.31"), D(100))])
    t2.on_edge(pair(), edge, T0, T0 + timedelta(seconds=1))
    await t2.drain()
    assert sent2 == []
    t2.flush_no_fills(datetime.now(UTC) + timedelta(hours=1))
    [(title, body)] = sent2
    assert "no-fill" in title and body.endswith("· no attempt")
    assert "paper on the same signals: no attempt 1" in body


def test_the_resume_alert_goes_to_every_topic_when_notify_all_is_set(tmp_path):
    t, _, sent = live_trader({}, tmp_path)
    both = []
    t.notify_all = lambda *a, **k: both.append(a)
    t.watch_resume(datetime.now(UTC))
    t.venue_resumed(P, "slow")
    assert [a[0] for a in both] == ["MoneyMaker: trading resumed"] * 2 and sent == []


def test_no_fills_are_summarized_once_their_pacific_hour_is_over():
    """No-fills should collect into one message per clock hour: counts by asset and by
    paper's result, then a line each, capped at NO_FILL_LINES."""
    from moneymaker.execution.live import NO_FILL_LINES, NoFillDigest

    d = NoFillDigest()
    at = datetime(2026, 12, 24, 18, 41, 38, tzinfo=UTC)  # 10:41:38 AM PT
    btc = ["BTC 15-min up/down · closes 10:45 AM PT", "at 10:41:38 AM PT",
           "Polymarket NO 5 ct up to 22¢: none filled"]
    d.add(at, btc, ["paper: no fill"])
    d.add(at + timedelta(minutes=5), ["ETH 15-min up/down", "at", "Kalshi YES 5 ct up to 40¢"],
          ["paper: filled 5 ct +$0.30"])
    assert d.due(datetime(2026, 12, 24, 18, 59, tzinfo=UTC)) is None
    title, body = d.due(datetime(2026, 12, 24, 19, 0, 5, tzinfo=UTC))
    assert title == "MoneyMaker live: 2 no-fills, 10 AM-11 AM PT"
    lines = body.splitlines()
    assert lines[0] == "BTC 1 · ETH 1 · no money moved"
    assert lines[1] == "paper on the same signals: no fill 1, filled 1"
    assert lines[2] == "10:41:38 BTC Polymarket NO 5 ct up to 22¢ · no fill"
    assert d.entries == [] and d.due(datetime(2026, 12, 24, 21, tzinfo=UTC)) is None
    for _ in range(NO_FILL_LINES + 3):
        d.add(at, btc, [])
    _, body = d.due(at + timedelta(hours=1))
    assert body.splitlines()[-1] == "...and 3 more" and "not known 28" in body


async def test_a_live_trade_journals_the_market_speed_at_its_decision(tmp_path):
    from moneymaker.speed import METRICS, SpeedTape

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, db, _ = live_trader(books, tmp_path)
    t.speed = SpeedTape()
    decided = T0 + timedelta(seconds=1)
    monitor_books = {("kalshi", "KX"): books["KX"], ("pm", "pm"): books["pm"]}
    for i in range(9):
        t.speed.sample(decided.timestamp() - 2 + i * 0.25, {("KX", "pm"): pair()},
                       monitor_books)
    t.on_edge(pair(), live_edge(books), T0, decided)
    await t.drain()
    [(detail,)] = db.execute("SELECT detail FROM trades").fetchall()
    speed = json.loads(detail)["speed"]
    assert set(speed) == set(METRICS) and speed["k_vol_5s"] == 0.0
