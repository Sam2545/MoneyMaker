import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

from moneymaker.execution.journal import TradeJournal
from moneymaker.execution.settlement import (
    kalshi_result,
    pm_result,
    settle_paper,
    settle_trade,
    settled_totals,
)
from moneymaker.matching.store import MatchStore

NOW = datetime(2026, 12, 13, 8, tzinfo=UTC)


def detail(status="hedged", n="5", c1="2.84", f1="0.13", c2="1.85", f2="0.0816", nu="0",
           k_side="yes", pm_side="no"):
    return {"plan": {"kalshi": [k_side, "0.37"], "pm": [pm_side, "0.57"]}, "status": status,
            "first": "polymarket_us",
            "leg1": {"contracts": n, "cost": c1, "fees": f1},
            "leg2": {"contracts": n if status != "unwound" else "0", "cost": c2, "fees": f2},
            "unwound": {"contracts": nu, "cost": "0", "fees": "0"}}


def test_a_hedge_that_settles_once_makes_its_locked_net():
    s = settle_trade(1, detail(), "no", "no")
    assert s.payout == 5 and s.settled_net == D("0.0984")
    s = settle_trade(1, detail(), "yes", "yes")
    assert s.payout == 5 and s.settled_net == D("0.0984")


def test_a_hedge_whose_markets_disagree_loses_both_legs():
    s = settle_trade(1, detail(k_side="no", pm_side="yes"), "yes", "no")
    assert s.payout == 0 and s.settled_net == D("-4.9016")


def test_a_hedge_waits_for_both_results():
    assert settle_trade(1, detail(), "yes", None) is None


def test_an_unwound_trade_settles_at_its_realized_loss_without_results():
    d = detail(status="unwound", nu="5", c2="0", f2="0")
    d["realized_loss"] = 0.7
    s = settle_trade(1, d, None, None)
    assert s.payout == 0 and s.settled_net == D("-0.7")


def test_results_parse_only_final_markets():
    assert kalshi_result({"status": "finalized", "result": "yes"}) == "yes"
    assert kalshi_result({"status": "active", "result": ""}) is None
    sides = [{"long": True, "price": "0"}, {"long": False, "price": "1"}]
    assert pm_result({"status": "MARKET_STATUS_RESOLVED", "marketSides": sides}) == "no"
    assert pm_result({"status": "MARKET_STATUS_OPEN", "marketSides": sides}) is None


class Kalshi:
    async def _get(self, path, params):
        return {"markets": [{"ticker": t, "status": "finalized", "result": "yes"}
                            for t in params["tickers"].split(",")]}


class PM:
    def __init__(self):
        self.calls = 0

    async def _get(self, path, params):
        self.calls += 1
        return {"markets": [{"slug": params["slug"], "status": "MARKET_STATUS_RESOLVED",
                             "marketSides": [{"long": True, "price": "0"}]}]}


def add_trade(store, status, d, started):
    store.db.execute(
        "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, planned, "
        "expected_net, locked_net, realized_loss, unhedged, detail) VALUES (?, 'k', 'p', 'L', ?, "
        "'', 5, 0.1, 0.0984, 0, 0, ?)", (started.isoformat(), status, json.dumps(d)))


async def test_settle_paper_stores_closed_trades_once_and_totals_them(monkeypatch):
    import moneymaker.execution.settlement as st

    monkeypatch.setattr(st.asyncio, "sleep", lambda s: _noop())
    store = MatchStore(":memory:")
    TradeJournal(store.db, "paper_trades")
    add_trade(store, "hedged", detail(), NOW - timedelta(hours=2))
    add_trade(store, "hedged", detail(k_side="no", pm_side="yes"), NOW - timedelta(hours=1))
    add_trade(store, "refused", detail(), NOW - timedelta(hours=1))
    pm = PM()
    done = await settle_paper(store.db, Kalshi(), pm, NOW)
    assert [s.trade_id for s in done] == [1, 2]
    assert await settle_paper(store.db, Kalshi(), pm, NOW) == [] and pm.calls == 1
    t = settled_totals(store.db, NOW - timedelta(minutes=90))
    assert t == {"settled": 1, "settled_net": -4.9016, "reported_net": 0.0984,
                 "broken_hedges": 1}


async def _noop():
    return None


def test_due_trades_wait_for_close_and_give_up_two_weeks_after_it():
    from moneymaker.execution.settlement import due_trades
    from moneymaker.models import Market, MarketStatus, Venue

    store = MatchStore(":memory:")
    TradeJournal(store.db, "paper_trades")
    add_trade(store, "hedged", detail(), NOW - timedelta(days=20))

    def put(close):
        for venue, mid in ((Venue.KALSHI, "k"), (Venue.POLYMARKET_US, "p")):
            store.put_markets([Market(venue=venue, venue_market_id=mid, title="t", rules="r",
                                         status=MarketStatus.OPEN, close_time=close)])

    put(NOW + timedelta(days=30))
    assert due_trades(store.db, NOW, 10) == []
    put(NOW - timedelta(days=1))
    assert [r[0] for r in due_trades(store.db, NOW, 10)] == [1]
    put(NOW - timedelta(days=15))
    assert due_trades(store.db, NOW, 10) == []


async def test_settling_off_the_loop_stores_the_same_outcomes(monkeypatch, tmp_path):
    """settle_off_loop should settle a file database exactly as settle_paper does, writing
    through its own connection, and settle again nothing already settled."""
    import moneymaker.execution.settlement as st
    from moneymaker.execution.settlement import settle_off_loop

    monkeypatch.setattr(st.asyncio, "sleep", lambda s: _noop())
    store = MatchStore(tmp_path / "m.db")
    TradeJournal(store.db, "paper_trades")
    add_trade(store, "hedged", detail(), NOW - timedelta(hours=2))
    add_trade(store, "hedged", detail(k_side="no", pm_side="yes"), NOW - timedelta(hours=1))
    add_trade(store, "refused", detail(), NOW - timedelta(hours=1))
    store.db.commit()
    pm = PM()
    done = await settle_off_loop(store.db, Kalshi(), pm, NOW)
    assert [s.trade_id for s in done] == [1, 2]
    assert await settle_off_loop(store.db, Kalshi(), pm, NOW) == [] and pm.calls == 1
    t = settled_totals(store.db, NOW - timedelta(minutes=90))
    assert t == {"settled": 1, "settled_net": -4.9016, "reported_net": 0.0984,
                 "broken_hedges": 1}
    memory = MatchStore(":memory:")
    TradeJournal(memory.db, "paper_trades")
    add_trade(memory, "hedged", detail(), NOW - timedelta(hours=2))
    assert [s.trade_id for s in await settle_off_loop(memory.db, Kalshi(), PM(), NOW)] == [1]
    store.close()
