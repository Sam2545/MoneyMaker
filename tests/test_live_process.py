from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

from test_autoapprove import ETH_K, ETH_P, market
from test_monitor import Clock, kalshi_book, monitored, pm_book

from moneymaker.config import Settings
from moneymaker.live_process import PairWatch, process_settings, read_pairs
from moneymaker.matching.store import MatchStore, Routed
from moneymaker.models import MarketStatus
from moneymaker.monitor import Monitor

NOW = datetime(2026, 11, 5, 20, 0, tzinfo=UTC)


def stored_pair(store, *, k_status=MarketStatus.OPEN, close=None, routed_status="auto_approved",
                pm_id=ETH_P):
    k = market(ETH_K).model_copy(update={"status": k_status, "close_time": close})
    p = market(pm_id).model_copy(update={"status": MarketStatus.OPEN, "close_time": close})
    store.put_markets([k, p])
    store.upsert_routed(ETH_K, pm_id, "h", 1.0, Routed(routed_status, "equivalent", "same"))


def test_read_pairs_finds_open_approved_pairs_from_the_monitors_stored_markets():
    store = MatchStore(":memory:")
    stored_pair(store, close=datetime.now(UTC) + timedelta(minutes=10))
    pairs = read_pairs(store.db, None, datetime.now(UTC))
    assert [p.key for p in pairs] == [(ETH_K, ETH_P)]
    assert pairs[0].status == "auto_approved" and pairs[0].routed.polarity == "same"


def test_read_pairs_skips_closed_unapproved_stale_and_unmatched_pairs():
    now = datetime.now(UTC)
    store = MatchStore(":memory:")
    stored_pair(store, close=now - timedelta(seconds=1))
    assert read_pairs(store.db, None, now) == []
    stored_pair(store, k_status=MarketStatus.CLOSED, close=now + timedelta(minutes=5))
    assert read_pairs(store.db, None, now) == []
    stored_pair(store, close=now + timedelta(minutes=5), routed_status="rejected")
    assert read_pairs(store.db, None, now) == []
    stored_pair(store, close=now + timedelta(minutes=5))
    assert read_pairs(store.db, "btc", now) == []
    assert len(read_pairs(store.db, "eth", now)) == 1
    # Snapshots the matcher has not rewritten for over an hour are not trusted as open.
    assert read_pairs(store.db, None, now + timedelta(hours=2)) == []


def test_pairs_are_reread_fast_while_a_watched_market_has_closed():
    w = PairWatch(every_s=5, fast_s=1, last_at=100.0)
    open_pair = monitored()
    assert not w.due([open_pair], NOW, 102.0)
    assert w.due([open_pair], NOW, 105.0)
    assert w.due([], NOW, 101.0)
    closed = monitored().__class__(
        market(ETH_K).model_copy(update={"close_time": NOW - timedelta(seconds=1)}),
        open_pair.pm, open_pair.status, open_pair.routed, "eth", "t")
    assert w.due([closed], NOW, 101.0)


def test_dry_run_settings_force_live_trading_off_and_can_replace_the_trade_cap():
    base = Settings(_env_file=None, live_trading=True, live_trade_cap=5, auto_trading="live")
    dry = process_settings(base, "dry-run", 0)
    assert dry.auto_trading == "dry-run" and dry.live_trading is False
    assert dry.live_trade_cap == 0
    live = process_settings(base, "live", None)
    assert live.live_trading is True and live.live_trade_cap == 5


def test_monitor_without_episode_recording_writes_no_opportunities():
    store = MatchStore(":memory:")
    clock = Clock()
    mon = Monitor(store, clock=clock, record_episodes=False)
    mon.set_pairs([monitored()])
    closed = []
    mon.close_listeners.append(closed.append)
    mon.on_book("kalshi", kalshi_book("0.40"))
    clock.advance(0.5)
    mon.on_book("pm", pm_book("0.50"))
    assert mon.tracker.open
    clock.advance(1)
    mon.on_book("pm", pm_book("0.40"))
    assert not mon.tracker.open and len(closed) == 1
    assert store.opportunities_between("0", "9") == []


async def test_a_reconciler_that_does_not_compare_never_halts_on_foreign_positions(tmp_path):
    from test_live import FakeClient, K, pos, reconciler

    from moneymaker.models import Side
    from moneymaker.portfolio import Order

    o = Order(K, "o1", None, "KX", Side.YES, "resting", D("0.4"), D(5), D(0), D(5), D(0), None)
    k = FakeClient(K, positions=[pos(K, "KX", 5)], orders=[o])
    r, sent = reconciler(tmp_path, k=k, compare=False)
    for _ in range(3):
        assert await r.check() == []
    assert not r.risk.halted() and r.last_ok is not None and r.readings and not sent
    r.compare = True
    await r.check()
    assert await r.check() and r.risk.halted()


async def test_the_matcher_thread_retries_once_after_a_dropped_connection(monkeypatch):
    import httpx

    from moneymaker.live_process import MatcherThread

    calls = []

    class Matcher:
        async def run(self, kalshi, pm, price):
            calls.append(price)
            if len(calls) == 1:
                raise httpx.RemoteProtocolError("Server disconnected")
            return "run"

    m = MatcherThread.__new__(MatcherThread)
    m.matcher, m.kalshi, m.pm = Matcher(), None, None
    assert await m._run() == "run" and calls == [False, False]
