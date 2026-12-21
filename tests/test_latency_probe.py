import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

import pytest

from moneymaker.latency_probe import (
    CancelFailed,
    ProbeSummary,
    latest_paper_ms,
    paper_ms,
    pick_market,
    probe_venue,
    save,
)
from moneymaker.models import Side, Venue
from moneymaker.orderbook import OrderBook

T0 = datetime(2026, 12, 12, 12, tzinfo=UTC)


def test_candidates_start_with_last_runs_market_then_the_partner():
    from moneymaker.latency_probe import candidate_ids, last_markets

    pairs = [("k1", "p1"), ("k2", "p2"), ("k3", "p3")]
    assert candidate_ids(Venue.KALSHI, pairs, "k3") == ["k3", "k1", "k2"]
    assert candidate_ids(Venue.POLYMARKET_US, pairs, "p3", "k2") == ["p3", "p2", "p1"]
    assert candidate_ids(Venue.POLYMARKET_US, pairs, None, None) == ["p1", "p2", "p3"]
    db = sqlite3.connect(":memory:")
    save(db, ProbeSummary(Venue.KALSHI, "old", [1.0]), T0 - timedelta(hours=1))
    save(db, ProbeSummary(Venue.KALSHI, "new", [1.0]), T0)
    assert last_markets(db) == {Venue.KALSHI: "new"}


def test_paper_ms_rounds_the_median_to_the_nearest_5():
    assert paper_ms(152.3) == 150
    assert paper_ms(19.2) == 20
    assert paper_ms(49.6) == 50
    assert paper_ms(17.5) == 20
    assert paper_ms(150.0) == 150
    assert paper_ms(1.0) == 5


def test_latest_paper_ms_uses_the_newest_recent_row_per_venue():
    db = sqlite3.connect(":memory:")
    save(db, ProbeSummary(Venue.KALSHI, "k", [80.0, 82.0, 140.0]), T0 - timedelta(hours=2))
    save(db, ProbeSummary(Venue.KALSHI, "k", [120.0, 130.0, 125.0]), T0 - timedelta(hours=1))
    save(db, ProbeSummary(Venue.POLYMARKET_US, "p", [150.0]), T0 - timedelta(hours=7))
    assert latest_paper_ms(db, T0) == {Venue.KALSHI: (125, T0 - timedelta(hours=1))}
    row = db.execute("SELECT orders, median_ms, mean_ms, max_ms FROM latency_probes "
                     "WHERE venue = 'kalshi' ORDER BY id DESC LIMIT 1").fetchone()
    assert row == (3, 125.0, 125.0, 130.0)


class FakeClient:
    """Records orders and cancels; books map market id to best YES ask."""

    def __init__(self, asks=None, cancel_fails=False):
        self.asks = asks or {}
        self.cancel_fails = cancel_fails
        self.placed, self.cancelled = [], []

    async def get_orderbook(self, market_id):
        yes_ask, no_ask = self.asks[market_id]
        return OrderBook(Venue.KALSHI, market_id, yes_asks={yes_ask: D(10)},
                         yes_bids={D(1) - no_ask: D(10)})

    async def place_order(self, req):
        self.placed.append(req)

        class Ack:
            order_id = f"o{len(self.placed)}"
        return Ack()

    async def cancel_order(self, order_id, market_id):
        if self.cancel_fails:
            raise RuntimeError("boom")
        self.cancelled.append(order_id)


async def test_pick_market_bids_on_the_side_with_the_dearer_ask():
    client = FakeClient({"far": (D("0.02"), D("0.97")), "mid": (D("0.40"), D("0.62")),
                         "thin": (D("0.03"), D("0.04"))})
    assert await pick_market(client, Venue.KALSHI, ["far"], gap_s=0) == ("far", Side.NO)
    assert await pick_market(client, Venue.KALSHI, ["thin", "mid"], gap_s=0) == ("mid", Side.NO)
    with pytest.raises(RuntimeError):
        await pick_market(client, Venue.KALSHI, ["thin"], gap_s=0)
    with pytest.raises(RuntimeError):
        await pick_market(client, Venue.KALSHI, ["thin", "mid"], gap_s=0, tries=1)


async def test_probe_venue_places_and_cancels_each_cent_order():
    client = FakeClient()
    s = await probe_venue(client, Venue.KALSHI, "k", Side.NO, 3, pause_s=0)
    assert len(s.rtts_ms) == 3 and client.cancelled == ["o1", "o2", "o3"]
    assert all(r.price == D("0.01") and r.side is Side.NO and r.contracts == 1
               for r in client.placed)


async def test_probe_venue_stops_and_names_an_order_it_could_not_cancel():
    client = FakeClient(cancel_fails=True)
    with pytest.raises(CancelFailed, match="o1"):
        await probe_venue(client, Venue.KALSHI, "k", Side.YES, 3, pause_s=0)
    assert len(client.placed) == 1


class ReconnectingClient(FakeClient):
    """Reports a new connection for every order it places."""

    async def place_order(self, req):
        from moneymaker.venues.keepalive import record_connect

        record_connect("example.test")
        return await super().place_order(req)


async def test_idle_order_waits_then_places_cancels_and_notes_the_connection():
    import time

    from moneymaker.latency_probe import idle_order

    client = FakeClient()
    res = await idle_order(client, Venue.KALSHI, "k", Side.NO, time.monotonic(), idle_s=0.02,
                           pause_s=0)
    assert client.cancelled == ["o1"] and res.new_connection is False and res.rtt_ms >= 0
    client = ReconnectingClient()
    res = await idle_order(client, Venue.KALSHI, "k", Side.NO, time.monotonic() - 10,
                           idle_s=1, pause_s=0)
    assert res.new_connection is True


async def test_idle_order_raises_cancel_failed_like_the_others():
    import time

    from moneymaker.latency_probe import idle_order

    client = FakeClient(cancel_fails=True)
    with pytest.raises(CancelFailed, match="o1"):
        await idle_order(client, Venue.POLYMARKET_US, "p", Side.YES, time.monotonic(), idle_s=0,
                         pause_s=0)


def test_idle_order_is_stored_but_not_in_the_median_or_paper_ms():
    from moneymaker.latency_probe import IdleResult, save_idle

    db = sqlite3.connect(":memory:")
    row = save(db, ProbeSummary(Venue.KALSHI, "k", [80.0, 82.0, 84.0]), T0)
    save_idle(db, row, IdleResult(310.0, True))
    assert latest_paper_ms(db, T0) == {Venue.KALSHI: (80, T0)}
    assert db.execute("SELECT orders, median_ms, max_ms, paper_ms, idle_ms, idle_new_connection "
                      "FROM latency_probes").fetchone() == (3, 82.0, 84.0, 80, 310.0, 1)


async def test_probe_venue_times_cancels_apart_from_placements(monkeypatch):
    """Cancel round trips should be kept and stored, but never move the median or paper_ms."""
    import moneymaker.venue_checks as vc
    from moneymaker.venue_checks import LatencySample

    async def fake_timed(kind, call, exchange_ts=None):
        return await call(), LatencySample(kind, 40.0 if kind == "order" else 90.0)

    monkeypatch.setattr(vc, "timed", fake_timed)
    s = await probe_venue(FakeClient(), Venue.KALSHI, "k", Side.NO, 3, pause_s=0)
    assert s.rtts_ms == [40.0] * 3 and s.cancels_ms == [90.0] * 3 and s.paper_ms == 40
    db = sqlite3.connect(":memory:")
    save(db, s, T0)
    assert db.execute("SELECT median_ms, paper_ms, cancel_median_ms, cancel_mean_ms, "
                      "cancel_max_ms FROM latency_probes").fetchone() == (40.0, 40, 90.0,
                                                                          90.0, 90.0)


def test_recent_samples_pool_each_venues_recent_runs_and_skip_thin_or_old_ones():
    """The paper trader's pool should hold every placement time from probes within MAX_AGE,
    per venue, and leave out venues with too few times; cancels never join it."""
    from moneymaker.latency_probe import recent_samples_ms

    db = sqlite3.connect(":memory:")
    save(db, ProbeSummary(Venue.POLYMARKET_US, "p", [999.0] * 10), T0 - timedelta(hours=7))
    save(db, ProbeSummary(Venue.POLYMARKET_US, "p", [40.0] * 6, [20.0] * 6),
         T0 - timedelta(hours=2))
    save(db, ProbeSummary(Venue.POLYMARKET_US, "p", [60.0, 110.0, 45.0, 50.0]), T0)
    save(db, ProbeSummary(Venue.KALSHI, "k", [17.0] * 3), T0)
    pools = recent_samples_ms(db, T0)
    assert pools == {Venue.POLYMARKET_US: [40.0] * 6 + [60.0, 110.0, 45.0, 50.0]}


def test_old_latency_table_gains_the_idle_columns():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE latency_probes (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT "
               "NULL, venue TEXT NOT NULL, market_id TEXT NOT NULL, orders INTEGER NOT NULL, "
               "median_ms REAL NOT NULL, mean_ms REAL NOT NULL, max_ms REAL NOT NULL, "
               "paper_ms INTEGER NOT NULL)")
    save(db, ProbeSummary(Venue.KALSHI, "k", [80.0]), T0)
    cols = {r[1] for r in db.execute("PRAGMA table_info(latency_probes)")}
    assert {"idle_ms", "idle_new_connection", "cancel_median_ms", "cancel_mean_ms",
            "cancel_max_ms", "samples_ms"} <= cols
    assert db.execute("SELECT idle_ms, cancel_median_ms FROM latency_probes").fetchone() == (
        None, None)


class CliClient(FakeClient):
    """A probe client whose cancels fail from the given order on, with keep-alive stubs."""

    def __init__(self, fail_from=None):
        super().__init__()
        self.fail_from = fail_from
        self.keepalive_started = self.closed = False

    def start_keepalive(self):
        self.keepalive_started = True

    async def cancel_order(self, order_id, market_id):
        if self.fail_from is not None and len(self.placed) >= self.fail_from:
            raise RuntimeError("boom")
        self.cancelled.append(order_id)

    async def aclose(self):
        self.closed = True


def patch_cli(monkeypatch, tmp_path, kalshi, pm):
    from moneymaker import cli, config, latency_probe, venue_checks
    from moneymaker.config import Settings

    settings = Settings(_env_file=None, match_db_path=tmp_path / "m.db")
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    monkeypatch.setattr(cli, "KalshiClient", lambda: kalshi)
    monkeypatch.setattr(cli, "PolymarketUSClient", lambda: pm)

    async def pick(client, venue, ids):
        return ("k" if venue is Venue.KALSHI else "p"), Side.NO

    async def cash(*a):
        pass

    async def no_wait(s):
        pass

    monkeypatch.setattr(latency_probe, "pick_market", pick)
    monkeypatch.setattr(latency_probe, "IDLE_S", 0.01)
    monkeypatch.setattr(cli, "require_kalshi_shard_cash", cash)

    async def kalshi_ids(client, db, last):
        return ["k"]

    monkeypatch.setattr(cli, "kalshi_probe_ids", kalshi_ids)
    monkeypatch.setattr(venue_checks, "settle", no_wait)
    return settings


async def test_cli_probe_adds_an_idle_order_per_venue_outside_the_median(monkeypatch, tmp_path):
    from moneymaker.cli import cmd_latency_probe

    kalshi, pm = CliClient(), CliClient()
    settings = patch_cli(monkeypatch, tmp_path, kalshi, pm)
    await cmd_latency_probe(3)
    assert kalshi.keepalive_started and pm.keepalive_started and kalshi.closed and pm.closed
    # 3 one at a time, 3 at the same moment, 1 after the idle wait, each venue
    assert len(kalshi.placed) == len(pm.placed) == 7 and len(kalshi.cancelled) == 7
    db = sqlite3.connect(settings.match_db_path)
    rows = db.execute("SELECT venue, orders, idle_ms IS NOT NULL, idle_new_connection, "
                      "burst_orders, burst_new_connections "
                      "FROM latency_probes ORDER BY id").fetchall()
    assert rows == [("kalshi", 3, 1, 0, 3, 0), ("polymarket_us", 3, 1, 0, 3, 0)]


async def test_cli_probe_idle_cancel_failure_still_alerts_and_keeps_the_other_venue(
        monkeypatch, tmp_path):
    from moneymaker.cli import cmd_latency_probe

    kalshi, pm = CliClient(), CliClient(fail_from=7)  # the idle order is each venue's 7th
    settings = patch_cli(monkeypatch, tmp_path, kalshi, pm)
    with pytest.raises(CancelFailed, match="polymarket_us order o7"):
        await cmd_latency_probe(3)
    db = sqlite3.connect(settings.match_db_path)
    rows = db.execute("SELECT venue, idle_ms IS NOT NULL FROM latency_probes ORDER BY id")
    assert rows.fetchall() == [("kalshi", 1), ("polymarket_us", 0)]
    assert kalshi.cancelled == [f"o{i}" for i in range(1, 8)]


def test_kalshi_candidates_keep_only_markets_on_a_shard_with_cash(tmp_path):
    """When the approved long-dated pairs sit on a shard with no cash, it should offer
    markets on the shard that has cash instead: approved events first, then soonest closing,
    one event per turn starting from the middle of each strike ladder, and last run's market
    first only when it still qualifies."""
    import json

    from moneymaker.latency_probe import kalshi_candidates
    from moneymaker.matching.store import MatchStore

    db = MatchStore(tmp_path / "m.db").db

    def market(mid, shard, days, event=None):
        close = (T0 + timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
        db.execute("INSERT INTO markets VALUES ('kalshi', ?, ?, '')", (mid, json.dumps(
            {"close_time": close, "exchange_index": shard, "event_id": event})))

    def approve(mid, status="approved_equivalent"):
        db.execute("INSERT INTO matches (kalshi_id, pm_id, status, inputs_hash, decided_by, "
                   "updated_at) VALUES (?, ?, ?, '', '', '')", (mid, "pm-" + mid, status))

    market("APPROVED-SHARD0", 0, 30)
    approve("APPROVED-SHARD0")
    market("APPROVED-SHARD2", 2, 40)
    approve("APPROVED-SHARD2", "auto_approved")
    for strike in "12345":  # a five-strike ladder closing soonest
        market(f"BTCEV-T{strike}", 2, 2, "BTCEV")
    market("ETHEV-T1", 2, 3, "ETHEV")
    market("ETHEV-T2", 2, 3, "ETHEV")
    market("REJECTED-SHARD2", 2, 9)
    approve("REJECTED-SHARD2", "rejected")
    market("FIFTEEN-MINUTE-SHARD2", 2, 0.01, "FIFTEEN")
    market("NO-SHARD", None, 5)

    want = ["APPROVED-SHARD2",
            "BTCEV-T3", "ETHEV-T1", "REJECTED-SHARD2",  # each event's middle first
            "BTCEV-T2", "ETHEV-T2",
            "BTCEV-T4", "BTCEV-T1", "BTCEV-T5"]
    assert kalshi_candidates(db, T0, {2}) == want
    assert kalshi_candidates(db, T0, {2}, last="ETHEV-T2") == [
        "ETHEV-T2", *[m for m in want if m != "ETHEV-T2"]]
    assert kalshi_candidates(db, T0, {2}, last="APPROVED-SHARD0") == want
    assert kalshi_candidates(db, T0, {0, 2})[:2] == ["APPROVED-SHARD0", "APPROVED-SHARD2"]
    assert kalshi_candidates(db, T0, {2}, limit=3) == want[:3]
    assert kalshi_candidates(db, T0, set()) == []


async def test_kalshi_probe_ids_reads_cash_by_shard_and_refuses_when_there_is_none(tmp_path):
    """It should offer only markets on shards holding at least $0.01, and stop with a clear
    error when no shard does, before any order."""
    import json

    from moneymaker.cli import kalshi_probe_ids
    from moneymaker.matching.store import MatchStore

    db = MatchStore(tmp_path / "m.db").db
    close = (datetime.now(UTC) + timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for mid, shard in (("ON-0", 0), ("ON-2", 2)):
        db.execute("INSERT INTO markets VALUES ('kalshi', ?, ?, '')",
                   (mid, json.dumps({"close_time": close, "exchange_index": shard})))

    class Balance:
        def __init__(self, raw):
            self.raw = raw

    class Client:
        def __init__(self, breakdown):
            self.breakdown = breakdown

        async def get_balance(self):
            return Balance({"balance_breakdown": [
                {"exchange_index": i, "balance": v} for i, v in self.breakdown.items()]})

    assert await kalshi_probe_ids(Client({0: "0.0016", 2: "9.9054"}), db, None) == ["ON-2"]
    with pytest.raises(RuntimeError, match="no Kalshi shard"):
        await kalshi_probe_ids(Client({0: "0.0016", 2: "0"}), db, None)


async def test_burst_orders_go_out_together_and_are_all_cancelled(monkeypatch):
    """It should place every order before any answer comes back, cancel each, and report
    each order's round trip."""
    import asyncio

    from moneymaker import venue_checks
    from moneymaker.latency_probe import burst_orders

    async def no_wait(s):
        pass

    monkeypatch.setattr(venue_checks, "settle", no_wait)

    class Slow(FakeClient):
        in_flight = peak = 0

        async def place_order(self, req):
            Slow.in_flight += 1
            Slow.peak = max(Slow.peak, Slow.in_flight)
            await asyncio.sleep(0.01)
            Slow.in_flight -= 1
            return await super().place_order(req)

    client = Slow()
    burst = await burst_orders(client, Venue.KALSHI, "k", Side.NO, n=3)
    assert Slow.peak == 3, "all three should be in flight at once"
    assert len(burst.rtts_ms) == 3 and all(r >= 9 for r in burst.rtts_ms)
    assert burst.new_connections == 0
    assert sorted(client.cancelled) == ["o1", "o2", "o3"]
    assert all(r.price == D("0.01") for r in client.placed)


async def test_burst_orders_cancel_what_was_placed_before_reporting_a_failure(monkeypatch):
    """When one order fails to place, the others should still be cancelled before the error
    is raised; when a cancel fails, the rest should still be tried and CancelFailed raised."""
    from moneymaker import venue_checks
    from moneymaker.latency_probe import burst_orders

    async def no_wait(s):
        pass

    monkeypatch.setattr(venue_checks, "settle", no_wait)

    class OneRefused(FakeClient):
        async def place_order(self, req):
            if len(self.placed) == 1:
                self.placed.append(req)
                raise RuntimeError("refused")
            return await super().place_order(req)

    client = OneRefused()
    with pytest.raises(RuntimeError, match="refused"):
        await burst_orders(client, Venue.KALSHI, "k", Side.NO, n=3)
    assert sorted(client.cancelled) == ["o1", "o3"]

    class SecondCancelFails(FakeClient):
        async def cancel_order(self, order_id, market_id):
            if order_id == "o2":
                raise RuntimeError("boom")
            self.cancelled.append(order_id)

    client = SecondCancelFails()
    with pytest.raises(CancelFailed, match="o2"):
        await burst_orders(client, Venue.KALSHI, "k", Side.NO, n=3)
    assert sorted(client.cancelled) == ["o1", "o3"]


def test_save_burst_adds_its_numbers_to_the_summary_row():
    from moneymaker.latency_probe import BurstResult, save_burst

    db = sqlite3.connect(":memory:")
    row = save(db, ProbeSummary(Venue.POLYMARKET_US, "p", [50.0, 60.0]), T0)
    save_burst(db, row, BurstResult([58.0, 61.0, 80.0], 1))
    assert db.execute("SELECT burst_orders, burst_median_ms, burst_max_ms, "
                      "burst_new_connections, burst_samples_ms FROM latency_probes").fetchone() == (
        3, 61.0, 80.0, 1, "[58.0, 61.0, 80.0]")
