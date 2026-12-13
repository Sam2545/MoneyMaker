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


def test_paper_ms_rounds_the_median_up_to_the_next_50():
    assert paper_ms(152.3) == 200
    assert paper_ms(81.8) == 100
    assert paper_ms(150.0) == 150
    assert paper_ms(3.0) == 50


def test_latest_paper_ms_uses_the_newest_recent_row_per_venue():
    db = sqlite3.connect(":memory:")
    save(db, ProbeSummary(Venue.KALSHI, "k", [80.0, 82.0, 140.0]), T0 - timedelta(hours=2))
    save(db, ProbeSummary(Venue.KALSHI, "k", [120.0, 130.0, 125.0]), T0 - timedelta(hours=1))
    save(db, ProbeSummary(Venue.POLYMARKET_US, "p", [150.0]), T0 - timedelta(hours=7))
    assert latest_paper_ms(db, T0) == {Venue.KALSHI: (150, T0 - timedelta(hours=1))}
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
