from decimal import Decimal as D

import pytest

from moneymaker.execution import manual
from moneymaker.execution.risk import RiskLimits
from moneymaker.matching.store import MatchStore
from moneymaker.models import Market, MarketStatus, Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import OrderAck
from moneymaker.portfolio import Balance, Order

K, P = Venue.KALSHI, Venue.POLYMARKET_US


def market(venue, mid, theta=None):
    """Returns an open market snapshot."""
    return Market(venue=venue, venue_market_id=mid, event_id=None, title="t", yes_label=None,
                  rules="", close_time=None, expiration_time=None, status=MarketStatus.OPEN,
                  tick_size=D("0.01"), fee_coefficient=theta, url="")


def book(venue, mid, bid, ask, size=100):
    """Returns a one-level YES book."""
    b = OrderBook(venue, mid)
    b.replace([(D(bid), D(size))], [(D(ask), D(size))])
    return b


class FakeClient:
    """A venue client returning fixed books, balances and acks."""

    def __init__(self, venue, books, cash="100", acks=(), shards=None):
        """Stores the books to return in order, cash (per Kalshi shard when given) and acks."""
        self.venue, self.books, self.cash = venue, list(books), D(cash)
        self.shards = {k: D(v) for k, v in (shards or {}).items()}
        self.balance_calls: list = []
        self.acks, self.sent, self.canceled = list(acks), [], []
        self.orders: list[Order] = []

    async def get_orderbook(self, mid):
        return self.books.pop(0) if len(self.books) > 1 else self.books[0]

    async def list_series(self):
        return [{"ticker": "KX", "fee_multiplier": 1}]

    async def get_balance(self, exchange_index=None):
        self.balance_calls.append(exchange_index)
        if exchange_index is not None and self.shards:
            return Balance(self.venue, self.shards.get(exchange_index, D(0)), None, None)
        return Balance(self.venue, self.cash, None, None)

    async def get_market(self, ticker):
        m = market(self.venue, ticker)
        return m.model_copy(update={"exchange_index": 2})

    async def list_positions(self):
        return []

    async def list_orders(self, **_):
        return self.orders

    async def list_fills(self, *, since=None):
        return []

    async def place_order(self, req):
        self.sent.append(req)
        return self.acks.pop(0)

    async def cancel_order(self, order_id, market_id):
        self.canceled.append(order_id)


@pytest.fixture
def store():
    """Returns a store holding one hand-approved pair and its markets."""
    s = MatchStore(":memory:")
    s.put_markets([market(K, "KX-1"), market(P, "pm-1", D("0.095"))])
    s.db.execute(
        "INSERT INTO matches (kalshi_id, pm_id, status, relation, polarity, direction, "
        "inputs_hash, decided_by, updated_at) VALUES ('KX-1', 'pm-1', 'approved_equivalent', "
        "'equivalent', 'same', NULL, 'h', 'user', '2026-12-02')")
    s.db.commit()
    return s


LIMITS = RiskLimits(min_signal_age_s=0)


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    """Skips the confirmation wait."""
    monkeypatch.setattr(manual, "CONFIRM_WAIT_S", 0)


async def run(kalshi, pm, store, tmp_path, *, kid="KX-1", pid="pm-1", n="5",
              confirm=lambda s: True):
    """Runs trade_pair with the test limits and a temp HALT file."""
    return await manual.trade_pair(kalshi, pm, store, kid, pid, max_contracts=D(n),
                                   limits=LIMITS, confirm=confirm,
                                   halt_path=tmp_path / "HALT")


def crossed():
    """Returns books where Kalshi YES at 0.40 plus PM NO at 0.50 clears fees."""
    return (book(K, "KX-1", "0.39", "0.40"), book(P, "pm-1", "0.50", "0.51"))


def test_sides_from_label():
    """Direction labels should map to the sides bought on each venue."""
    assert manual.sides_from_label("K-YES + PM-NO") == (Side.YES, Side.NO)
    assert manual.sides_from_label("K-NO + PM-YES") == (Side.NO, Side.YES)


def test_take_cuts_a_ladder_walk():
    """The first n contracts of a walk should be cut across levels."""
    fills = ((D("0.40"), D(3)), (D("0.41"), D(5)))
    assert manual.take(fills, D(4)) == [(D("0.40"), D(3)), (D("0.41"), D(1))]


async def test_trade_pair_sends_both_legs_when_the_edge_holds(store, tmp_path):
    """A persistent edge should be sized under the pilot cap and traded on both venues."""
    kb, pb = crossed()
    pm = FakeClient(P, [pb], acks=[OrderAck(P, "p", None, "filled", D(5), D(0), D("0.50"),
                                            D("0.12"), None)])
    kalshi = FakeClient(K, [kb], acks=[OrderAck(K, "k", None, "filled", D(5), D(0),
                                                D("0.40"), D("0.09"), None)])
    shown = []
    out = await run(kalshi, pm, store, tmp_path, n="10",
                    confirm=lambda s: shown.append(s) or True)
    assert out.status == "hedged"
    assert pm.sent[0].contracts == D(5) and pm.sent[0].side is Side.NO
    assert kalshi.sent[0].side is Side.YES
    assert "expected net" in shown[0]
    [(status,)] = store.db.execute("SELECT status FROM trades").fetchall()
    assert status == "hedged"


async def test_trade_pair_sends_nothing_when_declined_or_edge_vanishes(store, tmp_path):
    """Declining, or an edge that is gone on the second look, should send no order."""
    kb, pb = crossed()
    pm, kalshi = FakeClient(P, [pb]), FakeClient(K, [kb])
    out = await run(kalshi, pm, store, tmp_path, confirm=lambda s: False)
    assert out == "not sent" and pm.sent == []
    flat = book(K, "KX-1", "0.49", "0.55")
    pm, kalshi = FakeClient(P, [pb]), FakeClient(K, [kb, flat])
    out = await run(kalshi, pm, store, tmp_path)
    assert "did not last" in out and pm.sent == []


async def test_trade_pair_refuses_unknown_pairs_and_empty_cash(store, tmp_path):
    """An unstored pair should fail, and no free cash should size the trade to zero."""
    kb, pb = crossed()
    with pytest.raises(ValueError):
        await run(FakeClient(K, [kb]), FakeClient(P, [pb]), store, tmp_path, kid="X", pid="Y")
    out = await run(FakeClient(K, [kb]), FakeClient(P, [pb], cash="0"), store, tmp_path)
    assert "sized to 0" in out and "cash_polymarket_us" in out


async def test_halt_cancels_resting_orders_and_writes_halt(tmp_path):
    """Halting should write the HALT file and cancel every resting order it finds."""
    from moneymaker.execution.risk import RiskManager

    kalshi, pm = FakeClient(K, []), FakeClient(P, [])
    kalshi.orders = [Order(K, "k1", None, "KX-1", Side.YES, "resting", D("0.4"), D(1), D(0),
                           D(1), D(0), None)]
    risk = RiskManager(halt_path=tmp_path / "H")
    lines = await manual.halt_all(kalshi, pm, risk, "test")
    assert kalshi.canceled == ["k1"] and "canceled k1" in lines[0]
    assert (tmp_path / "H").read_text().strip() == "test"


async def test_kalshi_cash_on_the_wrong_shard_sizes_to_zero(store, tmp_path):
    """Kalshi cash on shard 0 should not fund a crypto market on shard 2."""
    kb, pb = crossed()
    kalshi = FakeClient(K, [kb], shards={0: "50", 2: "0"})
    out = await run(kalshi, FakeClient(P, [pb]), store, tmp_path)
    assert "cash_kalshi" in out and "shard 2" in out
    assert kalshi.balance_calls == [2]
