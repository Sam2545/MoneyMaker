from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

from moneymaker.models import Venue
from moneymaker.treasury import LegCost, Treasury, TreasuryConfig

K, P = Venue.KALSHI, Venue.POLYMARKET_US
T0 = datetime(2026, 12, 1, 12, tzinfo=UTC)
LEGS = [LegCost(K, D("0.4673")), LegCost(P, D("0.52375"))]


def funded(kalshi: str, pm: str, **cfg) -> Treasury:
    """Returns a treasury with the given cash on each venue and no positions."""
    t = Treasury(TreasuryConfig(**cfg))
    for venue, cash in ((K, kalshi), (P, pm)):
        t.snapshot(venue, spendable=D(cash), positions_value=D(0), exposure=D(0), started_at=T0)
    return t


def test_worked_example_is_capped_by_the_pair_limit():
    """With $300 / $200 and 150 contracts of depth, it should take 50, set by the $50 pair cap."""
    t = funded("300", "200")
    s = t.size(D(150), LEGS)
    assert (s.contracts, s.binding) == (D(50), "pair_limit")
    assert s.caps["cash_kalshi"] == D(577)
    assert s.caps["cash_polymarket_us"] == D(343)
    assert s.spend[P] == D("26.1875")


def test_scarce_venue_cash_binds_after_its_buffer():
    """When one venue is nearly empty, its free cash after the 10% buffer should set the size."""
    t = funded("300", "12", max_pair_notional=D(1000))
    s = t.size(D(150), LEGS)
    assert s.binding == "cash_polymarket_us"
    assert s.contracts == D(20)


def test_empty_venue_sizes_to_zero():
    """When a venue's free cash is gone, it should size the trade to zero."""
    t = funded("300", "0")
    s = t.size(D(150), LEGS)
    assert (s.contracts, s.binding) == (D(0), "cash_polymarket_us")


def test_depth_binds_when_cash_and_limits_allow_more():
    """When the book is thinner than every other cap, depth should bind."""
    s = funded("300", "200").size(D("7.9"), LEGS)
    assert (s.contracts, s.binding) == (D(7), "depth")


def test_venue_notional_limit_counts_open_exposure():
    """When a venue already holds exposure, only the remaining venue notional may be spent."""
    t = Treasury(TreasuryConfig(max_pair_notional=D(1000)))
    t.snapshot(K, spendable=D(1000), positions_value=D(480), exposure=D(480), started_at=T0)
    t.snapshot(P, spendable=D(1000), positions_value=D(0), exposure=D(0), started_at=T0)
    s = t.size(D(500), LEGS)
    assert (s.binding, s.contracts) == ("venue_limit_kalshi", D(42))


def test_reservations_hold_cash_until_a_later_balance_read_covers_them():
    """A reservation should reduce free cash until a balance read that began after it."""
    t = funded("300", "200")
    before = t.free(P)
    t.reserve("o1", P, D(50), T0 + timedelta(seconds=1))
    assert t.free(P) == before - D(50)
    t.snapshot(P, spendable=D(150), positions_value=D(50), exposure=D(50),
               started_at=T0 + timedelta(milliseconds=500))
    assert "o1" in t.reservations
    t.snapshot(P, spendable=D(150), positions_value=D(50), exposure=D(50),
               started_at=T0 + timedelta(seconds=2))
    assert "o1" not in t.reservations
    assert t.equity(P) == D(200)


def test_unknown_orders_stay_reserved_until_released():
    """An order with an unknown outcome should stay reserved through balance reads."""
    t = funded("300", "200")
    t.reserve("o1", K, D(40), T0)
    t.mark_unknown("o1")
    t.snapshot(K, spendable=D(300), positions_value=D(0), exposure=D(0),
               started_at=T0 + timedelta(seconds=5))
    assert t.reserved(K) == D(40)
    t.release("o1")
    assert t.reserved(K) == D(0)


def test_target_follows_where_trades_spend():
    """When trades keep spending 80% on PM, the PM target should move toward 80%."""
    t = funded("250", "250", target_window=9)
    assert t.target(P) == D("0.5")
    for _ in range(30):
        t.record_spend({K: D("0.10"), P: D("0.40")})
    assert D("0.79") < t.target(P) <= D("0.8")
    assert t.target(K) == 1 - t.target(P)


def test_target_is_clamped():
    """When nearly all spending is on one venue, the target should stop at the clamp."""
    t = funded("250", "250", target_window=1)
    t.record_spend({K: D("0.01"), P: D("0.99")})
    assert (t.target(K), t.target(P)) == (D("0.2"), D("0.8"))


def test_alert_fires_below_sixty_percent_of_target_with_transfer_amount():
    """At a 50/50 target, a venue under 30% should alert with the amount that restores 50%."""
    assert funded("300", "200").alerts() == []
    [alert] = funded("360", "140").alerts()
    assert (alert.venue, alert.amount, alert.target) == (P, D("110.00"), D("0.5"))
    assert alert.share == D("0.28")


def test_alert_threshold_moves_with_the_target():
    """When PM's target is 80%, a 40% PM share should alert even though it is above 30%."""
    t = funded("300", "200", target_window=1)
    t.record_spend({K: D("0.2"), P: D("0.8")})
    [alert] = t.alerts()
    assert alert.venue is P
    assert alert.amount == D("200.00")
