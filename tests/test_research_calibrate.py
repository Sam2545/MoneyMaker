import json
import sqlite3

from test_research_replay import PAIR, T0

from moneymaker.research import calibrate as cal
from moneymaker.research.replay import EdgeCache, ExecParams, Timing, simulate
from moneymaker.research.tape import Episode, State, Tape


def st(t, ex, ask, k_ask=0.40):
    """A state received at T0 + t whose PM book PM stamped at T0 + ex: NO asks at ask."""
    return State(T0 + t, True, True, [(k_ask - 0.02, 100.0)], [(k_ask, 100.0)],
                 [(round(1 - ask, 2), 50.0)], [(round(ask + 0.02, 2), 50.0)],
                 T0 + t, T0 + ex, 0.0, 0.0)


def taken_episode() -> Episode:
    """K-YES 0.40 + PM-NO 0.45 is an edge at T0; PM stamps the PM quote gone 60 ms later."""
    states = [st(0.0, -0.05, 0.45), st(0.20, 0.06, 0.70)]
    for i in range(3):
        states.append(st(1.0 + i, 0.97 + i, 0.70))
    return Episode("e1", "s1", PAIR, T0, T0 + 0.2, "edge_gone", T0 + 5, "complete", 1.0,
                   "kalshi", None, Tape([s.t for s in states], states))


def test_the_fill_delay_reads_the_pm_book_that_much_after_arrival():
    ep = taken_episode()
    edge = EdgeCache().get(ep, 0)
    for delay, filled in ((0.0, True), (0.05, False), (0.1, False)):
        out = simulate(ep, ep.tape.states[0], edge, ExecParams(max_contracts=5),
                       Timing(0.02, 0.02, 0, 0, "exchange", delay))
        assert (out.leg1_contracts > 0) is filled, delay


def test_attempt_from_row_reads_the_book_time_and_the_first_leg_fill():
    detail = {"leg1": {"contracts": "5"}, "timings": {"leg1_book": 12.5, "leg2_0_send": 40.0,
                                                       "leg2_0_ack": 58.0}}
    a = cal.attempt_from_row("2026-12-23T10:00:00+00:00", "K", "P", 5.0, json.dumps(detail))
    assert a.filled and a.book_ms == 12.5 and abs(a.k_s - 0.018) < 1e-9
    b = cal.attempt_from_row("2026-12-23T10:00:00+00:00", "K", "P", 5.0, "{}")
    assert not b.filled and b.book_ms is None and b.k_s is None


def point(delay, mid, late):
    p = cal.Point(delay)
    for name, (live, pred) in (("mid", mid), ("late", late)):
        p.strata[name] = cal.Count(100, live, pred, 0)
    return p


def test_the_smallest_delay_consistent_with_live_is_chosen():
    p0, p1, p2 = point(0, (2, 30), (7, 20)), point(70, (2, 5), (7, 9)), point(200, (2, 3), (7, 8))
    assert not p0.consistent() and p1.consistent() and p2.consistent()
    assert p2.error < p1.error   # least squares alone would run to the grid's end


def test_without_live_trades_no_delay_is_chosen_and_research_uses_zero():
    db = sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE opportunities (id INTEGER PRIMARY KEY);")
    c = cal.calibrate(db, "2026-12-22", "2026-12-23", attempts=[])
    assert c.delay_ms is None and "not enough" in c.verdict
    cal.save(db, c)
    assert cal.latest_delay_ms(db) is None
    assert cal.resolve_delay(db, "calibrated") == 0.0
    assert cal.resolve_delay(db, "40") == 40.0
    assert cal.live_attempts(db, "2026-12-22", "2026-12-23") == []


def test_the_newest_chosen_delay_is_the_research_default():
    db = sqlite3.connect(":memory:")
    for delay in (60.0, 80.0, None):
        cal.save(db, cal.Calibration("a", "b", 0, [], {}, delay, ""))
    assert cal.resolve_delay(db, None) == 80.0
