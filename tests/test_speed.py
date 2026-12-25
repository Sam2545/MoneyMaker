import json
import math
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from test_paper import KM, PM, book, pair
from test_research_replay import T0 as RT0
from test_research_replay import research_db, rp_iso

from moneymaker.execution.executor import LegPlan, PairPlan
from moneymaker.execution.journal import TradeJournal
from moneymaker.execution.live import LiveTrader
from moneymaker.models import Side, Venue
from moneymaker.research.replay import EdgeCache, ExecParams, RunConfig, replay_episode
from moneymaker.research.strategies import FixedAge
from moneymaker.research.tape import load_episodes
from moneymaker.speed import METRICS, SpeedTape, realized_vol, speed_metrics

K, P = Venue.KALSHI, Venue.POLYMARKET_US
TIMES = [i * 0.25 for i in range(21)]            # 0.00 .. 5.00 s
RISING = [50.0 + i for i in range(21)]           # Kalshi YES mid up 1c every sample
FLAT = [40.0] * 21


def test_volatility_moves_and_gap_over_their_windows():
    m = speed_metrics(TIMES, RISING, FLAT, 5.0, k_buys_yes=True, pm_buys_yes=False)
    # 2 s window: samples after 3.0 up to 5.0 (8 of them, 7 steps); 5 s window: 20, 19 steps.
    assert m["k_vol_2s"] == pytest.approx(math.sqrt(7), abs=1e-3)
    assert m["k_vol_5s"] == pytest.approx(math.sqrt(19), abs=1e-3)
    assert m["pm_vol_2s"] == m["pm_vol_5s"] == 0.0
    assert m["k_adverse_1s"] == 4.0          # buying Kalshi YES while it rose 4c in 1 s
    assert m["pm_adverse_1s"] == 0.0
    assert m["gap_move_2s"] == 8.0
    assert set(m) == set(METRICS)


def test_adverse_is_signed_by_the_side_bought():
    m = speed_metrics(TIMES, RISING, RISING, 5.0, k_buys_yes=False, pm_buys_yes=True)
    assert m["k_adverse_1s"] == -4.0         # buying Kalshi NO got cheaper
    assert m["pm_adverse_1s"] == 4.0
    assert m["gap_move_2s"] == 0.0           # both moved together


def test_an_inverted_pair_compares_pm_in_kalshi_terms():
    falling = [60.0 - i for i in range(21)]  # PM YES (= Kalshi NO) down as Kalshi YES rises
    same = speed_metrics(TIMES, RISING, falling, 5.0, k_buys_yes=True, pm_buys_yes=True)
    inv = speed_metrics(TIMES, RISING, falling, 5.0, k_buys_yes=True, pm_buys_yes=True,
                        inverted=True)
    assert same["gap_move_2s"] == 16.0 and inv["gap_move_2s"] == 0.0


def test_samples_after_the_decision_are_ignored_and_stale_ones_give_none():
    m = speed_metrics(TIMES, RISING, FLAT, 2.0, k_buys_yes=True, pm_buys_yes=True)
    assert m["k_adverse_1s"] == 4.0          # 1.0 -> 2.0 s, not later samples
    # The newest sample is 0.6 s before the decision: no "now", so no moves.
    late = speed_metrics(TIMES, RISING, FLAT, 5.6, k_buys_yes=True, pm_buys_yes=True)
    assert late["k_adverse_1s"] is None and late["gap_move_2s"] is None
    assert late["k_vol_2s"] is not None
    assert speed_metrics([], [], [], 1.0, k_buys_yes=True, pm_buys_yes=True) == {
        k: None for k in METRICS}


def test_unknown_mids_are_skipped():
    assert realized_vol([1.0, None, 3.0, 4.0]) == pytest.approx(math.sqrt(5))
    assert realized_vol([None, 2.0]) is None


def books_at(k_mid: str, pm_mid: str) -> dict:
    """Returns monitor-style books keyed (venue, id) with one-cent spreads around the mids."""
    k, p = D(k_mid), D(pm_mid)
    return {("kalshi", "KX"): book(K, "KX", str(k - D("0.005")), str(k + D("0.005"))),
            ("pm", "pm"): book(P, "pm", str(p - D("0.005")), str(p + D("0.005")))}


def test_speed_tape_samples_books_and_answers_for_a_plan():
    tape = SpeedTape()
    pairs = {("KX", "pm"): pair()}
    start = datetime(2026, 12, 24, 21, tzinfo=UTC)
    for i in range(9):                         # Kalshi up 1c per 0.25 s, PM flat
        tape.sample(start.timestamp() + i * 0.25, pairs, books_at(f"{0.50 + i / 100}", "0.40"))
    plan = PairPlan(LegPlan(KM, Side.YES, D("0.58")), LegPlan(PM, Side.NO, D("0.39")),
                    "K-YES + PM-NO", D(5), D("0.10"), "auto_approved", 0.04,
                    start + timedelta(seconds=2))
    m = tape.of(plan)
    assert m["k_adverse_1s"] == 4.0 and m["pm_adverse_1s"] == 0.0
    assert m["gap_move_2s"] == 8.0
    tape.sample(start.timestamp() + 3, {}, {})
    assert tape.of(plan) is None               # no longer watched: forgotten


def test_an_unsynced_or_one_sided_book_has_no_mid():
    tape = SpeedTape()
    b = books_at("0.50", "0.40")
    b[("pm", "pm")].synced = False
    tape.sample(100.0, {("KX", "pm"): pair()}, b)
    [(_, k_mid, pm_mid)] = tape.samples[("KX", "pm")]
    assert k_mid == pytest.approx(50.0) and pm_mid is None


def test_the_journal_stores_speed_only_when_there_is_some():
    db = sqlite3.connect(":memory:")
    j = TradeJournal(db, "trades")
    plan = PairPlan(LegPlan(KM, Side.YES, D("0.40")), LegPlan(PM, Side.NO, D("0.50")),
                    "K-YES + PM-NO", D(1), D("0.05"), "auto_approved", 0.1,
                    datetime(2026, 12, 24, tzinfo=UTC))
    from moneymaker.execution.executor import TradeResult

    assert "speed" not in json.loads(j.row(plan, TradeResult("refused", "x"))[11])
    from dataclasses import replace
    detail = json.loads(j.row(replace(plan, speed={"k_vol_2s": 1.5}),
                              TradeResult("refused", "x"))[11])
    assert detail["speed"] == {"k_vol_2s": 1.5}


def test_the_live_trader_adds_speed_after_the_trade_and_survives_a_broken_tape():
    start = datetime(2026, 12, 24, 21, tzinfo=UTC)
    plan = PairPlan(LegPlan(KM, Side.YES, D("0.40")), LegPlan(PM, Side.NO, D("0.50")),
                    "K-YES + PM-NO", D(1), D("0.05"), "auto_approved", 0.1, start)
    t = LiveTrader.__new__(LiveTrader)
    t.speed = SpeedTape()
    for i in range(9):
        t.speed.sample(start.timestamp() - 2 + i * 0.25, {("KX", "pm"): pair()},
                       books_at("0.50", "0.40"))
    got = t.with_speed(plan)
    assert set(got.speed) == set(METRICS) and got.speed["k_vol_2s"] == 0.0
    t.speed = SimpleNamespace(of=lambda p: 1 / 0)
    assert t.with_speed(plan) is plan
    t.speed = None
    assert t.with_speed(plan) is plan


def test_research_episodes_carry_marks_and_the_decision_state_their_speed(tmp_path):
    db = research_db(tmp_path / "r.db")
    db.executescript("""
        CREATE TABLE mark_pairs (id INTEGER PRIMARY KEY, session_uid TEXT, kalshi_id TEXT,
            pm_id TEXT);
        CREATE TABLE pair_marks (id INTEGER PRIMARY KEY, pair INT, at_ms INT, k_synced INT,
            pm_synced INT, k_bid_mil INT, k_bid_size_c INT, k_ask_mil INT, k_ask_size_c INT,
            pm_bid_mil INT, pm_bid_size_c INT, pm_ask_mil INT, pm_ask_size_c INT,
            k_updates INT, pm_updates INT);
        INSERT INTO mark_pairs VALUES (1, 's1', 'K', 'P');
    """)
    # Kalshi YES mid up 1c per 0.25 s for the 5 s before the first episode; PM flat at 56c.
    for i in range(-20, 3):
        mid = 390 + 10 * (i + 20)
        db.execute("INSERT INTO pair_marks (pair, at_ms, k_synced, pm_synced, k_bid_mil, "
                   "k_ask_mil, pm_bid_mil, pm_ask_mil, k_updates, pm_updates) "
                   "VALUES (1, ?, 1, 1, ?, ?, 550, 570, 0, 0)",
                   (round((RT0 + i * 0.25) * 1000), mid - 5, mid + 5))
    db.commit()
    eps = load_episodes(db, rp_iso(RT0 - 1), rp_iso(RT0 + 100))
    long = next(e for e in eps if e.uid == "e-long")
    assert long.marks is not None and len(long.marks.times) == 23
    r = replay_episode(long, FixedAge(0.2, ExecParams()), lambda t: (0.06, 0.015),
                       RunConfig("paper", 0.0, 0.0, 1.0, 1), EdgeCache())
    s = r.state
    assert s.direction == "K-YES + PM-NO"
    assert s.k_adverse_1s == 4.0 and s.pm_adverse_1s == 0.0
    # Marks after T0 - 4.8 s up to T0 + 0.2 s: 20 of them, 19 one-cent steps.
    assert s.k_vol_5s == pytest.approx(math.sqrt(19), abs=1e-3)
    # Without the marks tables the metrics are simply missing.
    db2 = research_db(tmp_path / "r2.db")
    [e2, *_] = load_episodes(db2, rp_iso(RT0 - 1), rp_iso(RT0 + 100))
    assert e2.marks is None
