import dataclasses
import json
import random
import sqlite3
from decimal import Decimal as D

import pytest
from test_fees_edge import book, kalshi_market, pm_market

from moneymaker.edge import best_edge as monitor_best_edge
from moneymaker.fees import FeeModel
from moneymaker.models import Venue
from moneymaker.research import replay as rp
from moneymaker.research.latency import LatencyModel, ProbeRuns
from moneymaker.research.replay import EdgeCache, ExecParams, RunConfig, Timing
from moneymaker.research.runs import replay_window, save
from moneymaker.research.strategies import AgeEdge, AgeSchedule, FixedAge, entry_text
from moneymaker.research.tape import Episode, PairInfo, State, Tape, load_episodes

T0 = 1_766_000_000.0
PAIR = PairInfo("KXBTC15M-X", "cpc-btc-x", "btc", "same", k_rate=0.07, pm_rate=0.0695,
                k_quantum=0.0001, k_tick=0.01, pm_tick=0.01, close=T0 + 600)

# Kalshi YES asks at 0.40 and PM YES bids at 0.55: buying K-YES (0.40) + PM-NO (0.45) pays $1.
K_EDGE = dict(k_bids=[(0.38, 100.0)], k_asks=[(0.40, 100.0)])
PM_EDGE = dict(pm_bids=[(0.55, 100.0)], pm_asks=[(0.57, 100.0)])
# Moved beyond what the executor will pay: the PM `edge` limit and the +3c hedge retries.
K_GONE = dict(k_bids=[(0.58, 100.0)], k_asks=[(0.60, 100.0)])   # Kalshi repriced: no hedge
PM_GONE = dict(pm_bids=[(0.40, 100.0)], pm_asks=[(0.42, 100.0)])  # PM repriced: no PM fill


def state(t, k=K_EDGE, pm=PM_EDGE, synced=True) -> State:
    """Returns a taped state at T0 + t."""
    return State(T0 + t, synced, synced, k["k_bids"], k["k_asks"], pm["pm_bids"], pm["pm_asks"],
                 T0 + t, T0 + t, 0.0, 0.0)


def episode(states, end=0.5, until=3.0, reason="edge_gone", weight=1.0) -> Episode:
    """Returns an episode opened at T0 with the given taped states (offsets in seconds)."""
    tape = Tape([s.t for s in states], list(states))
    return Episode("e1", "s1", PAIR, T0, None if end is None else T0 + end, reason, T0 + until,
                   "complete", weight, "kalshi", None, tape)


def run_one(ep, strategy, pm_s=0.06, k_s=0.015, model="paper", lag_pm=0.0):
    """Replays one episode with fixed latencies."""
    return rp.replay_episode(ep, strategy, lambda t: (pm_s, k_s),
                             RunConfig(model, lag_pm, 0.0, 1.0, 1), EdgeCache())


def test_pricing_matches_the_monitor_on_random_books():
    rng = random.Random(7)
    fees = FeeModel(pm_theta=D("0.0695"), kalshi_quantum=D("0.0001"))
    km, pmm = kalshi_market("KXBTC15M-X"), pm_market("cpc-btc-x")
    for _ in range(300):
        kb = sorted({round(rng.uniform(0.05, 0.6), 2) for _ in range(5)}, reverse=True)
        pa = sorted({round(rng.uniform(0.4, 0.95), 2) for _ in range(5)})
        kbids = [(p, round(rng.uniform(1, 80), 2)) for p in kb]
        kasks = [(round(kb[0] + 0.01 * rng.randint(1, 3), 2), round(rng.uniform(1, 80), 2))]
        pbids = [(round(pa[0] - 0.01 * rng.randint(1, 3), 2), round(rng.uniform(1, 80), 2))]
        pasks = [(p, round(rng.uniform(1, 80), 2)) for p in pa]
        s = State(T0, True, True, kbids, kasks, pbids, pasks, None, None, None, None)
        ours = rp.best_edge(s, episode([s]))
        theirs = monitor_best_edge(
            (km, book(Venue.KALSHI, [(str(p), str(z)) for p, z in kbids],
                      [(str(p), str(z)) for p, z in kasks])),
            (pmm, book(Venue.POLYMARKET_US, [(str(p), str(z)) for p, z in pbids],
                       [(str(p), str(z)) for p, z in pasks])),
            "same", fees)
        assert ours.label == theirs.label
        assert ours.contracts == pytest.approx(float(theirs.contracts), abs=1e-6)
        assert ours.net == pytest.approx(float(theirs.net), abs=1e-6)


def test_fees_round_like_the_fee_model():
    fees = FeeModel(pm_theta=D("0.0695"), kalshi_quantum=D("0.0001"))
    assert rp.pm_fee([(0.5, 2.8776)], 0.0695) == float(
        fees.order_fee(pm_market(), [(D("0.50"), D("2.8776"))]))
    assert rp.kalshi_fee([(0.41, 10.0)], 0.07, 0.0001) == float(
        fees.order_fee(kalshi_market("KXFED-X"), [(D("0.41"), D(10))]))


def test_hedged_trade_locks_the_planned_edge():
    ep = episode([state(0.0), state(0.2), state(0.4)])
    r = run_one(ep, FixedAge(0.1))
    assert r.entered and r.outcome == "hedged"
    assert r.result.leg1_contracts == 10 and r.result.leg2_contracts == 10
    assert r.result.profit == pytest.approx(r.result.expected_net)
    assert r.state.age_s == pytest.approx(0.2)


def test_paper_fills_at_ack_but_lagged_fills_at_the_book_the_order_met():
    # PM reprices 0.05 s after the decision at 0.2: paper reads our view at the 0.06 s ack
    # (gone), lagged reads it at send + 0.03 + 0.01 lag (still there).
    ep = episode([state(0.0), state(0.2), state(0.25, pm=PM_GONE)], end=0.25)
    assert run_one(ep, FixedAge(0.1), model="paper").outcome == "no_fill"
    lagged = run_one(ep, FixedAge(0.1), model="lagged", lag_pm=0.01)
    assert lagged.outcome in ("hedged", "partial", "unwound")


def test_retry_allowance_hedges_when_break_even_misses():
    # Kalshi ask moves 2c up just after the PM fill: break-even misses, the +3c retry fills.
    k_up = dict(k_bids=[(0.40, 100.0)], k_asks=[(0.42, 100.0)])
    ep = episode([state(0.0), state(0.2), state(0.265, k=k_up)], end=0.265)
    r = run_one(ep, FixedAge(0.1), pm_s=0.06, k_s=0.015)
    assert r.outcome == "hedged"
    assert r.result.k_fill_price == pytest.approx(0.42)
    assert r.result.profit < r.result.expected_net


def test_unwind_sells_back_at_bid_minus_slippage():
    # Kalshi moves away for good: PM leg is sold back into the PM NO bid (1 - 0.57).
    ep = episode([state(0.0), state(0.2), state(0.265, k=K_GONE)], end=0.265)
    r = run_one(ep, FixedAge(0.1))
    assert r.outcome == "unwound"
    assert r.result.unwound_contracts == 10 and r.result.unwind_loss > 0
    assert r.result.one_sided and not r.result.both_filled


def test_not_alive_skipped_and_unknown():
    ep = episode([state(0.0), state(0.05, k=K_GONE)], end=0.05)
    assert run_one(ep, FixedAge(0.1)).outcome == "not_alive"
    censored = episode([state(0.0), state(0.05)], end=0.05, reason="book_unsynced")
    assert run_one(censored, FixedAge(0.1)).outcome == "unknown"
    alive = episode([state(0.0), state(0.2)], end=None, until=3.0)
    assert run_one(alive, AgeEdge(0.1, min_cents=50)).outcome == "unknown"
    short_tape = episode([state(0.0), state(0.2)], end=0.4, until=0.21)
    assert run_one(short_tape, FixedAge(0.1)).outcome == "unknown"


def test_decision_state_trajectory():
    narrow = dict(k_bids=[(0.38, 100.0)], k_asks=[(0.42, 100.0)])
    ep = episode([state(0.0, k=narrow), state(0.06), state(0.12)], end=0.5)
    r = run_one(ep, FixedAge(0.1))
    s = r.state
    assert s.open_cents < s.net_cents and s.peak_cents == s.net_cents
    assert s.states_since_open == 2 and s.k_updates_100ms == 1
    assert s.seconds_to_close == pytest.approx(600 - 0.12)


def test_age_schedule_waits_longer_near_close():
    """Far from close the schedule enters at its early age; in the last late_s seconds, or
    when the close time is unknown, it waits for the late age."""
    sched = AgeSchedule(0.04, 0.15, late_s=300)
    ep = episode([state(0.0), state(0.05), state(0.2)], end=0.5)
    early = run_one(ep, sched)
    assert early.entered and early.state.age_s == pytest.approx(0.05)
    near = dataclasses.replace(ep, pair=dataclasses.replace(PAIR, close=T0 + 120))
    late = run_one(near, sched)
    assert late.entered and late.state.age_s == pytest.approx(0.2)
    unknown = dataclasses.replace(ep, pair=dataclasses.replace(PAIR, close=None))
    assert run_one(unknown, sched).state.age_s == pytest.approx(0.2)
    assert sched.min_age == 0.04
    assert entry_text(sched) == "0.04 s, 0.15 s in the last 5 min"
    assert entry_text({"early_age": 0.04, "late_age": 0.15, "late_s": 300}) == entry_text(sched)
    assert entry_text(0.15) == "0.15 s"



def test_waiting_for_the_minimum_edge_enters_when_the_edge_widens():
    """With min_cents an entry past its age waits for an edge that wide, however late in the
    episode (the live PAPER_WAIT_MIN_EDGE); a 0.6 c edge at the age is passed over and the
    1.6 c one at 2.5 s is taken. Without the wait the 0.6 c edge is taken and refused."""
    import math

    from moneymaker.research.strategies import (
        WAIT_CENTS,
        entry_max_age,
        entry_record,
        entry_strategy,
        with_wait,
    )

    thin = dict(pm_bids=[(0.44, 100.0)], pm_asks=[(0.46, 100.0)])    # 0.6 c
    wide = dict(pm_bids=[(0.45, 100.0)], pm_asks=[(0.47, 100.0)])    # 1.6 c
    ep = episode([state(0.0, pm=thin), state(0.05, pm=thin), state(2.5, pm=wide),
                  state(2.6, pm=wide)], end=3.0, until=5.0)
    assert pytest.approx(1.0) == WAIT_CENTS
    waits = with_wait(AgeSchedule(0.04, 0.15, 300), WAIT_CENTS)
    r = rp.replay_episode(ep, entry_strategy(waits), lambda t: (0.06, 0.015),
                          RunConfig("paper", 0.0, 0.0, entry_max_age(waits), 1), EdgeCache())
    assert r.entered and r.state.age_s == pytest.approx(2.5) and r.state.net_cents >= 1.0
    plain = run_one(ep, AgeSchedule(0.04, 0.15, 300))
    assert plain.entered and plain.state.age_s == pytest.approx(0.05)
    assert plain.outcome == "refused"
    capped = run_one(ep, FixedAge(0.04, min_cents=1.0))            # max_age 1 s: never sees it
    assert not capped.entered
    assert entry_max_age(waits) == math.inf and entry_max_age(0.04) == 0.04
    assert entry_text(waits) == "0.04 s, 0.15 s in the last 5 min, waiting for a 1 c edge"
    assert entry_text(entry_record(waits)) == entry_text(waits)
    assert entry_text(with_wait(0.04, 1.0)) == "0.04 s, waiting for a 1 c edge"
    assert with_wait(0.04, 0.0) == 0.04
    assert FixedAge(0.04).params() == FixedAge(0.04, min_cents=0.0).params()


# --- end to end against a research database -----------------------------------------------

def research_db(path, trade_net=None):
    """Writes a research database with one session, one pair, two episodes and a probe run."""
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE collector_sessions (id INTEGER PRIMARY KEY, session_uid TEXT, config TEXT);
        CREATE TABLE pair_snapshots (id INTEGER PRIMARY KEY, kalshi_id TEXT, pm_id TEXT,
            asset TEXT, routed TEXT, fees TEXT, kalshi_close TEXT, pm_close TEXT);
        CREATE TABLE markets (venue TEXT, market_id TEXT, snapshot TEXT, updated_at TEXT);
        CREATE TABLE episode_recordings (id INTEGER PRIMARY KEY, episode_uid TEXT,
            session_uid TEXT, kalshi_id TEXT, pm_id TEXT, started_at TEXT, ended_at TEXT,
            end_reason TEXT, recorded_until TEXT, status TEXT);
        CREATE TABLE opportunities (id INTEGER PRIMARY KEY, episode_uid TEXT, open_leg TEXT,
            open_cents REAL);
        CREATE TABLE pair_ticks (id INTEGER PRIMARY KEY, seq INTEGER, kalshi_id TEXT,
            pm_id TEXT, received_at TEXT, k_synced INT, pm_synced INT, k_bids TEXT, k_asks TEXT,
            pm_bids TEXT, pm_asks TEXT, k_exchange_at TEXT, pm_exchange_at TEXT,
            k_age_ms REAL, pm_age_ms REAL);
        CREATE TABLE latency_probes (id INTEGER PRIMARY KEY, at TEXT, venue TEXT,
            median_ms REAL, samples_ms TEXT);
        CREATE TABLE monitor_heartbeats (id INTEGER PRIMARY KEY, at TEXT, survival_active INT);
        CREATE TABLE paper_trades (id INTEGER PRIMARY KEY, started_at TEXT, kalshi_id TEXT,
            pm_id TEXT, status TEXT, planned REAL, locked_net REAL, realized_loss REAL,
            detail TEXT);
    """)
    iso = lambda off: rp_iso(T0 + off)  # noqa: E731
    db.execute("INSERT INTO collector_sessions VALUES (1, 's1', ?)", (json.dumps(
        {"survival": {"survival_keep_min_s": 0.1, "survival_short_sample": 0.25}}),))
    db.execute("INSERT INTO pair_snapshots VALUES (1, 'K', 'P', 'btc', ?, ?, ?, ?)", (
        json.dumps(["auto_approved", "equivalent", "same", None]),
        json.dumps({"kalshi_rate": "0.07", "pm_rate": "0.0695", "kalshi_quantum": "0.0001"}),
        iso(600), iso(600)))
    db.execute("INSERT INTO markets VALUES ('kalshi', 'K', '{\"tick_size\": \"0.01\"}', 'x')")
    # e-long lasts 0.5 s; e-short lasts 0.05 s, below keep_min, so it weighs 1 / 0.25.
    db.execute("INSERT INTO episode_recordings VALUES (1, 'e-long', 's1', 'K', 'P', ?, ?, "
               "'edge_gone', ?, 'complete')", (iso(0), iso(0.5), iso(3)))
    db.execute("INSERT INTO episode_recordings VALUES (2, 'e-short', 's1', 'K', 'P', ?, ?, "
               "'edge_gone', ?, 'complete')", (iso(10), iso(10.05), iso(12)))
    db.execute("INSERT INTO opportunities VALUES (1, 'e-long', 'kalshi', 4.0)")
    lv = lambda levels: json.dumps([[str(p), str(s)] for p, s in levels])  # noqa: E731
    for i, (off, k, pm) in enumerate([(0.0, K_EDGE, PM_EDGE), (0.2, K_EDGE, PM_EDGE),
                                      (0.5, K_GONE, PM_EDGE), (10.0, K_EDGE, PM_EDGE),
                                      (10.05, K_GONE, PM_EDGE)]):
        db.execute("INSERT INTO pair_ticks VALUES (?, ?, 'K', 'P', ?, 1, 1, ?, ?, ?, ?, ?, ?, "
                   "0, 0)", (i + 1, i, iso(off), lv(k["k_bids"]), lv(k["k_asks"]),
                             lv(pm["pm_bids"]), lv(pm["pm_asks"]), iso(off), iso(off)))
    for venue, ms in (("polymarket_us", [60.0]), ("kalshi", [15.0])):
        db.execute("INSERT INTO latency_probes (at, venue, median_ms, samples_ms) "
                   "VALUES (?, ?, ?, ?)", (iso(-60), venue, ms[0], json.dumps(ms)))
    db.executemany("INSERT INTO monitor_heartbeats (at, survival_active) VALUES (?, 1)",
                   [(iso(-30 + 60 * m),) for m in range(60)])
    if trade_net is not None:
        detail = {"timings": {"leg1_send": 0.1, "leg1_ack": 60.1, "leg2_0_send": 60.2,
                              "leg2_0_ack": 75.2}}
        db.execute("INSERT INTO paper_trades VALUES (1, ?, 'K', 'P', 'hedged', 10, ?, 0, ?)",
                   (iso(0.2), trade_net, json.dumps(detail)))
    db.commit()
    return db


def rp_iso(t):
    from moneymaker.research.tape import utc_text
    return utc_text(t)


def test_loads_episodes_with_weights_and_tape(tmp_path):
    db = research_db(tmp_path / "r.db")
    eps = load_episodes(db, rp_iso(T0 - 1), rp_iso(T0 + 100))
    weights = {e.uid: e.weight for e in eps}
    assert weights == {"e-long": 1.0, "e-short": 4.0}
    long = next(e for e in eps if e.uid == "e-long")
    assert long.opener == "kalshi" and long.pair.k_quantum == 0.0001
    assert len(long.tape.states) == 5


def test_window_run_checks_paper_and_stores(tmp_path):
    db = research_db(tmp_path / "r.db", trade_net=0.0)
    since, until = rp_iso(T0 - 60), rp_iso(T0 + 3540)
    probe = replay_window(db, FixedAge(0.1), since=since, until=until,
                          latency=LatencyModel.parse("probe"))
    # Fill the paper trade's net with what the replay locks, then check agreement.
    hedged = next(r for r in probe.results if r.entered)
    db.execute("UPDATE paper_trades SET locked_net = ?", (hedged.result.locked_net,))
    rr = replay_window(db, FixedAge(0.1), since=since, until=until,
                       latency=LatencyModel.parse("probe"))
    s = rr.check.summary()
    assert s["compared"] == 1 and s["agree"] == 1
    assert rr.hours == pytest.approx(1.0)
    run_id = save(db, rr, FixedAge(0.1))
    rows = dict(db.execute("SELECT episode_uid, outcome FROM replay_results WHERE run_id = ?",
                           (run_id,)).fetchall())
    assert rows == {"e-long": "hedged", "e-short": "not_alive"}
    assert db.execute("SELECT paper_trade_id FROM replay_results WHERE episode_uid = 'e-long'"
                      ).fetchone()[0] == 1


def test_probe_latency_uses_the_run_before_the_trade():
    runs = ProbeRuns({"polymarket_us": [(0.0, [0.05]), (100.0, [0.2])], "kalshi": [(0.0, [0.01])]})
    from moneymaker.research.latency import Latencies
    lat = Latencies(LatencyModel.parse("probe"), runs, 0.0, 200.0)
    assert lat.draw(50.0, random.Random(1)) == (0.05, 0.01)
    assert lat.draw(150.0, random.Random(1)) == (0.2, 0.01)
    assert Latencies(LatencyModel.parse("p50"), runs, 0.0, 200.0).draw(1.0, random.Random()) \
        in ((0.05, 0.01), (0.2, 0.01))
    assert Timing(0.06, 0.015, 0.08, 0.007, "lagged").read_after_send("pm") == pytest.approx(0.11)
    assert ExecParams().retries == 2
def test_exchange_fill_reads_pm_book_on_pm_clock():
    """A PM move made before our order arrived but published late must count: on PM's clock
    the ask was gone when the order landed, though our feed still showed it."""
    from moneymaker.research.tape import State, Tape

    def st(t, ex, ask):
        return State(t, True, True, [], [], [(0.40, 50.0)], [(ask, 50.0)], t, ex, 0.0, 0.0)

    tape = Tape()
    for s in (st(10.000, 9.950, 0.45),   # what we saw at the signal
              st(10.400, 10.010, 0.60)):  # moved on PM at 10.010, reached us 390 ms later
        tape.times.append(s.t)
        tape.states.append(s)
    for _ in range(3):
        tape.times.append(tape.times[-1] + 1.0)
        tape.states.append(st(tape.times[-1], tape.times[-1] - 0.03, 0.60))
    assert tape.pm_at_exchange(10.005).pm_asks[0][0] == 0.45   # before the move
    assert tape.pm_at_exchange(10.020).pm_asks[0][0] == 0.60   # after it, on PM's clock
    assert tape.at(10.020).pm_asks[0][0] == 0.45               # our receive-time view
    assert tape.pm_at_exchange(13.5) == "beyond"
