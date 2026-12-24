import sqlite3

import numpy as np
import pytest
from test_research_replay import K_EDGE, K_GONE, T0, episode, research_db, rp_iso, run_one, state

from moneymaker.research import search, stress, survival
from moneymaker.research.replay import ExecParams
from moneymaker.research.search import AgeRow, Matrix, SearchConfig, bootstrap_sums, choose, curve
from moneymaker.research.strategies import FixedAge


def row(age, v_lo):
    return AgeRow(age, 0, 0, 0, 0, v_lo, 0, 0, 0, 0, 0, 0)


def test_choose_prefers_a_flat_region_to_a_spike():
    rows = [row(0.00, 1), row(0.01, 9), row(0.02, 1), row(0.03, 1),
            row(0.04, 5), row(0.05, 5), row(0.06, 5), row(0.07, 5), row(0.08, 5)]
    a_star, lo, hi = choose(rows, smooth_s=0.02)
    assert a_star == 0.06 and (lo, hi) == (0.04, 0.08)


def test_bootstrap_resamples_whole_blocks():
    values = np.array([[1.0, 2.0], [3.0, 4.0], [10.0, 20.0]])
    blocks = np.array([0, 0, 1])
    sums = bootstrap_sums(values, blocks, reps=2000, seed=3)
    # Each repetition draws two blocks: block 0 totals (4, 6), block 1 (10, 20).
    assert set(map(tuple, sums.tolist())) <= {(8.0, 12.0), (14.0, 26.0), (20.0, 40.0)}
    assert sums.mean(0) == pytest.approx([14.0, 26.0], rel=0.05)


def test_curve_scales_to_a_day_and_compares_with_current():
    eps = [episode([state(0.0)]), episode([state(0.0)])]
    m = Matrix(eps, (0.0, 0.1), profit=np.array([[1.0, 2.0], [1.0, 2.0]]),
               unknown=np.zeros((2, 2)), traded=np.ones((2, 2)), one_sided=np.zeros((2, 2)),
               unwind_loss=np.zeros((2, 2)), blocks=np.array([0, 1]), starts=np.zeros(2))
    rows = curve(m, hours=12.0, current=0, cfg=SearchConfig(bootstrap=200))
    assert rows[1].v == pytest.approx(8.0)          # $4 over 12 recorded hours
    assert rows[0].d_lo == rows[0].d_hi == 0.0
    assert rows[1].d_lo > 0


def test_unknowns_lower_v_low():
    eps = [episode([state(0.0)]), episode([state(0.0)])]
    m = Matrix(eps, (0.0,), profit=np.array([[2.0], [0.0]]), unknown=np.array([[0.0], [1.0]]),
               traded=np.array([[1.0], [0.0]]), one_sided=np.zeros((2, 1)),
               unwind_loss=np.array([[0.5], [0.0]]), blocks=np.array([0, 1]),
               starts=np.zeros(2))
    r = curve(m, hours=24.0, current=0, cfg=SearchConfig(bootstrap=50))[0]
    assert r.v == pytest.approx(2.0) and r.v_low == pytest.approx(1.5)
    assert r.v_high == pytest.approx(4.0)


def test_search_end_to_end_and_saves(tmp_path):
    db = research_db(tmp_path / "r.db")
    since, until = rp_iso(T0 - 60), rp_iso(T0 + 3540)
    r = search.search(db, since, until, SearchConfig(bootstrap=100), current=0.15)
    assert len(r.full) == 101 and r.a_star is not None
    traded = {x.age: x.trades for x in r.full}
    assert traded[0.1] == 1 and traded[0.5] == 0
    assert search.save(db, r) == 1
    assert search.latest_a_star(db) == r.a_star
    assert search.summary_lines(r)[-1].startswith("test (")


def test_current_age_comes_from_the_newest_session(tmp_path):
    db = research_db(tmp_path / "r.db")
    assert search.current_age(db) == search.DEFAULT_CURRENT_AGE
    db.execute("INSERT INTO collector_sessions VALUES (2, 's2', ?)",
               ('{"paper_min_signal_age_s": 0.2}',))
    assert search.current_age(db) == 0.2



def test_the_current_entry_carries_the_minimum_edge_wait(tmp_path):
    """A session with PAPER_WAIT_MIN_EDGE gives a current entry, and a search, that wait for
    the 1 c edge; without it they enter at the age."""
    from moneymaker.research.strategies import AgeSchedule, entry_wait

    db = research_db(tmp_path / "r.db")
    db.execute("INSERT INTO collector_sessions VALUES (2, 's2', ?)",
               ('{"paper_min_signal_age_s": 0.04, "paper_late_min_signal_age_s": 0.15, '
                '"paper_late_window_s": 120}',))
    assert search.current_wait_cents(db) == 0.0
    assert search.current_entry(db) == AgeSchedule(0.04, 0.15, 120.0)
    db.execute("INSERT INTO collector_sessions VALUES (3, 's3', ?)",
               ('{"paper_min_signal_age_s": 0.04, "paper_late_min_signal_age_s": 0.15, '
                '"paper_late_window_s": 120, "paper_wait_min_edge": true}',))
    assert search.current_wait_cents(db) == 1.0
    cur = search.current_entry(db)
    assert entry_wait(cur) == 1.0 and (cur.early_age, cur.late_age) == (0.04, 0.15)
    db.execute("INSERT INTO collector_sessions VALUES (4, 's4', ?)",
               ('{"paper_min_signal_age_s": 0.05, "paper_wait_min_edge": true}',))
    assert entry_wait(search.current_entry(db)) == 1.0


def test_survival_fits_only_fifteen_minute_series(tmp_path):
    db = sqlite3.connect(tmp_path / "s.db")
    db.execute("CREATE TABLE opportunities (kalshi_id TEXT, started_at TEXT, ended_at TEXT, "
               "end_reason TEXT, open_cents REAL, seconds_to_close REAL, open_leg TEXT, "
               "horizon TEXT)")
    rows = [("KXBTC15M-A", 0.0, 0.05, "edge_gone", "kalshi"),
            ("KXBTC15M-A", 1.0, 1.30, "edge_gone", "pm"),
            ("KXETH15M-B", 2.0, 2.20, "book_unsynced", "kalshi"),
            ("KXBTCD-26DEC", 3.0, 9.0, "edge_gone", "kalshi")]
    for k, s, e, reason, opener in rows:
        db.execute("INSERT INTO opportunities VALUES (?, ?, ?, ?, 1.5, 400, ?, '15min')",
                   (k, rp_iso(T0 + s), rp_iso(T0 + e), reason, opener))
    f = survival.fit(db, rp_iso(T0 - 1), rp_iso(T0 + 100))
    assert f.curves["all"].n == 3
    assert f.curves["all"].survival(0.1) == pytest.approx(2 / 3)
    assert set(f.curves) >= {"asset:btc", "asset:eth", "opener:pm", "edge:1-2c", "left:5-10m"}
    assert survival.save(db, f) == 1


def test_stress_settings_change_the_trade():
    pm_gone_slowly = [state(0.0), state(0.2), state(0.265, k=K_GONE), state(0.5, k=K_GONE)]
    ep = episode(pm_gone_slowly, end=0.265)
    normal = run_one(ep, FixedAge(0.1))
    worst = run_one(ep, FixedAge(0.1, ExecParams(worst_unwind=True)))
    assert normal.outcome == worst.outcome == "unwound"
    assert worst.result.unwind_loss >= normal.result.unwind_loss
    two_levels = dict(k_bids=[(0.38, 100.0)], k_asks=[(0.40, 100.0), (0.41, 100.0)])
    ep2 = episode([state(0.0, k=two_levels), state(0.2, k=two_levels)], end=0.5)
    top_gone = run_one(ep2, FixedAge(0.1, ExecParams(drop_hedge_top=True)))
    assert top_gone.result.k_fill_price == pytest.approx(0.41)
    assert K_EDGE["k_asks"][0][0] == 0.40


def test_scale_fees_and_peak_capital():
    eps = stress.scale_fees([episode([state(0.0)])], 1.2)
    assert eps[0].pair.k_rate == pytest.approx(0.084)
    r = run_one(episode([state(0.0), state(0.2), state(0.4)], end=0.5), FixedAge(0.1))
    assert stress.peak_capital([r, r]) == pytest.approx(2 * 10 * (0.45 + 0.40))


def test_stress_end_to_end(tmp_path):
    db = research_db(tmp_path / "r.db")
    r = stress.stress(db, rp_iso(T0 - 60), rp_iso(T0 + 3540), {"current": 0.1})
    base = r.table["current"]["base (probe latency, median feed lag)"]
    assert base["trades"] == 1 and base["per_day"] > 0
    assert "error" in r.table["current"]["cold connection"]     # fixture has no idle times
    assert r.extras["current"]["breakeven_pm_ms"] is not None
    assert stress.save(db, r) == 1
