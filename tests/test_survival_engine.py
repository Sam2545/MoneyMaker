import asyncio
import math
from datetime import timedelta

import pytest
from test_monitor import T0, Clock, kalshi_book, pm_book
from test_survival_recorder import pair

from moneymaker.matching.store import MatchStore
from moneymaker.monitor import Monitor
from moneymaker.opportunities import iso
from moneymaker.survival.engine import (
    EngineConfig,
    Fit,
    SurvivalEngine,
    compute_fit,
    fit_strata,
)
from moneymaker.survival.km import fit, from_counts
from moneymaker.survival.recorder import TickWriter
from moneymaker.survival.report import calibration, calibration_lines, fit_lines, latest_fit
from moneymaker.survival.strata import strata


def test_km_matches_the_textbook_estimate_with_censoring():
    """Ends at 1 (event), 2 (censored), 3 and 4 (events) should give 0.75, 0.75, 0.375, 0."""
    c = fit([(1, True), (2, False), (3, True), (4, True)], step=1.0, t_max=5)
    assert c.at_risk[:5] == (4, 4, 3, 2, 1)
    assert [c.survival(t) for t in (1, 2, 3, 4, 5)] == [1.0, 0.75, 0.75, 0.375, 0.0]
    assert c.greenwood[2] == pytest.approx(1 / 12)


def test_grid_rounds_ages_up_and_conditional_divides_survival():
    """Half the episodes ending at 0.5 s should halve survival just after 0.5 s."""
    c = fit([(0.5, True)] * 5 + [(1.0, True)] * 5, step=0.01, t_max=2)
    assert c.survival(0.5) == 1.0 and c.survival(0.505) == 0.5 and c.survival(1.01) == 0.0
    got = c.conditional(0.6, 0.35)
    assert got is not None and got[0] == pytest.approx(1.0) and got[2] == 5
    assert c.conditional(1.8, 0.35) is None


def test_curve_counts_round_trip():
    """A curve rebuilt from its stored counts should give the same survival."""
    c = fit([(0.3, True), (0.7, False), (1.2, True), (9.0, True)], step=0.01, t_max=2)
    j = c.to_json()
    back = from_counts(j["step"], j["at_risk"], j["terminated"], j["censored"])
    assert back.s == c.s


def test_strata_buckets():
    """An episode should land in one bucket per dimension."""
    assert strata(2.4, 400, "btc", "pm") == {
        "all": "all", "edge": "edge:2-5c", "left": "left:5-10m", "asset": "asset:btc",
        "opener": "opener:pm"}
    assert strata(None, None, None, None)["edge"] == "edge:unknown"


def test_compute_fit_reads_closed_15min_episodes_and_open_ones(tmp_path):
    """The fit should use closed 15-minute episodes in the window plus open ones as censored."""
    path = tmp_path / "f.db"
    store = MatchStore(path)
    base = {"kalshi_id": "K", "pm_id": "p", "label": "L", "max_cents_per_contract": 1.0,
            "max_contracts": 5.0, "max_net": 0.05, "capital_at_max": 4.9, "updates": 2,
            "asset": "btc", "open_cents": 1.5, "seconds_to_close": 100, "open_leg": "pm"}
    for i, (horizon, reason, censored) in enumerate((
            ("15min", "edge_gone", 0), ("15min", "shutdown", 1), ("hourly", "edge_gone", 0),
            ("15min", None, None))):
        store.add_opportunity(dict(base, started_at=iso(T0 - timedelta(hours=1)),
                                   ended_at=iso(T0), duration_s=0.5 + i, horizon=horizon,
                                   end_reason=reason, censored=censored, episode_uid=f"e{i}"))
    store.close()
    cfg = EngineConfig()
    new, rows = compute_fit(path, T0, cfg, [(0.2, strata(1.5, 100, "btc", "pm"))], "s")
    allc = new.curves["all"]
    assert allc.n == 3 and sum(allc.terminated) == 1 and sum(allc.censored) == 2
    assert {r[1][5] for r in rows} == {"all", "edge:1-2c", "left:0-5m", "asset:btc",
                                       "opener:pm"}


def test_compute_fit_leaves_out_episodes_before_valid_since(tmp_path):
    """Episodes that started before valid_since were measured by a lagging monitor, so the fit
    should skip them and start its stored window there."""
    path = tmp_path / "v.db"
    store = MatchStore(path)
    base = {"kalshi_id": "K", "pm_id": "p", "label": "L", "max_cents_per_contract": 1.0,
            "max_contracts": 5.0, "max_net": 0.05, "capital_at_max": 4.9, "updates": 2,
            "asset": "btc", "open_cents": 1.5, "seconds_to_close": 100, "open_leg": "pm",
            "horizon": "15min", "end_reason": "edge_gone", "censored": 0}
    for i, hours in enumerate((30, 3, 1)):
        store.add_opportunity(dict(base, started_at=iso(T0 - timedelta(hours=hours)),
                                   ended_at=iso(T0), duration_s=0.5, episode_uid=f"e{i}"))
    store.close()
    cut = T0 - timedelta(hours=2)
    new, rows = compute_fit(path, T0, EngineConfig(valid_since=cut), [], "s")
    assert new.curves["all"].n == 1
    assert {r[1][3] for r in rows} == {iso(cut)}
    old, _ = compute_fit(path, T0, EngineConfig(valid_since=T0 - timedelta(days=30)), [], "s")
    assert old.curves["all"].n == 3


def engine_setup(tmp_path, durations, min_at_risk=30):
    """Returns a monitor with an engine holding a fit of durations, its clock and store."""
    path = tmp_path / "e.db"
    store = MatchStore(path)
    clock = Clock()
    mon = Monitor(store, clock=clock, session_uid="s1")
    cfg = EngineConfig(min_at_risk=min_at_risk)
    eng = SurvivalEngine("s1", path, TickWriter(path), cfg)
    keys = strata(None, None, None, None)
    curves, _ = fit_strata([(d, t, keys) for d, t in durations], cfg.step, cfg.t_max)
    eng.current = Fit("f1", curves)
    mon.evaluate_listeners.append(eng.on_evaluate)
    mon.close_listeners.append(eng.on_close)
    mon.set_pairs([pair()])
    return mon, clock, store, eng


def predictions(store):
    """Returns stored predictions in insertion order."""
    return [dict(r) for r in store.db.execute("SELECT * FROM survival_predictions ORDER BY id")]


def test_predictions_resolve_as_survived_or_terminated(tmp_path):
    """Predictions due before the episode ends survive; those due after it are terminated."""
    mon, clock, store, eng = engine_setup(tmp_path, [(0.5, True)] * 50 + [(3.0, True)] * 50)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.15)
    mon.on_book("kalshi", kalshi_book("0.41"))
    clock.advance(0.30)
    mon.on_book("kalshi", kalshi_book("0.40"))
    clock.advance(0.03)
    mon.on_book("kalshi", kalshi_book("0.49"))
    asyncio.run(eng.flush())
    rows = predictions(store)
    got = [(r["sample_age_s"], r["age_s"], r["horizon_s"], r["outcome"]) for r in rows]
    assert got == [
        (0.0, 0.0, 0.25, "survived"), (0.0, 0.0, 0.35, "survived"),
        (0.1, 0.15, 0.25, "survived"), (0.1, 0.15, 0.35, "terminated"),
        (0.4, 0.45, 0.25, "terminated"), (0.4, 0.45, 0.35, "terminated"),
    ]
    survived = rows[2]
    assert survived["arrival_cents"] is not None
    expected = eng.current.curves["all"].conditional(0.15, 0.25)[0]
    assert survived["all_c"] == pytest.approx(expected, abs=1e-6)
    assert survived["fit_uid"] == "f1" and survived["edge_stratum"] == "all"


def test_episode_alive_at_t0_plus_horizon_is_not_survived_at_close(tmp_path):
    """An episode ending before a prediction's horizon passes should not count as survived."""
    mon, clock, store, eng = engine_setup(tmp_path, [(2.0, True)] * 40)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.2)
    mon.on_book("kalshi", kalshi_book("0.49"))
    asyncio.run(eng.flush())
    assert {r["outcome"] for r in predictions(store)} == {"terminated"}


def test_skipped_sample_ages_give_one_prediction_at_the_actual_age(tmp_path):
    """A first update at 1.25 s should predict once, at sample 1.0 and age 1.25, not for 0.1-0.9."""
    mon, clock, store, eng = engine_setup(tmp_path, [(5.0, True)] * 40)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(1.25)
    mon.on_book("kalshi", kalshi_book("0.41"))
    eng.tick(clock() + timedelta(seconds=1))
    asyncio.run(eng.flush())
    rows = [r for r in predictions(store) if r["sample_age_s"] > 0]
    assert [(r["sample_age_s"], r["age_s"]) for r in rows] == [(1.0, 1.25), (1.0, 1.25)]
    assert {r["outcome"] for r in rows} == {"survived"}


def test_censored_close_and_stop(tmp_path):
    """A censored ending resolves as censored; stopping resolves the rest as unknown."""
    mon, clock, store, eng = engine_setup(tmp_path, [(5.0, True)] * 40)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    mon.tracker.close_all(clock())
    asyncio.run(eng.flush())
    assert {r["outcome"] for r in predictions(store)} == {"censored"}
    mon.set_pairs([pair()])
    clock.advance(10)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.51"))
    asyncio.run(eng.stop(clock()))
    assert predictions(store)[-1]["outcome"] == "unknown"


def test_thin_groups_fall_back_to_all(tmp_path):
    """A group under the at-risk floor should report the all curve's C and stratum all."""
    mon, clock, store, eng = engine_setup(tmp_path, [(5.0, True)] * 10, min_at_risk=30)
    eng.current.curves["edge:unknown"] = fit([(0.1, True)] * 10, 0.01, 6)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    mon.tracker.close_all(clock())
    asyncio.run(eng.flush())
    r = predictions(store)[0]
    assert r["edge_stratum"] == "all" and r["edge_c"] == r["all_c"]


def test_no_fit_means_no_predictions(tmp_path):
    """Before the first fit the engine should track episodes without predicting."""
    mon, _clock, store, eng = engine_setup(tmp_path, [(1.0, True)] * 40)
    eng.current = None
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    asyncio.run(eng.flush())
    assert predictions(store) == []


def test_refit_stores_one_row_per_stratum_and_reports(tmp_path):
    """A refit should store each stratum and the report should render it and calibration."""
    _mon, _clock, store, eng = engine_setup(tmp_path, [(1.0, True)] * 40)
    store.add_opportunity({
        "kalshi_id": "K", "pm_id": "p", "label": "L", "started_at": iso(T0 - timedelta(hours=1)),
        "ended_at": iso(T0), "duration_s": 0.7, "max_cents_per_contract": 1.0,
        "max_contracts": 5.0, "max_net": 0.05, "capital_at_max": 4.9, "updates": 2,
        "horizon": "15min", "end_reason": "edge_gone", "censored": 0, "episode_uid": "e"})
    asyncio.run(eng.refit(T0, []))
    asyncio.run(eng.flush())
    fit_at, _rows = latest_fit(store.db)
    assert fit_at == iso(T0)
    assert any("no survival fit" in x for x in fit_lines(None, [], (0.25, 0.35), 30))
    store.db.executemany(
        "INSERT INTO survival_predictions (fit_uid, episode_uid, predicted_at, sample_age_s, "
        "age_s, horizon_s, all_c, all_at_risk, edge_c, left_c, asset_c, opener_c, outcome, "
        "resolved_at) VALUES ('f', 'e', ?, 0, 0, 0.35, ?, 50, ?, ?, ?, ?, ?, 'x')",
        [(iso(T0), c, c, c, c, c, o) for c, o in
         ((0.85, "survived"), (0.85, "survived"), (0.85, "terminated"), (0.15, "terminated"),
          (0.5, "censored"))])
    store.db.commit()
    cal = calibration(store.db, "0", 0.35)
    assert cal["n"] == 4 and cal["censored"] == 1
    assert {b["bin"]: (b["n"], round(b["observed"], 3)) for b in cal["bins"]} == {
        "0.1-0.2": (1, 0.0), "0.8-0.9": (3, 0.667)}
    assert math.isclose(cal["brier"], (0.15**2 * 2 + 0.85**2 + 0.15**2) / 4)
    assert "Brier" in "\n".join(calibration_lines(store.db, "0", 0.35))


def test_refit_in_a_separate_process_gives_the_same_fit(tmp_path):
    """The monitor's process refit should store the same strata as a thread refit."""
    _mon, _clock, store, eng = engine_setup(tmp_path, [(1.0, True)] * 40)
    store.add_opportunity({
        "kalshi_id": "K", "pm_id": "p", "label": "L", "started_at": iso(T0 - timedelta(hours=1)),
        "ended_at": iso(T0), "duration_s": 0.7, "max_cents_per_contract": 1.0,
        "max_contracts": 5.0, "max_net": 0.05, "capital_at_max": 4.9, "updates": 2,
        "horizon": "15min", "end_reason": "edge_gone", "censored": 0, "episode_uid": "e"})
    asyncio.run(eng.refit(T0, []))
    threaded = sorted(eng.current.curves)
    eng.processes = True
    try:
        asyncio.run(eng.refit(T0, []))
        assert eng.pool is not None and eng.refits == 2
        assert sorted(eng.current.curves) == threaded
    finally:
        eng.close_pool()
    assert eng.pool is None
