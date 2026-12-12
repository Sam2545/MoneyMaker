import asyncio
import json
from datetime import timedelta

from test_autoapprove import ETH_K, ETH_P, market
from test_monitor import T0, Clock, kalshi_book, pm_book

from moneymaker.matching.store import MatchStore, Routed
from moneymaker.monitor import Monitor, MonitoredPair, survival_should_run
from moneymaker.survival.recorder import RecorderConfig, SurvivalRecorder, TickWriter


def pair(close_in: timedelta | None = timedelta(minutes=10)) -> MonitoredPair:
    """Returns the ETH fixture pair closing close_in after T0."""
    close = None if close_in is None else T0 + close_in
    k = market(ETH_K).model_copy(update={"close_time": close})
    p = market(ETH_P).model_copy(update={"close_time": close})
    return MonitoredPair(k, p, "auto_approved", Routed("auto_approved", "equivalent", "same"),
                         "eth", "KXETHD <-> x")


def setup(tmp_path, close_in=timedelta(minutes=10), **cfg):
    """Returns a monitor with a recorder on a file database, its clock and the store."""
    path = tmp_path / "m.db"
    store = MatchStore(path)
    clock = Clock()
    mon = Monitor(store, clock=clock, session_uid="s1")
    config = RecorderConfig(recovery_s=0.0, **cfg)
    rec = SurvivalRecorder("s1", TickWriter(path), config, fee_model=lambda: mon.fee_model)
    mon.evaluate_listeners.append(rec.on_evaluate)
    mon.close_listeners.append(rec.on_close)
    mon.set_pairs([pair(close_in)])
    return mon, clock, store, rec


def ticks(store: MatchStore) -> list[dict]:
    """Returns every stored tick in order."""
    return [dict(r) for r in store.db.execute("SELECT * FROM episode_ticks ORDER BY seq")]


def recordings(store: MatchStore) -> list[dict]:
    """Returns every stored recording row."""
    return [dict(r) for r in store.db.execute("SELECT * FROM episode_recordings")]


def test_records_live_and_post_ticks_then_finishes(tmp_path):
    """A 15-minute episode should be recorded from open through the post window."""
    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.2)
    mon.on_book("kalshi", kalshi_book("0.41"))
    clock.advance(0.2)
    mon.on_book("kalshi", kalshi_book("0.49"))
    clock.advance(0.3)
    mon.on_book("pm", pm_book("0.51"))
    clock.advance(1.0)
    mon.on_book("pm", pm_book("0.52"))
    rec.expire(clock())
    asyncio.run(rec.flush())
    rows = ticks(store)
    assert [r["phase"] for r in rows] == ["live", "live", "post", "post"]
    assert [r["offset_ms"] for r in rows] == [0.0, 200.0, 400.0, 700.0]
    assert [r["seq"] for r in rows] == [1, 2, 3, 4]
    assert json.loads(rows[0]["k_asks"]) == [["0.40", "100"]]
    assert rows[0]["k_synced"] == 1 and rows[2]["net_cents"] is None
    [r] = recordings(store)
    assert (r["status"], r["ticks"], r["end_reason"]) == ("complete", 4, "edge_gone")
    [opp] = store.opportunities_between("0", "9")
    assert opp["record_status"] == "recorded" and opp["horizon"] == "15min"
    [snap] = store.db.execute("SELECT * FROM pair_snapshots").fetchall()
    assert json.loads(snap["fees"])["kalshi_rate"]


def test_other_horizons_are_not_recorded(tmp_path):
    """An episode on a pair closing in hours should not be recorded."""
    mon, clock, store, rec = setup(tmp_path, close_in=timedelta(hours=3))
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(1)
    mon.on_book("kalshi", kalshi_book("0.49"))
    asyncio.run(rec.flush())
    assert ticks(store) == []
    assert store.opportunities_between("0", "9")[0]["record_status"] == "not_recorded"


def test_unchanged_state_is_not_ticked_again(tmp_path):
    """The same books and edge evaluated twice should give one tick."""
    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.1)
    mon.on_book("pm", pm_book("0.50"))
    asyncio.run(rec.flush())
    assert len(ticks(store)) == 1


def test_sequence_only_changes_are_not_ticked(tmp_path):
    """A Kalshi delta beyond the recorded depth moves seq but should not add a tick."""
    mon, clock, store, rec = setup(tmp_path, book_depth=1)
    k = kalshi_book("0.40")
    k.seq = 1
    mon.on_book("kalshi", k)
    mon.on_book("pm", pm_book("0.50"))
    deeper = kalshi_book("0.40")
    deeper.yes_asks[deeper.yes_asks and max(deeper.yes_asks) + 1] = 5
    deeper.seq = 2
    clock.advance(0.1)
    mon.on_book("kalshi", deeper)
    asyncio.run(rec.flush())
    assert len(ticks(store)) == 1


def test_full_queue_drops_and_marks_overflow(tmp_path):
    """Ticks past the queue limit should be counted as dropped and end the recording as overflow."""
    mon, clock, store, rec = setup(tmp_path, queue_max=1)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.1)
    mon.on_book("kalshi", kalshi_book("0.41"))
    clock.advance(0.1)
    mon.on_book("kalshi", kalshi_book("0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    [r] = recordings(store)
    assert r["status"] == "overflow" and r["dropped"] == 2 and rec.dropped == 2


def test_long_episode_is_truncated(tmp_path):
    """An episode outliving the recording window should stop recording as truncated."""
    mon, clock, store, rec = setup(tmp_path, max_age_s=1.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(3)
    mon.on_book("kalshi", kalshi_book("0.41"))
    asyncio.run(rec.flush())
    [r] = recordings(store)
    assert r["status"] == "truncated" and len(ticks(store)) == 1


def test_stop_and_pause_end_recordings_as_incomplete(tmp_path):
    """Shutting down or pausing mid-recording should mark the recording incomplete."""
    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    rec.set_active(False, clock())
    rec.set_active(True, clock())
    clock.advance(0.1)
    mon.on_book("kalshi", kalshi_book("0.41"))
    asyncio.run(rec.stop(clock()))
    assert [r["status"] for r in recordings(store)] == ["incomplete"]
    assert len(ticks(store)) == 1


def test_recording_never_starts_mid_episode(tmp_path):
    """Turning recording on while an episode is open should not record it from a late offset."""
    mon, clock, store, rec = setup(tmp_path)
    rec.set_active(False, clock())
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    rec.set_active(True, clock())
    clock.advance(0.1)
    mon.on_book("kalshi", kalshi_book("0.41"))
    asyncio.run(rec.flush())
    assert ticks(store) == [] and recordings(store) == []


def test_alternate_mode_switches_each_block():
    """Alternate mode should record in even blocks only; on always; off never."""
    assert [survival_should_run("alternate", t * 60, 60) for t in (0, 59, 60, 119, 120)] == [
        True, True, False, False, True]
    assert survival_should_run("on", 1e6, 60) and not survival_should_run("off", 0, 60)


def test_post_window_covers_both_legs_and_the_unwind():
    """The post window should be two PM round trips, one Kalshi round trip and recovery."""
    cfg = RecorderConfig(pm_latency_s=0.25, kalshi_latency_s=0.10, recovery_s=2.0, max_age_s=5)
    assert round(cfg.post_s, 6) == 2.6 and round(cfg.record_s, 6) == 7.6


def test_bench_compares_on_and_off_minutes(tmp_path):
    """The bench should take medians per state and pass within the overhead limits."""
    from moneymaker.survival.measure import bench_summary, render_bench

    store = MatchStore(tmp_path / "b.db")
    for i in range(60):
        on = i % 2
        store.add_heartbeat({"at": f"2026-12-12T00:{i:02d}:00", "survival_active": on,
                             "updates": 100, "book_us_p50": 20, "book_us_p95": 40,
                             "book_us_p99": 60 + 10 * on, "loop_lag_ms_p95": 1,
                             "loop_lag_ms_p99": 2 + 0.5 * on, "survival_us_p99": 8,
                             "survival_dropped": 0})
    s = bench_summary(store.db, "2026-12-12")
    assert s["delta"]["book_us_p99"] == 10 and s["delta"]["loop_lag_ms_p99"] == 0.5
    assert s["enough"] and s["passed"] and "PASS" in render_bench(s)


def test_storage_counts_recorded_rows(tmp_path):
    """The storage summary should count rows per recording table."""
    from moneymaker.survival.measure import render_storage, storage_summary

    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.5)
    mon.on_book("kalshi", kalshi_book("0.41"))
    asyncio.run(rec.flush())
    s = storage_summary(store.db)
    assert s["tables"]["episode_ticks"]["rows"] == 2
    assert "episode_ticks" in render_storage(s)
