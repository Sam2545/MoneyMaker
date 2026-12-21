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
    config = RecorderConfig(**{"recovery_s": 0.0, "keep_min_s": 0.0, **cfg})
    rec = SurvivalRecorder("s1", TickWriter(path), config, fee_model=lambda: mon.fee_model)
    mon.evaluate_listeners.append(rec.on_evaluate)
    mon.close_listeners.append(rec.on_close)
    mon.set_pairs([pair(close_in)])
    return mon, clock, store, rec


def ticks(store: MatchStore) -> list[dict]:
    """Returns every stored tick in order."""
    return [dict(r) for r in store.db.execute("SELECT * FROM pair_ticks ORDER BY seq")]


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
    assert [r["received_at"][17:23] for r in rows] == ["00.000", "00.200", "00.400", "00.700"]
    assert [r["seq"] for r in rows] == [1, 2, 3, 4]
    assert {(r["kalshi_id"], r["pm_id"]) for r in rows} == {pair().key}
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
    asyncio.run(rec.stop(clock()))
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
    asyncio.run(rec.stop(clock()))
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
    assert RecorderConfig().max_age_s == 30.0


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
                             "survival_dropped": 0, "k_lag_ms_p50": 50, "k_lag_ms_p95": 80 + 2 * on,
                             "pm_lag_ms_p50": 60, "pm_lag_ms_p95": 90, "listen_ms": 5 * on,
                             "gc_ms": 1, "gc_runs": 3})
    add_episodes(store, recorded=(40, 2), not_recorded=(40, 2))
    s = bench_summary(store.db, "2026-12-12")
    assert s["delta"]["book_us_p99"] == 10 and s["delta"]["loop_lag_ms_p99"] == 0.5
    assert s["delta"]["k_lag_ms_p95"] == 2 and s["long_ratio"] == 1.0
    assert s["enough"] and s["passed"] and "PASS" in render_bench(s)


def add_episodes(store, **groups):
    """Adds 15-minute episodes as status=(count, how many lasted 1 s) per record status."""
    for status, (n, long) in groups.items():
        for i in range(n):
            store.add_opportunity({
                "kalshi_id": f"{status}{i}", "pm_id": "p", "label": "L",
                "started_at": "2026-12-12T00:10:00Z", "ended_at": "2026-12-12T00:10:01Z",
                "duration_s": 1.0 if i < long else 0.05, "max_cents_per_contract": 1.0,
                "max_contracts": 5.0, "max_net": 0.05, "capital_at_max": 4.9, "updates": 2,
                "horizon": "15min", "record_status": status})


def test_bench_fails_when_recording_slows_the_feed_or_stretches_episodes(tmp_path):
    """Recording that adds feed lag or makes episodes look longer should fail the bench."""
    from moneymaker.survival.measure import bench_summary, render_bench

    store = MatchStore(tmp_path / "b.db")
    for i in range(60):
        on = i % 2
        store.add_heartbeat({"at": f"2026-12-12T00:{i:02d}:00", "survival_active": on,
                             "updates": 100, "book_us_p99": 60, "loop_lag_ms_p99": 2,
                             "k_lag_ms_p95": 80 + 30 * on, "pm_lag_ms_p95": 90})
    add_episodes(store, recorded=(40, 6), not_recorded=(40, 2))
    s = bench_summary(store.db, "2026-12-12")
    assert s["long_ratio"] == 3.0 and not s["passed"]
    assert {k for k, ok in s["checks"].items() if not ok} == {"k_lag_ms_p95", "long_ratio"}
    assert "FAIL: k_lag_ms_p95, long_ratio" in render_bench(s)


def test_monitor_records_feed_lag_once_per_exchange_update(tmp_path):
    """Feed lag should be sampled per new exchange time, and listener time totalled."""
    from datetime import UTC, datetime, timedelta

    from moneymaker.monitor import GcProbe, LagProbe, bench_row

    mon, clock, store, rec = setup(tmp_path)
    book = kalshi_book("0.40")
    book.exchange_ts = datetime.now(UTC) - timedelta(milliseconds=200)
    book.updated_ts = book.exchange_ts + timedelta(milliseconds=40)
    mon.on_book("kalshi", book)
    mon.on_book("kalshi", book)
    mon.on_book("pm", pm_book("0.50"))
    assert [round(v) for v in mon.feed_lag_ms["kalshi"]] == [40]
    assert mon.feed_lag_ms["pm"] == [] and mon.listen_s > 0
    gc_probe = GcProbe()
    gc_probe.install()
    try:
        import gc
        gc.collect()
    finally:
        gc_probe.remove()
    assert gc_probe.runs >= 1
    row = bench_row(mon, LagProbe(), rec, "s1", clock(), 3, {}, gc_probe)
    assert row["k_lag_ms_p50"] == 40.0 and row["pm_lag_ms_p50"] is None
    store.add_heartbeat(row)
    got = store.db.execute("SELECT k_lag_ms_p95, gc_runs FROM monitor_heartbeats").fetchone()
    assert got[0] == 40.0 and got[1] >= 1


def test_storage_counts_recorded_rows(tmp_path):
    """The storage summary should count rows per recording table."""
    from moneymaker.survival.measure import render_storage, storage_summary

    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.5)
    mon.on_book("kalshi", kalshi_book("0.41"))
    asyncio.run(rec.stop(clock()))
    s = storage_summary(store.db)
    assert s["tables"]["pair_ticks"]["rows"] == 2
    assert "pair_ticks" in render_storage(s)


def flicker(mon, clock, *steps):
    """Applies (seconds to advance, kalshi ask) steps with the PM book fixed at 0.50."""
    mon.on_book("pm", pm_book("0.50"))
    for wait, ask in steps:
        clock.advance(wait)
        mon.on_book("kalshi", kalshi_book(ask))


def test_overlapping_episodes_share_one_tape(tmp_path):
    """A book state inside two episodes' windows should be written once, counted on both."""
    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.1, "0.49"), (0.1, "0.40"), (0.1, "0.41"), (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert [r["seq"] for r in ticks(store)] == [1, 2, 3, 4, 5]
    rows = sorted(recordings(store), key=lambda r: r["started_at"])
    assert [r["ticks"] for r in rows] == [5, 3]
    assert [r["status"] for r in rows] == ["complete", "complete"]


def test_short_episodes_are_skipped_unless_sampled(tmp_path):
    """An episode ending before keep_min_s should keep no ticks when not in the sample."""
    mon, clock, store, rec = setup(tmp_path, keep_min_s=0.25, short_sample=0.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert ticks(store) == []
    [r] = recordings(store)
    assert (r["status"], r["ticks"]) == ("skipped", 2)
    assert rec.buffered == 0 and rec.tapes == {}
    [opp] = store.opportunities_between("0", "9")
    assert opp["record_status"] == "skipped"


def test_sampled_short_episodes_are_kept(tmp_path):
    """With every short episode in the sample, a short episode should keep its ticks."""
    mon, clock, store, rec = setup(tmp_path, keep_min_s=0.25, short_sample=1.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert len(ticks(store)) == 2 and recordings(store)[0]["status"] == "complete"
    assert store.opportunities_between("0", "9")[0]["record_status"] == "recorded"


def test_migration_marks_old_skipped_recordings(tmp_path):
    """Opening a database made before the fix should relabel skipped recordings' episodes."""
    path = tmp_path / "old.db"
    store = MatchStore(path)
    base = {"pm_id": "p", "label": "L", "started_at": "2026-12-12T00:00:01Z",
            "ended_at": "2026-12-12T00:00:01.1Z", "duration_s": 0.1,
            "max_cents_per_contract": 1.0, "max_contracts": 5.0, "max_net": 0.05,
            "capital_at_max": 4.9, "updates": 2, "session_uid": "s1", "horizon": "15min",
            "record_status": "recorded"}
    for uid, status in (("kept", "complete"), ("dropped", "skipped")):
        store.add_opportunity({**base, "kalshi_id": uid, "episode_uid": uid})
        store.db.execute(
            "INSERT INTO episode_recordings (episode_uid, session_uid, kalshi_id, pm_id, "
            "started_at, recorded_until, status, ticks, dropped) "
            "VALUES (?, 's1', ?, 'p', 'a', 'b', ?, 1, 0)", (uid, uid, status))
    store.db.execute("PRAGMA user_version = 4")
    store.db.commit()
    store.close()
    store = MatchStore(path)
    got = dict(store.db.execute("SELECT episode_uid, record_status FROM opportunities"))
    assert got == {"kept": "recorded", "dropped": "skipped"}


def test_a_kept_episode_keeps_ticks_it_shares_with_a_skipped_one(tmp_path):
    """Ticks covered by a skipped and a kept episode should be written; the skipped
    episode's own ticks should not."""
    mon, clock, store, rec = setup(tmp_path, keep_min_s=0.25, short_sample=0.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.1, "0.49"), (0.1, "0.40"), (0.2, "0.41"), (0.2, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert [r["seq"] for r in ticks(store)] == [3, 4, 5]
    rows = sorted(recordings(store), key=lambda r: r["started_at"])
    assert [r["status"] for r in rows] == ["skipped", "complete"]


def test_ticks_wait_until_every_covering_episode_is_decided(tmp_path):
    """No tick should be written while a recording covering it is still open."""
    mon, clock, store, rec = setup(tmp_path, keep_min_s=0.25, short_sample=0.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.1, "0.41"))
    asyncio.run(rec.flush())
    assert ticks(store) == [] and rec.buffered == 2


def test_episodes_past_five_seconds_are_recorded_in_full(tmp_path):
    """With the default 30 s cap, a 10 s episode should be recorded to its end, untruncated."""
    mon, clock, store, rec = setup(tmp_path, max_age_s=30.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (4, "0.41"), (6, "0.42"), (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    [r] = recordings(store)
    assert (r["status"], len(ticks(store))) == ("complete", 4)


def test_sampling_is_stable_for_a_uid():
    """The same uid should always get the same sampling answer, and share 0 or 1 is exact."""
    from moneymaker.survival.recorder import sampled

    picks = [sampled(f"u{i}", 0.1) for i in range(5000)]
    assert picks == [sampled(f"u{i}", 0.1) for i in range(5000)]
    assert 350 < sum(picks) < 650
    assert not sampled("u1", 0.0) and sampled("u1", 1.0)


def test_states_within_one_slot_keep_only_the_latest(tmp_path):
    """Several states inside one 10 ms slot should leave one row holding the last of them."""
    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.0151, "0.41"), (0.001, "0.42"), (0.001, "0.43"), (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    rows = ticks(store)
    assert [json.loads(r["k_asks"])[0][0] for r in rows] == ["0.40", "0.43", "0.49"]
    assert [r["seq"] for r in rows] == sorted(r["seq"] for r in rows)
    assert rec.coalesced == 2 and recordings(store)[0]["ticks"] == 3


def test_open_and_close_states_are_never_replaced(tmp_path):
    """The rows at an episode's open and close should survive later states in their slot."""
    mon, clock, store, rec = setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.001, "0.41"), (0.1, "0.49"), (0.001, "0.48"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert [json.loads(r["k_asks"])[0][0] for r in ticks(store)] == ["0.40", "0.41", "0.49",
                                                                     "0.48"]


def test_a_zero_tick_ms_keeps_every_state(tmp_path):
    """With the cap off, every state change should get its own row."""
    mon, clock, store, rec = setup(tmp_path, tick_ms=0.0)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.001, "0.41"), (0.001, "0.42"), (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert len(ticks(store)) == 4


def counted_setup(tmp_path, **cfg):
    """Returns setup() with the recorder reading the monitor's book counters, as attached."""
    mon, clock, store, rec = setup(tmp_path, **cfg)
    rec.book_updates = mon.book_updates
    return mon, clock, store, rec


def test_ticks_carry_each_books_message_count(tmp_path):
    """Updates that change nothing are not ticked but still counted on the next row."""
    mon, clock, store, rec = counted_setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.2)
    for _ in range(3):
        mon.on_book("pm", pm_book("0.50"))          # same top: no new row
    mon.on_book("kalshi", kalshi_book("0.41"))
    clock.advance(0.1)
    mon.on_book("kalshi", kalshi_book("0.49"))      # edge gone: the episode ends
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    rows = ticks(store)
    assert [(r["k_updates"], r["pm_updates"]) for r in rows] == [(1, 1), (2, 4), (3, 4)]


def test_a_coalesced_row_keeps_the_latest_counts(tmp_path):
    mon, clock, store, rec = counted_setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    flicker(mon, clock, (0.0151, "0.41"), (0.001, "0.42"), (0.001, "0.43"), (0.1, "0.49"))
    clock.advance(5)
    rec.expire(clock())
    asyncio.run(rec.flush())
    assert [r["k_updates"] for r in ticks(store)] == [1, 4, 5]


def marks(store: MatchStore) -> list[dict]:
    return [dict(r) for r in store.db.execute(
        "SELECT m.*, p.kalshi_id, p.pm_id, p.session_uid FROM pair_marks m "
        "JOIN mark_pairs p ON p.id = m.pair ORDER BY m.id")]


def test_marks_sample_watched_fifteen_minute_pairs(tmp_path):
    mon, clock, store, rec = counted_setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("kalshi", kalshi_book("0.41"))
    rec.mark(clock(), mon.pairs, mon.books)
    asyncio.run(rec.flush())
    [m] = marks(store)
    assert (m["kalshi_id"], m["pm_id"]) == pair().key
    assert m["k_ask_mil"] == 410 and m["k_ask_size_c"] == 10_000 and m["k_synced"] == 1
    assert m["pm_synced"] == 0 and m["pm_bid_mil"] is None
    assert m["session_uid"] == "s1" and m["at_ms"] % 1000 == 0
    assert (m["k_updates"], m["pm_updates"]) == (2, 0)
    assert rec.heartbeat()["survival_marks"] == 1


def test_no_marks_for_later_pairs_or_while_paused(tmp_path):
    mon, clock, store, rec = counted_setup(tmp_path, close_in=timedelta(minutes=40))
    rec.mark(clock(), mon.pairs, mon.books)
    mon2, clock2, store2, rec2 = counted_setup(tmp_path / "b")
    rec2.set_active(False, clock2())
    rec2.mark(clock2(), mon2.pairs, mon2.books)
    asyncio.run(rec.flush())
    asyncio.run(rec2.flush())
    assert marks(store) == [] and marks(store2) == []


def test_marks_are_taken_on_a_timer(tmp_path):
    mon, clock, store, rec = counted_setup(tmp_path, mark_s=0.01)

    async def go():
        task = asyncio.create_task(rec.run_marks(clock, lambda: mon.pairs, lambda: mon.books))
        await asyncio.sleep(0.055)
        task.cancel()
        await rec.flush()

    asyncio.run(go())
    assert 3 <= len(marks(store)) <= 6


def test_marks_wait_for_their_own_flush_unless_ticks_are_written(tmp_path):
    """Between episodes marks are held back; a flush that writes ticks takes them along."""
    mon, clock, store, rec = counted_setup(tmp_path)
    mon.on_book("kalshi", kalshi_book("0.40"))
    rec.mark(clock(), mon.pairs, mon.books)
    rec.queue.clear()
    asyncio.run(rec.flush(marks=False))
    assert marks(store) == [] and len(rec.marks) == 1
    asyncio.run(rec.flush(marks=True))
    assert len(marks(store)) == 1 and rec.marks == []
    rec.mark(clock(), mon.pairs, mon.books)
    rec.other.append(("SELECT 1", ()))
    asyncio.run(rec.flush(marks=False))
    assert len(marks(store)) == 2


def test_the_flush_loop_writes_marks_every_mark_flush_s(tmp_path):
    mon, clock, store, rec = counted_setup(tmp_path, flush_s=0.01, mark_flush_s=0.05)
    mon.on_book("kalshi", kalshi_book("0.40"))
    rec.queue.clear()
    rec.mark(clock(), mon.pairs, mon.books)

    async def go(seconds):
        task = asyncio.create_task(rec.run())
        await asyncio.sleep(seconds)
        task.cancel()

    asyncio.run(go(0.025))
    assert marks(store) == []
    asyncio.run(go(0.1))
    assert len(marks(store)) == 1
