import contextlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

from test_autoapprove import ETH_K, ETH_P, market

from moneymaker.edge import Edge
from moneymaker.matching.store import MatchStore, Routed
from moneymaker.models import Venue
from moneymaker.monitor import Monitor, MonitoredPair, touch_heartbeat
from moneymaker.opportunities import (
    EpisodeTracker,
    bucket,
    merge_episodes,
    render_markdown,
    render_text,
    summarize,
    write_daily,
)
from moneymaker.orderbook import OrderBook

T0 = datetime(2026, 11, 7, 12, tzinfo=UTC)


class Clock:
    """A manually advanced clock."""

    def __init__(self) -> None:
        """Starts at T0."""
        self.now = T0

    def __call__(self) -> datetime:
        """Returns the current fake time."""
        return self.now

    def advance(self, seconds: float) -> None:
        """Moves the clock forward."""
        self.now += timedelta(seconds=seconds)


def kalshi_book(yes_ask: str, size: int = 100) -> OrderBook:
    """Returns a synced Kalshi book with one YES ask and a YES bid a cent below."""
    b = OrderBook(Venue.KALSHI, ETH_K)
    b.replace([(D(yes_ask) - D("0.01"), D(size))], [(D(yes_ask), D(size))])
    return b


def pm_book(yes_bid: str, size: int = 100) -> OrderBook:
    """Returns a synced PM book with one YES bid and a YES ask a cent above."""
    b = OrderBook(Venue.POLYMARKET_US, ETH_P)
    b.replace([(D(yes_bid), D(size))], [(D(yes_bid) + D("0.01"), D(size))])
    return b


def monitored(status: str = "auto_approved", routed: Routed | None = None) -> MonitoredPair:
    """Returns the ETH fixture pair as a monitored equivalent with polarity same."""
    routed = routed or Routed(status, "equivalent", "same")
    return MonitoredPair(market(ETH_K), market(ETH_P), status, routed, "eth", "KXETHD <-> x")


def setup() -> tuple[Monitor, Clock, MatchStore]:
    """Returns a monitor on an in-memory store watching the ETH pair, with its clock."""
    store = MatchStore(":memory:")
    clock = Clock()
    mon = Monitor(store, clock=clock)
    assert mon.set_pairs([monitored()]) == ({ETH_K}, {ETH_P})
    return mon, clock, store


def stored(store: MatchStore) -> list[dict]:
    """Returns every stored opportunity row."""
    return store.opportunities_between("0", "9")


def test_episode_opens_on_profit_and_closes_when_it_stops():
    """When a scripted book sequence turns profitable and back, it should store one episode."""
    mon, clock, store = setup()
    mon.on_book("kalshi", kalshi_book("0.40"))
    assert not mon.tracker.open
    clock.advance(0.5)
    mon.on_book("pm", pm_book("0.50"))
    assert set(mon.tracker.open) == {(ETH_K, ETH_P)}
    clock.advance(2)
    mon.on_book("kalshi", kalshi_book("0.38", size=400))
    clock.advance(1)
    mon.on_book("pm", pm_book("0.40"))
    assert not mon.tracker.open
    [row] = stored(store)
    assert row["duration_s"] == 3.0
    assert row["label"] == "K-YES + PM-NO"
    assert row["max_contracts"] == 50
    assert row["updates"] == 2
    assert row["max_net"] > 0 and row["capital_at_max"] > 0
    assert (row["asset"], row["template"]) == ("eth", "KXETHD <-> x")


def test_unprofitable_or_tiny_edges_do_not_open_episodes():
    """When the edge is negative or sizes under one contract, it should not open an episode."""
    mon, _, store = setup()
    mon.on_book("kalshi", kalshi_book("0.49"))
    mon.on_book("pm", pm_book("0.50"))
    assert not mon.tracker.open
    mon.on_book("kalshi", kalshi_book("0.40", size=1))
    assert not mon.tracker.open
    assert stored(store) == []


def test_lost_sync_or_dropped_pair_closes_the_episode():
    """When a book goes unsynced or the pair is dropped, it should close the open episode."""
    mon, clock, store = setup()
    k = kalshi_book("0.40")
    mon.on_book("kalshi", k)
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(4)
    k.invalidate()
    mon.sweep()
    assert not mon.tracker.open and len(stored(store)) == 1
    mon.on_book("kalshi", kalshi_book("0.40"))
    assert mon.tracker.open
    clock.advance(70)
    assert mon.set_pairs([]) == (set(), set())
    assert not mon.tracker.open and not mon.books
    assert [r["duration_s"] for r in stored(store)] == [4.0, 70.0]


def test_end_reasons_separate_terminations_from_censoring():
    """Each way an episode ends should be stored with its reason and censored flag."""
    mon, clock, store = setup()
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(1)
    mon.on_book("kalshi", kalshi_book("0.49"))
    mon.on_book("kalshi", kalshi_book("0.40"))
    clock.advance(1)
    mon.on_book("kalshi", kalshi_book("0.40", size=0))
    mon.on_book("kalshi", kalshi_book("0.40"))
    k = mon.books[("kalshi", ETH_K)]
    k.invalidate()
    mon.on_book("pm", pm_book("0.50"))
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.set_pairs([])
    mon.set_pairs([monitored()])
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    mon.tracker.close_all(clock())
    rows = stored(store)
    assert [(r["end_reason"], r["censored"]) for r in rows] == [
        ("edge_gone", 0), ("depth_gone", 0), ("book_unsynced", 1), ("pair_removed", 1),
        ("shutdown", 1)]
    assert len({r["episode_uid"] for r in rows}) == len(rows)


def test_depth_and_close_end_reasons():
    """An edge under one contract ends as depth_gone; a pair past its close as market_closed."""
    closed = []
    tracker = EpisodeTracker(closed.append, "s1")
    tracker.update(("k", "p"), edge("0.5"), T0)
    tracker.update(("k", "p"), edge("0.5", "0.5"), T0 + timedelta(seconds=1))
    assert closed[-1].end_reason == "depth_gone" and closed[-1].session_uid == "s1"
    tracker.update(("k", "p"), edge("0.5"), T0)
    tracker.update(("k", "p"), None, T0 + timedelta(seconds=1), reason="market_closed")
    assert closed[-1].row()["censored"] == 0


def test_episode_records_horizon_and_opening_edge():
    """At open, the episode should keep the opening edge and the time left to close."""
    closed = []
    tracker = EpisodeTracker(closed.append)
    tracker.update(("k", "p"), edge("0.5", "20"), T0, closes_at=T0 + timedelta(minutes=10),
                   horizon=lambda left: "15min" if left is not None and left <= 1800 else "x")
    tracker.update(("k", "p"), edge("0.9", "10"), T0 + timedelta(seconds=1))
    tracker.update(("k", "p"), None, T0 + timedelta(seconds=2))
    r = closed[0].row()
    assert (r["horizon"], r["seconds_to_close"]) == ("15min", 600.0)
    assert (r["open_cents"], r["open_contracts"]) == (2.5, 20.0)


def test_close_refuses_unknown_reasons():
    """A typo in an end reason should fail loudly instead of storing a reason fits ignore."""
    tracker = EpisodeTracker(lambda e: None)
    tracker.update(("k", "p"), edge("0.5"), T0)
    try:
        tracker.close(("k", "p"), T0, reason="gone")
    except ValueError:
        return
    raise AssertionError("expected ValueError")


def test_sessions_mark_unfinished_ones_crashed():
    """A session without an end row should be marked crashed when the next one starts."""
    store = MatchStore(":memory:")
    assert store.start_session("a", "t1", None, {}) == []
    store.end_session("a", "t2")
    assert store.start_session("b", "t3", None, {}) == []
    assert store.start_session("c", "t4", None, {}) == ["b"]
    ends = {r["session_uid"]: r["status"]
            for r in store.db.execute("SELECT * FROM collector_session_ends")}
    assert ends == {"a": "clean", "b": "crashed"}


def test_migration_upgrades_an_old_database(tmp_path):
    """A database from before the migration should gain the new columns and keep its rows."""
    import sqlite3

    path = tmp_path / "old.db"
    MatchStore(path).close()
    db = sqlite3.connect(path)
    db.execute("PRAGMA user_version = 0")
    db.execute("DROP TABLE collector_sessions")
    db.commit()
    db.close()
    store = MatchStore(path)
    assert store.db.execute("PRAGMA user_version").fetchone()[0] == 8
    cols = {r["name"] for r in store.db.execute("PRAGMA table_info(opportunities)")}
    assert {"end_reason", "censored", "horizon", "episode_uid"} <= cols
    assert store.start_session("x", "t", None, {}) == []


def test_implication_pairs_price_only_the_safe_direction():
    """When the pair is a user implication, it should only open episodes in the safe direction."""
    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    routed = Routed("approved_implication", "implication", "same", "kalshi_broader")
    mon.set_pairs([monitored("approved_implication", routed)])
    mon.on_book("kalshi", kalshi_book("0.80"))
    mon.on_book("pm", pm_book("0.10"))
    assert not mon.tracker.open
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    assert mon.tracker.open[(ETH_K, ETH_P)].label == "K-YES + PM-NO (implication)"


def test_bad_pair_does_not_crash(monkeypatch):
    """When pricing a pair raises, it should log, count the error and keep going."""
    mon, _, _ = setup()

    def boom(*args, **kwargs):
        """Raises like a corrupt book would."""
        raise ValueError("bad book")

    monkeypatch.setattr("moneymaker.monitor.price_edge", boom)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    assert mon.errors == 1 and not mon.tracker.open


def edge(net: str, contracts: str = "10") -> Edge:
    """Returns an edge with the given net and contracts."""
    return Edge("L", D(contracts), D("9"), D("0.1"), D(net), D(30), D("0.01"), (), ())


def test_tracker_keeps_maxima_and_label_at_max():
    """When live edges vary, it should keep each maximum and the label of the best net."""
    closed = []
    tracker = EpisodeTracker(closed.append)
    tracker.update(("k", "p"), edge("0.5", "20"), T0)
    tracker.update(("k", "p"), edge("0.9", "10"), T0 + timedelta(seconds=1))
    tracker.update(("k", "p"), None, T0 + timedelta(seconds=2))
    [ep] = closed
    assert (ep.max_net, ep.max_contracts, ep.updates) == (0.9, 20.0, 2)
    assert ep.row()["duration_s"] == 2.0


def row(
    asset: str, template: str, duration: float, net: float, i: int = 0, *,
    start: float | None = None, kalshi: str | None = None, pm: str | None = None,
    label: str = "K-YES + PM-NO",
) -> dict:
    """Returns an opportunity row for summary tests, starting start seconds after T0."""
    t = T0 + timedelta(seconds=i if start is None else start)
    return {
        "kalshi_id": kalshi or f"K{i}", "pm_id": pm or f"P{i}", "label": label, "asset": asset,
        "template": template, "started_at": t.isoformat(timespec="milliseconds"),
        "ended_at": (t + timedelta(seconds=duration)).isoformat(timespec="milliseconds"),
        "duration_s": duration, "max_cents_per_contract": 1.0,
        "max_contracts": 10.0, "max_net": net, "capital_at_max": 9.0,
        "annualized_at_max": None, "updates": 3,
    }


def test_summary_aggregates_counts_buckets_dollars_and_top(tmp_path):
    """When episodes span assets, templates and durations, it should aggregate each view."""
    rows = [
        row("btc", "A", 0.2, 1.0, 1), row("btc", "A", 3.0, 3.0, 2),
        row("eth", "B", 30.0, 0.5, 3), row("eth", "A", 120.0, 10.0, 4),
    ]
    s = summarize(rows, start=T0.isoformat(), end=T0.isoformat())
    assert s["episodes"] == 4
    assert s["total_net"] == 14.5 and s["median_net"] == 2.0
    assert s["by_asset"] == {"btc": {"count": 2, "total_net": 4.0},
                             "eth": {"count": 2, "total_net": 10.5}}
    assert s["by_template"]["A"] == {"count": 3, "total_net": 14.0}
    assert s["durations"] == {"< 1 s": 1, "1-5 s": 1, "5-60 s": 1, "> 60 s": 1}
    assert [r["pm_id"] for r in s["top"]] == ["P4", "P2", "P1", "P3"]
    assert bucket(5.0) == "5-60 s" and bucket(60.0) == "> 60 s"
    md = render_markdown(s)
    assert "K4" in md and "↳ P4" in md
    json_path, md_path = write_daily(s, tmp_path, "2026-11-07")
    assert json.loads(json_path.read_text())["episodes"] == 4
    assert md_path.read_text() == md


def test_empty_summary_is_zero():
    """When there are no episodes, it should report zero totals."""
    s = summarize([], start="s", end="e")
    assert (s["episodes"], s["total_net"], s["median_net"]) == (0, 0, 0.0)


def test_restart_splits_merge_into_one_episode():
    """When one pair's episodes are split by short gaps, it should merge them into one."""
    pair = {"kalshi": "K", "pm": "P"}
    rows = [
        row("btc", "A", 10.0, 1.0, start=0, **pair),
        row("btc", "A", 5.0, 4.0, start=60, **pair),
        row("btc", "A", 1.0, 2.0, start=100, **pair),
        row("btc", "A", 1.0, 0.5, start=400, **pair),
    ]
    first, second = merge_episodes(rows, 120.0)
    assert (first["merged"], first["duration_s"], first["max_net"]) == (3, 101.0, 4.0)
    assert first["updates"] == 9 and first["ended_at"] == rows[2]["ended_at"]
    assert (second["merged"], second["duration_s"]) == (1, 1.0)


def test_distinct_directions_and_pairs_do_not_merge():
    """When adjacent episodes differ in direction or pair, it should keep them apart."""
    rows = [
        row("btc", "A", 1.0, 1.0, start=0, kalshi="K", pm="P"),
        row("btc", "A", 1.0, 1.0, start=2, kalshi="K", pm="P", label="K-NO + PM-YES"),
        row("btc", "A", 1.0, 1.0, start=4, kalshi="K", pm="Q"),
    ]
    assert [r["merged"] for r in merge_episodes(rows, 120.0)] == [1, 1, 1]


def test_filter_counts_apply_after_merging():
    """When short raw episodes merge past the minimum, it should count them as kept."""
    rows = [
        row("btc", "A", 1.0, 1.0, start=0, kalshi="K", pm="P"),
        row("btc", "A", 1.0, 2.0, start=3, kalshi="K", pm="P"),
        row("eth", "B", 0.5, 5.0, start=0, kalshi="E", pm="F"),
    ]
    s = summarize(rows, start=T0.isoformat(), end=T0.isoformat(), merge_gap_s=120.0,
                  min_seconds=2.0)
    assert (s["episodes"], s["merged_episodes"], s["filtered_episodes"]) == (3, 2, 1)
    assert s["filtered_total_net"] == 2.0 and s["filtered_median_net"] == 2.0
    assert s["filtered_by_asset"] == {
        "btc": {"episodes": 1, "filtered": 1, "filtered_net": 2.0},
        "eth": {"episodes": 1, "filtered": 0, "filtered_net": 0.0},
    }
    assert s["merged_durations"]["< 1 s"] == 1 and s["merged_durations"]["1-5 s"] == 1
    assert [r["kalshi_id"] for r in s["filtered_top"]] == ["K"]
    assert summarize(rows, start="s", end="e", min_seconds=0.0)["filtered_episodes"] == 2
    text = render_text(s)
    assert "3 raw episodes → 2 merged (gaps ≤ 120 s) → 1 lasting ≥ 2 s" in text


def test_rendered_tables_have_aligned_columns():
    """When a summary renders, it should give every line of a table the same width."""
    rows = [
        row("btc", "Template A", 30.0, 1234.5, 1), row("ethereum", "B", 3.0, 0.25, 2),
        row("sol", "C", 4000.0, 10.0, 3, kalshi="KXSOLD-26NOV1317-T99.9999-EXTRA-LONG-ID"),
    ]
    s = summarize(rows, start=T0.isoformat(), end=T0.isoformat())
    text = render_text(s)
    blocks = [b.splitlines() for b in text.split("\n\n")]
    tables = [b[1:] for b in blocks if len(b) > 2 and set(b[2]) <= {"─", " "}]
    assert len(tables) == 5
    for table in tables:
        table = [line for line in table if not line.startswith(("¢/ct", "max "))]
        assert len({len(line) for line in table}) == 1, table
    assert "1,234.50" in text and "01:06:40" not in text and "11-07 12:00:01" in text
    assert max(len(line) for line in text.splitlines()) <= 120


async def test_streams_resubscribe_only_when_ids_change(monkeypatch):
    """When the id set changes, it should restart the stream, and restart it after failures."""
    import asyncio

    from moneymaker import monitor as mon_mod
    from moneymaker.monitor import Streams

    monkeypatch.setattr(mon_mod, "STREAM_RETRY_S", 0.01)
    calls: list[list[str]] = []
    seen: list[str] = []

    async def factory(ids):
        """Yields one book, then fails like a broken connection."""
        calls.append(list(ids))
        yield kalshi_book("0.40")
        raise RuntimeError("socket died")

    streams = Streams({"kalshi": factory}, lambda venue, book: seen.append(venue))
    assert await streams.set("kalshi", {"a"})
    assert not await streams.set("kalshi", {"a"})
    await asyncio.sleep(0.05)
    assert len(calls) >= 2 and seen
    assert await streams.set("kalshi", {"a", "b"})
    await asyncio.sleep(0.02)
    assert calls[-1] == ["a", "b"]
    await streams.stop_all()
    assert not streams.tasks


async def test_streams_start_the_new_feed_without_waiting_for_the_old_socket_to_close():
    """A resubscribe should not wait on an old stream whose close hangs, as Kalshi's can."""
    import asyncio

    from moneymaker.monitor import Streams

    calls: list[list[str]] = []
    closed = asyncio.Event()

    async def factory(ids):
        """Yields one book, then idles; on cancel, hangs in the close like an unanswered one."""
        calls.append(list(ids))
        try:
            yield kalshi_book("0.40")
            await asyncio.sleep(3600)
        finally:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(0.3)
            closed.set()

    streams = Streams({"kalshi": factory}, lambda venue, book: None)
    assert await streams.set("kalshi", {"a"})
    await asyncio.sleep(0.01)
    start = asyncio.get_running_loop().time()
    assert await streams.set("kalshi", {"a", "b"})
    assert asyncio.get_running_loop().time() - start < 0.1
    await asyncio.sleep(0.01)
    assert calls[-1] == ["a", "b"] and not closed.is_set() and streams.closing
    await streams.stop_all()
    assert closed.is_set() and not streams.closing and not streams.tasks


def test_heartbeat_reports_each_venues_longest_pause_between_updates():
    """The longest gap between two updates from a venue, any market, goes in the heartbeat."""
    from moneymaker.monitor import cost_fields

    mon, clock, _ = setup()
    mon.set_pairs([monitored()])
    for venue, at, book in (("kalshi", 0.0, kalshi_book("0.40")), ("pm", 0.5, pm_book("0.50")),
                            ("kalshi", 1.2, kalshi_book("0.41")), ("kalshi", 4.7,
                                                                   kalshi_book("0.40")),
                            ("pm", 5.0, pm_book("0.50"))):
        clock.now = T0 + timedelta(seconds=at)
        mon.on_book(venue, book)
    fields = cost_fields(mon, 5, 0.0)
    assert (fields["kalshi_gap_ms_max"], fields["pm_gap_ms_max"]) == (3500.0, 4500.0)


def test_touch_heartbeat_writes_iso_time_and_creates_parent(tmp_path):
    path = tmp_path / "nested" / "monitor.heartbeat"
    when = datetime(2026, 11, 17, 12, 0, tzinfo=UTC)
    touch_heartbeat(path, when)
    assert datetime.fromisoformat(path.read_text().strip()) == when


def test_touch_heartbeat_ignores_unwritable_path(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("")
    touch_heartbeat(blocker / "monitor.heartbeat", datetime.now(UTC))


def stamped(book: OrderBook, exchange_s: float, received_s: float) -> OrderBook:
    """Sets the book's exchange and receive times to T0 plus the given seconds."""
    book.exchange_ts = T0 + timedelta(seconds=exchange_s)
    book.updated_ts = T0 + timedelta(seconds=received_s)
    return book


def test_episode_records_opening_and_closing_leg_times():
    """When books carry exchange times, it should store the trigger, other and closing legs."""
    mon, _, store = setup()
    mon.on_book("kalshi", stamped(kalshi_book("0.40"), 1.0, 1.05))
    mon.on_book("pm", stamped(pm_book("0.50"), 2.0, 2.2))
    mon.on_book("pm", stamped(pm_book("0.40"), 3.0, 3.3))
    [row] = stored(store)
    assert (row["open_leg"], row["close_leg"]) == ("pm", "pm")
    assert row["open_exchange_at"] == "2026-11-07T12:00:02.000+00:00"
    assert row["open_received_at"] == "2026-11-07T12:00:02.200+00:00"
    assert row["other_exchange_at"] == "2026-11-07T12:00:01.000+00:00"
    assert row["other_received_at"] == "2026-11-07T12:00:01.050+00:00"
    assert row["close_exchange_at"] == "2026-11-07T12:00:03.000+00:00"


def test_sweep_close_has_no_closing_leg():
    """When a sweep closes an episode, it should leave the closing leg empty."""
    mon, _, store = setup()
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    mon.books[("pm", ETH_P)].invalidate()
    mon.sweep()
    [row] = stored(store)
    assert row["open_leg"] == "pm" and row["close_leg"] is None


def test_existing_database_gains_timing_columns(tmp_path):
    """When an old opportunities table lacks timing columns, it should add them on open."""
    import sqlite3

    path = tmp_path / "old.db"
    db = sqlite3.connect(path)
    db.execute(
        "CREATE TABLE opportunities (id INTEGER PRIMARY KEY AUTOINCREMENT, kalshi_id TEXT NOT NULL,"
        " pm_id TEXT NOT NULL, label TEXT NOT NULL, asset TEXT, template TEXT,"
        " started_at TEXT NOT NULL, ended_at TEXT NOT NULL, duration_s REAL NOT NULL,"
        " max_cents_per_contract REAL NOT NULL, max_contracts REAL NOT NULL,"
        " max_net REAL NOT NULL, capital_at_max REAL NOT NULL, annualized_at_max REAL,"
        " updates INTEGER NOT NULL)"
    )
    db.commit()
    db.close()
    store = MatchStore(path)
    cols = {r["name"] for r in store.db.execute("PRAGMA table_info(opportunities)")}
    assert {"open_leg", "close_exchange_at", "other_received_at"} <= cols


def timed_row(open_leg, open_s, close_leg, close_s, net=1.0, delay_s=0.1):
    """Returns an opportunity row with leg times at T0 plus the given seconds."""
    at = lambda s: (T0 + timedelta(seconds=s)).isoformat()  # noqa: E731
    return {
        "kalshi_id": "k", "pm_id": "p", "label": "L", "asset": "btc", "template": "t",
        "started_at": at(open_s), "ended_at": at(open_s + 0.5), "duration_s": 0.5,
        "max_cents_per_contract": 1.0, "max_contracts": 10.0, "max_net": net,
        "capital_at_max": 9.0, "annualized_at_max": None, "updates": 3,
        "open_leg": open_leg, "open_exchange_at": at(open_s),
        "open_received_at": at(open_s + delay_s),
        "close_leg": close_leg, "close_exchange_at": None if close_s is None else at(close_s),
        "close_received_at": None if close_s is None else at(close_s + delay_s),
    }


def test_timing_flags_crosses_never_live_on_both_venues():
    """When the closing leg moved on its exchange before the opening leg, it should flag it."""
    from moneymaker.opportunities import timing

    rows = [
        timed_row("kalshi", 10.0, "pm", 9.8, net=5.0),
        timed_row("kalshi", 20.0, "pm", 22.0, net=2.0),
        timed_row("pm", 30.0, "pm", 31.0),
        timed_row("pm", 40.0, None, None),
    ]
    t = timing(rows)
    assert t["timed"] == 3
    assert t["cross_venue"] == 2
    assert (t["never_simultaneous"], t["never_simultaneous_net"]) == (1, 5.0)
    assert t["window_s_median"] == 1.0
    assert t["feed_delay_ms"]["kalshi"]["median"] == 100.0
    assert t["feed_delay_ms"]["pm"]["n"] == 5


def test_report_shows_timing_only_when_episodes_are_timed():
    """When rows carry timing, it should print the timing section; otherwise omit it."""
    timed = summarize([timed_row("kalshi", 10.0, "pm", 9.8)], start=T0.isoformat(),
                      end=(T0 + timedelta(days=1)).isoformat())
    assert "never live on both at once" in render_text(timed)
    untimed = summarize([], start=T0.isoformat(), end=(T0 + timedelta(days=1)).isoformat())
    assert "Timing" not in render_text(untimed)


async def test_lag_probe_catches_a_short_stall():
    """A 150 ms block on the event loop should show up in the probe's maximum."""
    import asyncio
    import time

    from moneymaker.monitor import LagProbe

    probe = LagProbe()
    task = asyncio.create_task(probe.run())
    await asyncio.sleep(0.05)
    time.sleep(0.15)
    await asyncio.sleep(0.05)
    task.cancel()
    assert probe.max_ms > 100
    assert probe.p99() <= round(probe.max_ms, 1)


def test_status_lines_include_paper_results(tmp_path):
    """The ping status should hold today's episodes and, when paper trading, results since the
    restart and over the last ping interval per class, leaving stale-book refusals out."""
    import json
    import sqlite3

    from moneymaker.execution.journal import TradeJournal
    from moneymaker.monitor import status_lines, write_status

    mon, _, store = setup()
    summary = {"episodes": 12, "filtered_episodes": 3, "min_seconds": 2.0,
               "filtered_total_net": 4.5}
    lines = status_lines(mon, summary, T0)
    assert lines == [lines[0], "today: 12 gaps, 3 lasted 2 s"]
    TradeJournal(store.db, "paper_trades")
    mon.paper_active = True
    mon.started_at = T0 - timedelta(hours=5)
    lines = status_lines(mon, summary, T0)
    assert lines[2:] == ["", "PAPER (since Nov 6 11:00 PM)", "  0 trades · +$0.00 (exp +$0.00)",
                         "", "LAST 2H (paper)", "  0 trades · +$0.00 (exp +$0.00)",
                         "  0 refused (+$0.00 exp)", "", "BY MARKET since Nov 6 11:00 PM (paper)",
                         "  ETH daily: no attempts"]

    def add(at, status, reason, exp, locked, horizon):
        store.db.execute(
            "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, "
            "planned, expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
            "(?, 'k', 'p', 'L', ?, ?, 5, ?, ?, 0, 0, ?)",
            (at.isoformat(), status, reason, exp, locked,
             json.dumps({"plan": {"horizon": horizon}, "leg1": {"contracts": "5"},
                         "leg2": {"contracts": "5"}, "timings": {}})))

    add(T0 - timedelta(minutes=5), "hedged", "", 0.2, 0.15, "15min")
    add(T0 - timedelta(minutes=50), "hedged", "", 0.1, 0.1, "hourly")
    add(T0 - timedelta(hours=3), "hedged", "", 0.3, 0.25, "hourly")
    add(T0 - timedelta(minutes=10), "refused", "15min: market already traded 5 times", 0.5, 0,
        "15min")
    add(T0 - timedelta(minutes=10), "refused", "kalshi book 42.0 s old (limit 10 s)", 9.0, 0,
        "15min")
    add(T0 - timedelta(minutes=15), "no_fill", "", 0.4, 0, "15min")
    lines = status_lines(mon, summary, T0)
    # The no-fill is counted on its own line, not as a trade, and not in the trades' expected.
    assert lines[4:6] == ["  3 trades · +$0.50 (exp +$0.60)", "  1 no fill (+$0.40 exp)"]
    assert lines[8:12] == ["  2 trades · +$0.25 (exp +$0.30)", "  1 no fill (+$0.40 exp)",
                           "  2 refused (+$0.50 exp)", ""]
    # Per market since the start (the test trades' Kalshi id "k" is its own series), between
    # the totals and the trades.
    assert lines[12:18] == ["BY MARKET since Nov 6 11:00 PM (paper)",
                            "  k: 3 trades +$0.50 (exp +$0.60)",
                            "     1 no fill · 2 refused (+$0.50 exp)",
                            "  ETH daily: no attempts", "",
                            "TRADES last 2h (2, best first)"]
    assert max(len(line) for line in lines) <= 40
    starts = [i for i, line in enumerate(lines) if line[:3] in ("1. ", "2. ")]
    assert [lines[i][:3] for i in starts] == ["1. ", "2. "]
    assert all(lines[i - 1] == "" and lines[i].endswith(" · k") for i in starts)
    path = tmp_path / "status.txt"
    write_status(path, lines)
    assert path.read_text().splitlines() == lines
    assert isinstance(store.db, sqlite3.Connection)


def paper_trade(db, at, locked, *, available=None, loss=0.0, unhedged=0.0, unwound="0"):
    """Inserts a filled paper trade: 10 PM NO at 41¢ first, then 10 Kalshi YES at 52¢."""
    import json

    detail = {"plan": {"kalshi": ["yes", "0.52"], "pm": ["no", "0.41"], "horizon": "hourly"},
              "first": "polymarket_us",
              "leg1": {"contracts": "10", "cost": "4.10", "fees": "0.30"},
              "leg2": {"contracts": "10", "cost": "5.20", "fees": "0.175"},
              "unwound": {"contracts": unwound}}
    if available is not None:
        detail["available"] = {"contracts": available}
    db.execute(
        "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, planned, "
        "expected_net, locked_net, realized_loss, unhedged, detail) VALUES (?, "
        "'KXETHD-26DEC1316-T1474.99', 'p', 'L', 'hedged', '', 10, 0.2, ?, ?, ?, ?)",
        (at.isoformat(timespec="milliseconds"), locked, loss, unhedged, json.dumps(detail)))


def test_trade_list_shows_fills_edge_after_fees_and_depth():
    """Each trade should show prices, the per-contract edge after fees, contracts against
    those available, and net against expected; problems add a note, best net first."""
    from moneymaker.execution.journal import TradeJournal
    from moneymaker.monitor import trade_blocks

    _, _, store = setup()
    TradeJournal(store.db, "paper_trades")
    paper_trade(store.db, T0 - timedelta(minutes=30), 0.225, available=31.456)
    paper_trade(store.db, T0 - timedelta(minutes=20), 0.5, loss=0.12, unhedged=1.5, unwound="2")
    paper_trade(store.db, T0 - timedelta(hours=3), 9.0)
    blocks = trade_blocks(store.db, T0 - timedelta(hours=2))
    assert len(blocks) == 2
    worst = blocks[1]
    assert worst == [
        "#. 3:30 AM · ETH daily above $1,474.99",
        "   +$0.23 on 10 ct (expected +$0.20)",
        "   Kalshi YES 52¢ + Poly NO 41¢",
        "   edge 7¢ - fees 4.75¢ = 2.25¢/ct",
        "   planned 2¢/ct",
        "   31 pairs available",
    ]
    assert blocks[0][-2:] == ["   ⚠ unwound 2 ct, lost $0.12", "   ⚠ UNHEDGED $1.50"]
    assert all(len(line) <= 40 for block in blocks for line in block)


def test_fifteen_minute_trades_fit_forty_characters():
    """A typical 15-minute trade, with a large book and wide prices, still fits a phone line."""
    from moneymaker.execution.journal import TradeJournal
    from moneymaker.monitor import trade_blocks

    _, _, store = setup()
    TradeJournal(store.db, "paper_trades")
    detail = {"first": "polymarket_us", "plan": {"kalshi": ["yes", "0.098"], "pm": ["no", "0.66"]},
              "leg1": {"contracts": "10", "cost": "6.60", "fees": "0.2"},
              "leg2": {"contracts": "10", "cost": "0.95", "fees": "0.1"},
              "unwound": {"contracts": "0"}, "available": {"contracts": 5303.3}}
    store.db.execute(
        "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, planned, "
        "expected_net, locked_net, realized_loss, unhedged, detail) VALUES (?, "
        "'KXSOL15M-26DEC211215-15', 'p', 'L', 'hedged', '', 10, 2.11, 2.14, 0, 0, ?)",
        ((T0 - timedelta(minutes=5)).isoformat(timespec="milliseconds"), json.dumps(detail)))
    [block] = trade_blocks(store.db, T0 - timedelta(hours=2))
    assert block[0].endswith(" · SOL 15m, closes 9:15")
    assert block[-2:] == ["   planned 21.1¢/ct", "   5,303 pairs available"]
    assert max(len(line) for line in block) <= 40


def test_trade_list_keeps_fifteen_and_the_message_under_ntfy_limit():
    """At most 15 trades are listed, fewer if the body would pass 4,000 bytes, then +N more."""
    from moneymaker.monitor import STATUS_MAX_BYTES, fit_trades

    blocks = [["#. trade", "   " + "x" * 120, "   " + "y" * 60] for _ in range(20)]
    out = fit_trades(["summary"], blocks, 2)
    assert out[:3] == ["summary", "", "TRADES last 2h (20, best first)"]
    assert out[3:5] == ["", "1. trade"] and out[-1] == "+5 more" and out[-2] == ""
    assert "15. trade" in out and "16. trade" not in out
    out = fit_trades(["s" * 3000], blocks, 2)
    assert len("\n".join(out).encode()) <= STATUS_MAX_BYTES
    shown = sum(line.endswith(". trade") for line in out)
    assert 0 < shown < 15 and out[-1] == f"+{20 - shown} more"
    assert fit_trades(["summary"], [], 2) == ["summary"]


def test_paper_trader_waits_each_venues_own_latency():
    from moneymaker.config import Settings
    from moneymaker.monitor import attach_paper_trader

    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    settings = Settings(_env_file=None, paper_pm_latency_ms=200, paper_kalshi_latency_ms=100)
    trader = attach_paper_trader(mon, store, settings)
    assert trader.sim[Venue.POLYMARKET_US].latency_s == 0.2
    assert trader.sim[Venue.KALSHI].latency_s == 0.1


def test_shadow_paper_trader_gets_the_same_edges_with_its_own_age_and_journal(monkeypatch):
    """The shadow trader should see every edge after the main one, enter at its own age, write
    to paper_trades_shadow, and add one line to the status without changing the main lines."""
    from moneymaker.config import Settings
    from moneymaker.execution.paper import AutoTrader
    from moneymaker.monitor import attach_paper_trader, status_lines

    seen = []
    monkeypatch.setattr(AutoTrader, "on_edge", lambda self, *a: seen.append((self, a)))
    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    settings = Settings(_env_file=None, paper_min_signal_age_s=0.15,
                        paper_shadow_min_signal_age_s=0.25)
    main = attach_paper_trader(mon, store, settings)
    shadow = attach_paper_trader(mon, store, settings, shadow=True)
    assert main.limits.min_signal_age_s == 0.15 and shadow.limits.min_signal_age_s == 0.25
    assert main.executor.journal.__self__.table == "paper_trades"
    assert shadow.executor.journal.__self__.table == "paper_trades_shadow"
    assert main.sim is not shadow.sim and main.budgets is not shadow.budgets
    mon.on_edge("pair", "edge", "start", "now")
    assert seen == [(main, ("pair", "edge", "start", "now")),
                    (shadow, ("pair", "edge", "start", "now"))]
    summary = {"episodes": 0, "filtered_episodes": 0, "min_seconds": 2.0,
               "filtered_total_net": 0.0}
    lines = status_lines(mon, summary, datetime.now(UTC))
    assert "  shadow 0.25 s: 0 trades · +$0.00" in lines


def test_probed_latency_replaces_the_paper_delay_and_shows_in_status():
    from moneymaker.config import Settings
    from moneymaker.latency_probe import ProbeSummary, save
    from moneymaker.monitor import apply_probed_latency, attach_paper_trader, status_lines

    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    trader = attach_paper_trader(mon, store, Settings(_env_file=None))
    now = datetime.now(UTC)
    save(store.db, ProbeSummary(Venue.KALSHI, "k", [120.0, 130.0]), now)
    apply_probed_latency(mon, trader, store.db, now)
    assert trader.sim[Venue.KALSHI].latency_s == 0.125
    assert trader.sim[Venue.POLYMARKET_US].latency_s == 0.2
    summary = {"episodes": 0, "filtered_episodes": 0, "min_seconds": 2.0,
               "filtered_total_net": 0.0}
    assert "  delay PM 200 ms · Kalshi 125 ms" in status_lines(mon, summary, now)


def test_paper_orders_draw_delays_from_recent_probes_unless_median_mode():
    """With enough probe times each simulated venue should draw from them and the status line
    should show their median; median mode keeps one fixed delay."""
    from moneymaker.config import Settings
    from moneymaker.latency_probe import ProbeSummary, save
    from moneymaker.monitor import apply_probed_latency, attach_paper_trader, status_lines

    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    trader = attach_paper_trader(mon, store, Settings(_env_file=None))
    now = datetime.now(UTC)
    save(store.db, ProbeSummary(Venue.KALSHI, "k", [17.0] * 9 + [30.0]), now)
    save(store.db, ProbeSummary(Venue.POLYMARKET_US, "p", [45.0] * 9 + [110.0]), now)
    apply_probed_latency(mon, trader, store.db, now, sampled=False)
    assert trader.sim[Venue.POLYMARKET_US].latency_samples_s == ()
    apply_probed_latency(mon, trader, store.db, now)
    # no live orders yet: probe times (no default gap on v2) and the default return times
    pm_sim = trader.sim[Venue.POLYMARKET_US]
    assert pm_sim.latency_samples_s == (0.045,) * 9 + (0.11,)
    assert pm_sim.book_samples_s == () and pm_sim.return_s == 0.035
    assert trader.sim[Venue.KALSHI].latency_samples_s == (0.017,) * 9 + (0.03,)
    summary = {"episodes": 0, "filtered_episodes": 0, "min_seconds": 2.0,
               "filtered_total_net": 0.0}
    assert "  delay PM 45 ms · Kalshi 15 ms" in status_lines(mon, summary, now)


def _live_trade(db, at, first, timings):
    from moneymaker.execution.journal import SCHEMA
    db.executescript(SCHEMA.format(table="trades"))
    db.execute("INSERT INTO trades (started_at, kalshi_id, pm_id, label, status, planned, "
               "expected_net, locked_net, realized_loss, unhedged, detail) "
               "VALUES (?, 'k', 'p', 'x', 'no_fill', 5, 0, 0, 0, 0, ?)",
               (at.isoformat(timespec="milliseconds"),
                json.dumps({"first": first, "timings": timings})))


def test_live_orders_take_buy_legs_with_book_times_and_skip_the_rest():
    from moneymaker.latency_probe import live_orders_ms

    store = MatchStore(":memory:")
    now = datetime.now(UTC)
    assert live_orders_ms(store.db, now) == {}
    _live_trade(store.db, now - timedelta(days=8), "polymarket_us",
                {"leg1_send": 0.2, "leg1_book": 10.0, "leg1_ack": 500.0})
    _live_trade(store.db, now - timedelta(minutes=3), "polymarket_us",  # v1 era: no book time
                {"leg1_send": 0.2, "leg1_ack": 120.0})
    _live_trade(store.db, now - timedelta(minutes=2), "polymarket_us",
                {"leg1_send": 0.2, "leg1_book": 14.2, "leg1_ack": 50.2, "leg2_0_send": 51.0,
                 "leg2_0_book": 59.0, "leg2_0_ack": 68.0, "unwind_send": 200.0,
                 "unwind_book": 210.0, "unwind_ack": 260.0})
    _live_trade(store.db, now - timedelta(minutes=1), "polymarket_us", {"start_delay": 1.0})
    assert live_orders_ms(store.db, now) == {Venue.POLYMARKET_US: [(14.0, 50.0)],
                                             Venue.KALSHI: [(8.0, 17.0)]}


def test_paper_delay_follows_live_orders_gap_then_live_times():
    """A few live orders should set the gap added to probe times and the return time; enough
    of them should replace the probe times with their (book, reply) pairs."""
    from moneymaker.latency_probe import ProbeSummary, paper_delays, save

    store = MatchStore(":memory:")
    now = datetime.now(UTC)
    save(store.db, ProbeSummary(Venue.POLYMARKET_US, "p", [50.0] * 10), now)
    save(store.db, ProbeSummary(Venue.KALSHI, "k", [17.0] * 10), now)
    for i in range(5):
        _live_trade(store.db, now - timedelta(minutes=i + 1), "polymarket_us",
                    {"leg1_send": 0.0, "leg1_book": 15.0, "leg1_ack": 60.0})
    d = paper_delays(store.db, now)[Venue.POLYMARKET_US]
    assert (d.source, d.gap_ms, d.live_n, d.return_ms) == ("probe + live gap", 10.0, 5, 45.0)
    assert d.samples_ms == (60.0,) * 10 and d.median_ms == 60.0 and d.book_ms == ()
    k = paper_delays(store.db, now)[Venue.KALSHI]
    assert (k.source, k.gap_ms, k.samples_ms, k.return_ms) == (
        "probe + default gap", 0.0, (17.0,) * 10, 8.0)
    for i in range(15):
        _live_trade(store.db, now - timedelta(seconds=i + 1), "polymarket_us",
                    {"leg1_send": 0.0, "leg1_book": 10.0 + i, "leg1_ack": 40.0 + i})
    d = paper_delays(store.db, now)[Venue.POLYMARKET_US]
    assert d.source == "live" and d.live_n == 20 and len(d.samples_ms) == 20
    assert len(d.book_ms) == 20 and all(b < r for b, r in zip(d.book_ms, d.samples_ms, strict=True))
    assert d.median_ms == 49.5


def test_paper_trader_uses_ten_contract_limits_and_leaves_live_defaults(tmp_path):
    """Paper trades should size to 10 contracts, $20 a pair and a $10 first leg; live keeps 5."""
    from moneymaker.execution.risk import RiskLimits
    from moneymaker.monitor import (
        PAPER_MAX_CONTRACTS,
        PAPER_MAX_PAIR_NOTIONAL,
        PAPER_MAX_UNHEDGED_NOTIONAL,
    )

    assert D(10) == PAPER_MAX_CONTRACTS
    assert D(20) == PAPER_MAX_PAIR_NOTIONAL
    assert D(10) == PAPER_MAX_UNHEDGED_NOTIONAL
    live = RiskLimits()
    assert (live.max_contracts, live.max_pair_notional, live.max_unhedged_notional) == (
        D(5), D(10), D(5))


def test_run_read_only_reads_a_file_store_on_a_worker_thread(tmp_path):
    """A file store's slow reads should run on another thread through a read-only connection
    that sees committed rows; an in-memory store should be read in place."""
    import asyncio
    import sqlite3
    import threading

    import pytest

    from moneymaker.matching.store import run_read_only

    store = MatchStore(tmp_path / "m.db")
    store.add_opportunity(row("btc", "A", 0.5, 1.0, 1))
    main = threading.get_ident()

    def work(db):
        n = db.execute("SELECT count(*) FROM opportunities").fetchone()[0]
        return threading.get_ident(), n, db is store.db

    thread, n, same = asyncio.run(run_read_only(store.db, work))
    assert (thread != main, n, same) == (True, 1, False)
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(run_read_only(store.db, lambda db: db.execute("DELETE FROM opportunities")))
    mem = MatchStore(":memory:")
    thread, _, same = asyncio.run(
        run_read_only(mem.db, lambda db: (threading.get_ident(), 0, db is mem.db)))
    assert (thread, same) == (main, True)


def test_summary_off_the_loop_writes_what_the_loop_would(tmp_path):
    """The refresh's off-loop summary should write the same status text and daily summary as
    the summary written on the event loop, paper results included."""
    import asyncio

    from moneymaker.execution.journal import TradeJournal

    store = MatchStore(tmp_path / "m.db")
    TradeJournal(store.db, "paper_trades")
    mon = Monitor(store, log_dir=tmp_path / "logs", clock=lambda: T0)
    mon.set_pairs([monitored()])
    mon.status_path = tmp_path / "status.txt"
    mon.paper_active = True
    mon.started_at = T0 - timedelta(hours=1)
    mon.paper_latency_ms = {Venue.POLYMARKET_US: 55.0, Venue.KALSHI: 15.0}
    for i in range(3):
        store.add_opportunity(row("btc", "A", 2.5 + i, 1.0, i))
    at = T0 + timedelta(minutes=5)
    json_path, md_path = mon.write_summary(at)
    on_loop = (mon.status_path.read_text(), json_path.read_text(), md_path.read_text())
    mon.status_path.unlink()
    paths = asyncio.run(mon.write_summary_off_loop(at))
    assert paths == (json_path, md_path)
    assert (mon.status_path.read_text(), json_path.read_text(), md_path.read_text()) == on_loop
    assert "1 pairs · 0/0 books live" in on_loop[0]
    assert "delay PM 55 ms · Kalshi 15 ms" in on_loop[0]


def test_status_counts_episodes_lasting_the_entry_age():
    """The ping should count single episodes lasting the paper entry age, not merged ones
    lasting 2 s, and leave out episodes from before the valid-data cutoff."""
    from moneymaker.monitor import entry_episodes, status_lines
    from moneymaker.opportunities import iso

    rows = [{"started_at": iso(T0 - timedelta(hours=h)), "duration_s": d}
            for h, d in ((5, 3.0), (1, 0.3), (1, 0.25), (1, 0.1))]
    assert entry_episodes(rows, 0.25, T0 - timedelta(hours=2)) == 2
    assert entry_episodes(rows, 0.25, None) == 3
    mon, _, _ = setup()
    summary = {"episodes": 4, "filtered_episodes": 1, "min_seconds": 2.0,
               "entry_age_s": 0.25, "entry_episodes": 2}
    assert status_lines(mon, summary, T0)[1] == (
        "today: 4 gaps, 2 lasted 0.25 s")


def test_status_lines_need_a_database_with_a_view():
    """A status view carries no database, so building the text from one without db should
    fail loudly rather than read the wrong store."""
    import pytest

    from moneymaker.monitor import StatusView, status_lines

    mon, _, _ = setup()
    with pytest.raises(ValueError):
        status_lines(StatusView.of(mon), {"episodes": 0, "filtered_episodes": 0,
                                          "min_seconds": 2.0}, T0)


class FakeCollector:
    """Stands in for the gc module and the process size: freeze moves the live bytes into
    the frozen heap, collect halves the live part, and size() is all of it."""

    def __init__(self) -> None:
        self.live = 0
        self.frozen = 0
        self.collects = 0
        self.counted = 0

    def freeze(self) -> None:
        self.frozen += self.live
        self.live = 0

    def unfreeze(self) -> None:
        self.live += self.frozen
        self.frozen = 0

    def collect(self) -> None:
        self.collects += 1
        self.live //= 2

    def get_freeze_count(self) -> int:
        self.counted += 1
        return self.frozen

    def size(self) -> int:
        return self.frozen + self.live


def test_heap_freezer_sweeps_once_the_process_doubles_and_never_counts_objects():
    """Freezing after each refresh should keep the first size as its base, and once the
    process passes twice that it should unfreeze, collect once and freeze again. It must never
    call gc.get_freeze_count(), which walks every frozen object and stalled the loop."""
    from moneymaker.monitor import HeapFreezer

    gc_ = FakeCollector()
    f = HeapFreezer(min_growth=0, collector=gc_, size=gc_.size)
    gc_.live = 1000
    assert f.freeze() == (1000, False)
    gc_.live = 900
    assert f.freeze() == (1900, False)
    gc_.live = 200
    assert f.freeze() == (1050, True)
    assert (gc_.collects, f.baseline) == (1, 1050)
    gc_.live = 10
    assert f.freeze() == (1060, False)
    assert gc_.counted == 0


def test_heap_freezer_waits_for_min_growth_on_a_small_heap():
    """On a small heap doubling is cheap, so the sweep should also wait for min_growth."""
    from moneymaker.monitor import HeapFreezer

    gc_ = FakeCollector()
    f = HeapFreezer(min_growth=500, collector=gc_, size=gc_.size)
    gc_.live = 100
    f.freeze()
    gc_.live = 300
    assert f.freeze() == (400, False)
    gc_.live = 300
    assert f.freeze() == (350, True)


def test_resident_bytes_reads_the_process_size():
    from moneymaker.monitor import resident_bytes

    assert resident_bytes() > 1_000_000


def test_rollover_refreshes_at_a_close_and_retries_until_the_successor_appears():
    """A closed pair should make a refresh due at once, then every fast_s for fast_window_s and
    every retry_s after, while its series has no open successor, and stop once one is watched."""
    from dataclasses import replace

    from moneymaker.monitor import Rollover

    pair = monitored()
    later = replace(pair, kalshi=pair.kalshi.model_copy(
        update={"close_time": T0 + timedelta(minutes=15)}))
    closed = replace(pair, kalshi=pair.kalshi.model_copy(update={"close_time": T0}))
    r = Rollover(fast_s=3, fast_window_s=30, retry_s=15, window_s=180)
    assert not r.due([later], T0, 0)
    assert r.due([closed], T0, 1)
    r.started(1)
    assert not r.due([], T0, 3)
    assert r.due([], T0, 4)
    r.started(29)
    assert not r.due([], T0, 35)
    assert r.due([], T0, 44)
    r.started(44)
    assert not r.due([later], T0, 60) and not r.chasing


def test_rollover_gives_up_on_a_series_without_a_successor():
    """A series with no successor should stop asking for refreshes after window_s."""
    from dataclasses import replace

    from moneymaker.monitor import Rollover

    closed = replace(monitored(), kalshi=monitored().kalshi.model_copy(update={"close_time": T0}))
    r = Rollover(fast_s=3, fast_window_s=30, retry_s=15, window_s=180)
    assert r.due([closed], T0, 0)
    r.started(0)
    assert r.due([], T0, 170)
    assert not r.due([], T0, 181) and not r.chasing


async def test_a_burst_is_evaluated_once_per_book_with_its_newest_state():
    """Buffered messages read without a pause should reach on_book once per changed book."""
    import asyncio

    from moneymaker.monitor import consume

    a, b = kalshi_book("0.40"), pm_book("0.50")
    seen: list[tuple[str, int]] = []

    async def stream(ids):
        for i in range(50):
            a.seq_test = i
            yield a if i % 2 else b
        await asyncio.Event().wait()

    task = asyncio.create_task(consume(
        "kalshi", stream, ["x"], lambda v, bk: seen.append((bk.venue_market_id,
                                                            getattr(a, "seq_test", -1)))))
    await asyncio.sleep(0.02)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert sorted(seen) == [(ETH_K, 49), (ETH_P, 49)]


async def test_a_closed_coalescer_drops_pending_books():
    """Books pending when a stream is retired should never reach the monitor."""
    import asyncio

    from moneymaker.monitor import Coalescer

    seen = []
    c = Coalescer("kalshi", lambda v, bk: seen.append(bk))
    c.add(kalshi_book("0.40"))
    c.close()
    await asyncio.sleep(0)
    assert seen == []


def test_behind_names_a_feed_read_past_its_limit():
    """A venue whose newest message was read more than its limit late should be named."""
    mon, _, _ = setup()
    assert mon.behind({"kalshi": 150, "pm": 400}) is None
    mon.last_feed_lag_ms = {"kalshi": 549.3, "pm": 120.0}
    assert mon.behind({"kalshi": 150, "pm": 400}) == "kalshi feed 549 ms behind (limit 150 ms)"
    assert mon.behind({"pm": 400}) is None


def test_behind_names_a_feed_silent_past_its_limit():
    """A feed that has sent nothing for longer than its silence limit should be named even
    though its last message arrived on time; the lag check comes first."""
    mon, clock, _ = setup()
    assert mon.behind({}, {"pm": 500}) is None
    b = pm_book("0.50")
    b.updated_ts = b.exchange_ts = clock.now
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) is None
    clock.now += timedelta(milliseconds=400)
    assert mon.behind({"pm": 250}, {"pm": 500}) is None
    clock.now += timedelta(milliseconds=1500)
    assert mon.behind({"pm": 250}, {"pm": 500}) == "pm feed silent 1,900 ms (limit 500 ms)"
    assert mon.behind({"pm": 250}) is None
    assert mon.behind({}, {"kalshi": 500}) is None
    mon.last_feed_lag_ms["pm"] = 300.0
    assert mon.behind({"pm": 250}, {"pm": 500}) == "pm feed 300 ms behind (limit 250 ms)"


def test_an_old_trade_time_on_a_snapshot_is_not_a_backlog():
    """A PM snapshot stamped with an hours-old last trade should not mark the feed behind,
    while a lag of a second should."""
    mon, clock, _ = setup()
    b = pm_book("0.50")
    b.updated_ts, b.exchange_ts = clock.now, clock.now - timedelta(hours=1)
    mon.on_book("pm", b)
    assert mon.behind({"pm": 400}) is None
    b = pm_book("0.50")
    b.updated_ts, b.exchange_ts = clock.now, clock.now - timedelta(seconds=1)
    mon.on_book("pm", b)
    assert mon.behind({"pm": 400}) == "pm feed 1,000 ms behind (limit 400 ms)"


def test_feed_cooldown_holds_for_a_multiple_of_the_worst_breach_within_bounds():
    """A breach should hold factor x its size, at least min_s and at most max_s; a smaller
    breach in the same run keeps the run's worst size, and a breach after a quiet stretch
    starts a new run. Lags and gaps within their limits are not breaches."""
    from moneymaker.monitor import FeedCooldown

    cd = FeedCooldown({"pm": 250}, {"pm": 500})
    cd.observe("pm", T0, lag_ms=250, gap_ms=500)
    assert cd.holding(T0) is None and cd.breaches == 0
    cd.observe("pm", T0, lag_ms=260)
    assert cd.holding(T0) == "pm feed settling: 780 ms left after 260 ms behind"
    assert cd.holding(T0 + timedelta(milliseconds=780)) is None
    at = T0 + timedelta(seconds=1)
    cd.observe("pm", at, lag_ms=900)
    assert cd.holding(at) == "pm feed settling: 2,000 ms left after 900 ms behind"
    at += timedelta(seconds=1)
    cd.observe("pm", at, lag_ms=260)
    assert cd.holding(at) == "pm feed settling: 2,000 ms left after 900 ms behind"
    at += timedelta(seconds=6)
    cd.observe("pm", at, lag_ms=255)
    assert cd.holding(at) == "pm feed settling: 765 ms left after 255 ms behind"
    assert cd.breaches == 4


def test_feed_cooldown_has_a_floor_and_never_shortens_a_hold():
    """A tiny breach should still hold min_s, and a later shorter hold should not cut an
    earlier, longer one short."""
    from moneymaker.monitor import FeedCooldown

    cd = FeedCooldown({"kalshi": 10}, {}, factor=3, min_s=0.3, max_s=2)
    cd.observe("kalshi", T0, lag_ms=20)
    assert cd.holding(T0) == "kalshi feed settling: 300 ms left after 20 ms behind"
    cd = FeedCooldown({"pm": 250}, {}, factor=3, min_s=0.3, max_s=2)
    cd.observe("pm", T0, lag_ms=600)
    cd.until["pm"] = T0 + timedelta(seconds=5)
    cd.observe("pm", T0 + timedelta(seconds=1), lag_ms=300)
    assert cd.until["pm"] == T0 + timedelta(seconds=5)


def test_monitor_stays_behind_after_a_lag_breach_until_the_feed_settles():
    """Once a lagging message is followed by an on-time one, behind() should name the
    cooldown instead of clearing at once, and clear when the hold ends."""
    from moneymaker.monitor import FeedCooldown

    mon, clock, _ = setup()
    mon.feed_cooldown = FeedCooldown({"pm": 250}, {"pm": 500})
    b = pm_book("0.50")
    b.updated_ts, b.exchange_ts = clock.now, clock.now - timedelta(milliseconds=400)
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) == "pm feed 400 ms behind (limit 250 ms)"
    clock.advance(0.1)
    b = pm_book("0.51")
    b.updated_ts, b.exchange_ts = clock.now, clock.now - timedelta(milliseconds=50)
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) == \
        "pm feed settling: 1,100 ms left after 400 ms behind"
    for left in ("700", "300", None):
        clock.advance(0.4)
        b = pm_book("0.52")
        b.updated_ts, b.exchange_ts = clock.now, clock.now - timedelta(milliseconds=50)
        mon.on_book("pm", b)
        assert mon.behind({"pm": 250}, {"pm": 500}) == (
            left and f"pm feed settling: {left} ms left after 400 ms behind")


def test_monitor_holds_after_a_silent_gap_and_ignores_old_trade_stamps():
    """A gap between updates past the silence limit should start a hold sized by the gap,
    while a snapshot stamped with an hours-old trade time is not a lag breach."""
    from moneymaker.monitor import FeedCooldown

    mon, clock, _ = setup()
    mon.feed_cooldown = FeedCooldown({"pm": 250}, {"pm": 500})
    b = pm_book("0.50")
    b.updated_ts, b.exchange_ts = clock.now, clock.now - timedelta(hours=1)
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) is None
    clock.advance(0.6)
    b = pm_book("0.51")
    b.updated_ts = b.exchange_ts = clock.now
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) == \
        "pm feed settling: 1,800 ms left after 600 ms silent"
    assert mon.feed_cooldown.breaches == 1


def test_a_gap_across_a_change_of_watched_markets_is_not_a_breach():
    """Quiet while new markets are subscribed, as at a 15-minute rollover, should not start a
    hold; the same gap with the watched markets unchanged should."""
    from moneymaker.monitor import FeedCooldown

    mon, clock, _ = setup()
    mon.feed_cooldown = FeedCooldown({"pm": 250}, {"pm": 500})
    b = pm_book("0.50")
    b.updated_ts = b.exchange_ts = clock.now
    mon.on_book("pm", b)
    clock.advance(1)
    mon.set_pairs([])
    mon.set_pairs([monitored()])
    clock.advance(2)
    b.updated_ts = b.exchange_ts = clock.now
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) is None
    clock.advance(3)
    mon.set_pairs([monitored()])
    b.updated_ts = b.exchange_ts = clock.now
    mon.on_book("pm", b)
    assert mon.behind({"pm": 250}, {"pm": 500}) == \
        "pm feed settling: 2,000 ms left after 3,000 ms silent"


def deep_book(yes_ask: str, deep_size: int) -> OrderBook:
    """Returns kalshi_book(yes_ask) with a second ask level five cents up of deep_size."""
    b = kalshi_book(yes_ask)
    b.replace([(D(yes_ask) - D("0.01"), D(100))],
              [(D(yes_ask), D(100)), (D(yes_ask) + D("0.05"), D(deep_size))])
    return b


def test_updates_behind_the_best_price_skip_evaluation_without_an_episode():
    """With no episode open, an update that leaves both best levels alone should not be
    evaluated, and one that moves a best level should."""
    mon, _, _ = setup()
    mon.on_book("pm", pm_book("0.79"))
    mon.on_book("kalshi", deep_book("0.80", 10))
    assert not mon.tracker.open
    evaluated = mon.evaluations
    mon.on_book("kalshi", deep_book("0.80", 20))
    assert mon.evaluations == evaluated and mon.skipped == 1
    mon.on_book("kalshi", deep_book("0.79", 20))
    assert mon.evaluations == evaluated + 1


def test_every_update_is_evaluated_while_an_episode_is_open():
    """An open episode should see deep updates too, so its path stays exact."""
    mon, _, _ = setup()
    mon.on_book("pm", pm_book("0.50"))
    mon.on_book("kalshi", deep_book("0.40", 10))
    assert mon.tracker.open
    evaluated = mon.evaluations
    mon.on_book("kalshi", deep_book("0.40", 20))
    assert mon.evaluations == evaluated + 1 and mon.skipped == 0


def test_a_running_recording_keeps_every_update_evaluated():
    """A watcher that is recording the pair should get every update."""
    mon, _, _ = setup()
    mon.watchers.append(lambda key: key == (ETH_K, ETH_P))
    mon.on_book("pm", pm_book("0.79"))
    mon.on_book("kalshi", deep_book("0.80", 10))
    mon.on_book("kalshi", deep_book("0.80", 20))
    assert mon.skipped == 0


def test_new_pairs_are_evaluated_on_the_next_update():
    """After set_pairs, the next update of an unchanged book should still be evaluated."""
    mon, _, _ = setup()
    mon.on_book("pm", pm_book("0.79"))
    mon.on_book("kalshi", deep_book("0.80", 10))
    mon.set_pairs([monitored()])
    evaluated = mon.evaluations
    mon.on_book("kalshi", deep_book("0.80", 10))
    assert mon.evaluations == evaluated + 1


def test_an_episode_closed_without_a_price_change_reopens_on_the_same_prices():
    """After a sweep closes an episode, an update with the same best prices should reopen it."""
    mon, clock, _ = setup()
    mon.on_book("pm", pm_book("0.50"))
    k = kalshi_book("0.40")
    mon.on_book("kalshi", k)
    assert mon.tracker.open
    mon.tracker.close((ETH_K, ETH_P), clock(), reason="feed_stale")
    mon.on_book("kalshi", kalshi_book("0.40"))
    assert mon.tracker.open


def test_lag_probe_finds_the_worst_stall_in_a_span_and_per_step():
    """max_between should count stalls overlapping the span only; take_peak resets."""
    from moneymaker.monitor import LagProbe

    probe = LagProbe()
    probe.record(5.0, 100.0)
    probe.record(80.0, 101.0)   # stalled from about 100.92 to 101.0
    probe.record(2.0, 102.0)
    probe.record(40.0, 103.0)
    assert probe.max_between(100.95, 101.5) == 80.0
    assert probe.max_between(101.5, 102.5) == 2.0
    assert probe.max_between(101.5, 102.96) == 40.0
    assert probe.max_between(104.0, 105.0) == 0.0
    assert probe.take_peak() == 80.0 and probe.take_peak() == 0.0


def test_stopwatch_records_each_steps_loop_stall():
    """With a lag source, each lap should add the worst stall during that step."""
    from moneymaker.timing import Stopwatch

    peaks = iter([99.0, 3.0, 45.0])
    watch = Stopwatch(lambda: next(peaks))
    watch.lap("fetch_ms")
    watch.lap("store_ms")
    assert watch.laps["fetch_lag_ms"] == 3.0 and watch.laps["store_lag_ms"] == 45.0


def test_kept_day_episodes_give_the_same_summary_as_reading_the_whole_day(tmp_path):
    """Reading only new rows must match a full re-read at every step: new episodes, one
    written late that started earlier, ties in start time, another day's, and a new day."""
    from moneymaker.matching.store import opportunities_between
    from moneymaker.monitor import DayEpisodes
    from moneymaker.opportunities import iso, local_day_bounds, summarize

    store = MatchStore(tmp_path / "m.db")
    day = datetime(2026, 12, 21, 20, 0, tzinfo=UTC)
    n = 0

    def add(start: datetime, net: float, legs=("kalshi", "pm")) -> None:
        nonlocal n
        n += 1
        open_x = start + timedelta(milliseconds=5)
        close_x = start + timedelta(milliseconds=300 + n)
        store.add_opportunity({
            "kalshi_id": f"K{n % 3}", "pm_id": f"p{n % 3}", "label": "L",
            "started_at": iso(start), "ended_at": iso(start + timedelta(seconds=0.3 * n)),
            "duration_s": 0.3 * n, "max_cents_per_contract": 1.0, "max_contracts": 5.0,
            "max_net": net, "capital_at_max": 4.9, "updates": 2, "horizon": "15min",
            "end_reason": "edge_gone", "censored": 0, "episode_uid": f"e{n}",
            "asset": ["BTC", "ETH", "SOL"][n % 3], "template": "t",
            "open_leg": legs[0], "close_leg": legs[1],
            "open_exchange_at": iso(open_x if n % 2 else close_x),
            "close_exchange_at": iso(close_x if n % 2 else open_x),
            "open_received_at": iso(open_x + timedelta(milliseconds=20)),
            "close_received_at": iso(close_x + timedelta(milliseconds=30))})

    kept = DayEpisodes()

    def same(at: datetime) -> None:
        start, end = (iso(x) for x in local_day_bounds(at))
        rows, parts = kept.read(store.db, start, end)
        full = opportunities_between(store.db, start, end)
        assert rows == full
        assert (summarize(rows, start=start, end=end, timing_parts=parts)
                == summarize(full, start=start, end=end))

    for i in range(5):
        add(day + timedelta(minutes=i), 0.1 * i)
    same(day)
    add(day + timedelta(minutes=9), 0.7, ("pm", "kalshi"))
    add(day - timedelta(minutes=30), 0.2)                       # ends late, started earlier
    add(day + timedelta(minutes=2), 0.05)                       # same start as an earlier row
    add(day - timedelta(days=2), 9.0)                           # another day
    same(day)
    same(day)                                                   # nothing new
    add(day + timedelta(days=1), 0.3)
    same(day + timedelta(days=1))                               # a new day reads whole again
    assert len(kept.rows) == 1
    store.close()


def test_the_live_feed_cooldown_logs_each_breach_with_its_kind():
    """Each breach is logged with venue, late or silent, its size and the hold it set; a
    replay's cooldown (log_breaches off) stays quiet."""
    from datetime import UTC, datetime

    import structlog

    from moneymaker.monitor import FeedCooldown

    now = datetime(2026, 12, 22, 9, 12, tzinfo=UTC)
    with structlog.testing.capture_logs() as logs:
        cd = FeedCooldown({"pm": 250.0}, {"pm": 500.0}, log_breaches=True)
        cd.observe("pm", now, lag_ms=395.0)
        cd.observe("pm", now, gap_ms=612.0)
        FeedCooldown({"pm": 250.0}, {"pm": 500.0}).observe("pm", now, lag_ms=900.0)
    rows = [e for e in logs if e["event"] == "monitor.feed_breach"]
    assert [(e["venue"], e["kind"], e["ms"], e["limit_ms"]) for e in rows] == [
        ("pm", "late", 395, 250.0), ("pm", "silent", 612, 500.0)]
    assert rows[0]["hold_ms"] == 1185 and rows[1]["total"] == 2


def test_market_lines_rank_markets_by_net_and_list_idle_ones():
    """Each Kalshi series should get its own paper result over the window, best net first,
    with watched series that had no attempt listed last."""
    from moneymaker.execution.journal import TradeJournal
    from moneymaker.monitor import market_lines

    _, _, store = setup()
    TradeJournal(store.db, "paper_trades")

    def add(kalshi_id, status, exp, locked, loss=0.0, reason="", minutes=5):
        store.db.execute(
            "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, "
            "planned, expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
            "(?, ?, 'p', 'L', ?, ?, 5, ?, ?, ?, 0, '{}')",
            ((T0 - timedelta(minutes=minutes)).isoformat(), kalshi_id, status, reason, exp,
             locked, loss))

    add("KXBTC15M-26NOV060400-00", "hedged", 0.30, 0.25)
    add("KXBTC15M-26NOV060345-45", "unwound", 0.10, 0.00, loss=0.05)
    add("KXDOGE15M-26NOV060400-00", "hedged", 0.50, 0.60)
    add("KXDOGE15M-26NOV060400-00", "no_fill", 0.40, 0.0)
    add("KXHYPE15M-26NOV060400-00", "refused", 0.20, 0.0, reason="15min: traded 5 times")
    add("KXHYPE15M-26NOV060400-00", "refused", 9.00, 0.0,
        reason="kalshi book 42.0 s old (limit 10 s)")
    add("KXSOL15M-26NOV060100-00", "hedged", 1.00, 1.00, minutes=180)  # before the window
    lines = market_lines(store.db, T0 - timedelta(hours=2),
                         ("KXBTC15M", "KXDOGE15M", "KXSOL15M", "KXZEC15M"), "since 2:00 AM")
    assert lines == [
        "", "BY MARKET since 2:00 AM (paper)",
        "  DOGE 15m: 1 trade +$0.60 (exp +$0.50)",
        "     1 no fill",
        "  BTC 15m: 2 trades +$0.20 (exp +$0.40)",
        "  HYPE 15m: 0 trades",
        "     2 refused (+$0.20 exp)",
        "  SOL 15m: no attempts",
        "  ZEC 15m: no attempts",
    ]
    assert max(len(line) for line in lines) <= 40
    assert market_lines(store.db, T0 - timedelta(hours=2), (), "since 2:00 AM")[2:3] == [
        "  DOGE 15m: 1 trade +$0.60 (exp +$0.50)"]


def test_feed_at_summarizes_each_venues_lag_around_a_decision():
    """The journal's feed lag: newest before the decision, the most and count in the 250 ms
    before, and the most in the 150 ms after once that has passed."""
    clock = Clock()
    mon = Monitor(MatchStore(":memory:"), clock=clock)
    for ms, lag in ((-400, 300.0), (-200, 40.0), (-50, 90.0), (-10, 60.0), (100, 170.0)):
        mon.lag_tape["kalshi"].append((T0 + timedelta(milliseconds=ms), lag))
    clock.now = T0 + timedelta(milliseconds=100)
    early = mon.feed_at(T0)
    assert early == {"kalshi_lag_ms": 60.0, "kalshi_lag_max_ms": 90.0, "kalshi_msgs": 3,
                     "kalshi_lag_after_ms": None}
    clock.now = T0 + timedelta(seconds=1)
    assert mon.feed_at(T0)["kalshi_lag_after_ms"] == 170.0
