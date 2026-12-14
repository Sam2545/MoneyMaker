import math

from test_monitor import kalshi_book, pm_book, setup

from moneymaker import opportunities
from moneymaker.opportunities import SizePath, decode_path, size_duration


def stored_path(store) -> list[tuple[int, float, float]]:
    """Returns the single stored path, decoded."""
    [row] = store.db.execute("SELECT * FROM episode_paths").fetchall()
    assert row["format"] == 1
    return decode_path(row["path"], row["points"])


def test_path_records_size_and_edge_changes_with_their_times():
    """Each change in contracts or edge should add a point at its time since open."""
    mon, clock, store = setup()
    mon.on_book("kalshi", kalshi_book("0.40", size=100))
    mon.on_book("pm", pm_book("0.50", size=100))
    clock.advance(0.2)
    mon.on_book("kalshi", kalshi_book("0.40", size=40))
    clock.advance(0.1)
    mon.on_book("kalshi", kalshi_book("0.40", size=40))
    clock.advance(0.3)
    mon.on_book("kalshi", kalshi_book("0.42", size=40))
    clock.advance(0.4)
    mon.on_book("kalshi", kalshi_book("0.50", size=40))
    path = stored_path(store)
    assert [ms for ms, _, _ in path] == [0, 200, 600]
    assert path[0][1] > path[1][1] == path[2][1]
    assert path[2][2] < path[1][2]
    [opp] = store.opportunities_between("0", "9")
    assert opp["updates"] == 4 and math.isclose(opp["duration_s"], 1.0)
    assert math.isclose(path[0][1], opp["open_contracts"], rel_tol=1e-6)


def test_every_episode_gets_a_path_whatever_its_recording():
    """Paths should not depend on the survival recorder or the market's horizon."""
    mon, clock, store = setup()
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(0.05)
    mon.on_book("kalshi", kalshi_book("0.50"))
    [opp] = store.opportunities_between("0", "9")
    assert opp["record_status"] == "not_recorded"
    [row] = store.db.execute("SELECT episode_uid, points, truncated FROM episode_paths")
    assert tuple(row) == (opp["episode_uid"], 1, 0)


def test_encoding_round_trips_and_is_twelve_bytes_a_point():
    """A path should decode to the points added, at 12 bytes each."""
    p = SizePath()
    for i, (c, cents) in enumerate([(10, 1.5), (10, 1.5), (7.5, 1.25), (0.5, 2.0)]):
        p.add(i * 0.0105, c, cents)
    blob = p.encode()
    assert len(p) == 3 and len(blob) == 36
    assert decode_path(blob, 3) == [(0, 10.0, 1.5), (21, 7.5, 1.25), (32, 0.5, 2.0)]


def test_long_paths_stop_at_the_cap_and_say_so(monkeypatch):
    """Past the point cap a path should stop growing and be marked truncated."""
    monkeypatch.setattr(opportunities, "PATH_MAX_POINTS", 3)
    p = SizePath()
    for i in range(5):
        p.add(i, float(i + 1), 1.0)
    assert len(p) == 3 and p.truncated


def test_size_duration_measures_time_at_or_above_a_size():
    """Time at size should run from open until contracts first drop below it."""
    path = [(0, 50.0, 1.0), (120, 30.0, 1.1), (400, 8.0, 1.2)]
    assert size_duration(path, 0.9, 25) == 0.4
    assert size_duration(path, 0.9, 40) == 0.12
    assert size_duration(path, 0.9, 60) == 0.0
    assert size_duration(path, 0.9, 5) == 0.9
