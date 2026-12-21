import json
import re
from datetime import UTC, datetime

from test_research_replay import T0, research_db, rp_iso

from moneymaker.research import report, search, stress
from moneymaker.research.report import Chart, Series, nice_ticks, render, verdict_text
from moneymaker.research.search import SearchConfig
from moneymaker.research.strategies import AgeSchedule


def test_ticks_cover_the_range():
    for lo, hi in ((-3.3, 37.2), (0, 1), (0.0, 0.004), (-12, -1)):
        t = nice_ticks(lo, hi)
        assert t[0] <= lo and t[-1] >= hi and len(t) <= 8


def test_render_draws_each_series_and_a_tip_per_point():
    c = Chart("x", "title", "sub", [0.0, 0.5, 1.0],
              [Series("a", [1.0, 2.0, 3.0], 1, [0.5, 1.5, 2.5], [1.5, 2.5, 3.5]),
               Series("b", [3.0, None, 1.0], 2, dashed=True)],
              markers=[(0.5, "current")], tips=["t0", "t1", "t2"])
    out = render(c)
    assert out.count('class="line s') == 2 and out.count('class="band s') == 1
    data = json.loads(re.search(r'class="tipdata">(.*?)</script>', out).group(1))
    assert len(data["px"]) == 3 and data["tips"] == ["t0", "t1", "t2"]
    assert "<details>" in out and "current" in out


def test_end_labels_dropped_when_they_would_collide():
    c = Chart("x", "t", "s", [0.0, 1.0], [Series("a", [1.0, 0.0], 1), Series("b", [1.0, 0.0], 2)],
              y_range=(0.0, 1.0))
    assert 'class="end"' not in render(c)


def test_verdict_text_drops_the_label():
    assert verdict_text("not supported: on the test days x") == "on the test days x"
    assert verdict_text("keep 0.15 s: it is the best") == "keep 0.15 s: it is the best"


def test_build_writes_the_page_and_a_headline(tmp_path):
    db = research_db(tmp_path / "r.db")
    since, until = rp_iso(T0 - 60), rp_iso(T0 + 3540)
    search.save(db, search.search(db, since, until, SearchConfig(bootstrap=50), current=0.15))
    stress.save(db, stress.stress(db, since, until, {"current": 0.15,
                                                     "schedule": AgeSchedule(0.04, 0.15)}))
    now = datetime.fromtimestamp(T0 + 3540, UTC)
    r = report.build(db, tmp_path / "reports", now=now)
    page = r.path.read_text()
    assert "schedule: entry at 0.04 s, 0.15 s in the last 5 min" in page
    assert r.path.name == "index.html" and page.startswith("<!DOCTYPE html>")
    assert "Profit by entry age" in page and "Stress tests" in page and "Data health" in page
    assert r.lines[0].startswith("current 0.15 s:")
    assert any(line.startswith("worst stress:") for line in r.lines)
    assert "http" not in page.replace("http-equiv", "")     # self-contained


def test_headline_marks_a_supported_change():
    row = {"curve": json.dumps([{"age": 0.15, "v": 10.0}, {"age": 0.05, "v": 14.0}]),
           "current_age": 0.15, "a_star": 0.05, "supported": 1}
    lines = report.headline(row, None, None)
    assert lines == ["current 0.15 s: $10.00/day",
                     "a* 0.05 s: $14.00/day, SUPPORTED on test days"]
