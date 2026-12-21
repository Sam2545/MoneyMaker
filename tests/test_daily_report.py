import json
import sqlite3
from datetime import UTC, datetime, timedelta

from moneymaker.daily_report import build, read_health, refusal_kind
from moneymaker.execution.journal import SCHEMA as JOURNAL_SCHEMA
from moneymaker.execution.settlement import SCHEMA as SETTLE_SCHEMA

END = datetime(2026, 12, 14, 16, 0, tzinfo=UTC)


def db_with(trades, settlements=()):
    """Returns an in-memory database holding paper trades and their settlements."""
    db = sqlite3.connect(":memory:")
    db.executescript(JOURNAL_SCHEMA.format(table="paper_trades"))
    db.executescript(SETTLE_SCHEMA)
    for at, kalshi_id, status, reason, exp, locked, loss, horizon in trades:
        db.execute(
            "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, "
            "planned, expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
            "(?, ?, 'p', 'L', ?, ?, 10, ?, ?, ?, 0, ?)",
            (at.isoformat(timespec="milliseconds"), kalshi_id, status, reason, exp, locked, loss,
             json.dumps({"plan": {"horizon": horizon}})))
    for trade_id, net, payout, at in settlements:
        db.execute("INSERT INTO paper_settlements VALUES (?, 'yes', 'no', ?, ?, ?)",
                   (trade_id, payout, net, at.isoformat(timespec="milliseconds")))
    return db


def test_refusal_reasons_fall_into_named_kinds():
    """Each refusal reason the trader writes should map to its category."""
    assert refusal_kind("kalshi book 42.0 s old (limit 10 s)") == "stale book"
    assert refusal_kind("15min: market already traded 5 times (cap 5 for 15min)") == \
        "per-market trade cap"
    assert refusal_kind("15min: market traded less than 30 s ago") == "30/60 s rule"
    assert refusal_kind("15min: 15min budget is full") == "budget"
    assert refusal_kind("15min: market cap is full") == "per-market $ cap"
    assert refusal_kind("edge 0.0050/ct is below 0.01") == "edge < 1¢"
    assert refusal_kind("pm feed 412 ms behind (limit 250 ms)") == "feed behind"
    assert refusal_kind("pm feed silent 1,022 ms (limit 500 ms)") == "feed behind"
    assert refusal_kind("pm feed settling: 640 ms left after 412 ms behind") == "feed behind"
    assert refusal_kind("event loop 140 ms behind (limit 100 ms)") == "feed behind"
    assert refusal_kind("something new") == "other"


def test_report_leads_with_settled_profit_and_breaks_down_refusals(tmp_path):
    """The title should carry what trades made in the window settled at, leaving out older
    trades settled in it; the body should hold the locked figures, the entry-rule section, the
    classes, refusals with stale-book ones left out of the total, and a suggestion."""
    h = END - timedelta(hours=3)
    trades = [(h, "KXBTCD-A", "hedged", "", 0.6, 0.4, 0, "15min"),
              (h, "KXBTCD-B", "hedged", "", 0.3, 0.3, 0, "hourly"),
              (END - timedelta(days=3), "KXXRP15M-C", "hedged", "", 0.2, 0.2, 0, "15min")]
    trades += [(h, "KXETHD-X", "refused", "15min: market already traded 5 times", 1.0, 0, 0,
                "15min")] * 12
    trades.append((h, "KXETHD-Y", "refused", "kalshi book 42.0 s old (limit 10 s)", 50.0, 0, 0,
                   "15min"))
    trades.append((h, "KXETHD-Z", "refused", "pm feed settling: 640 ms left after 412 ms behind",
                   7.0, 0, 0, "15min"))
    db = db_with(trades, [(1, 0.4, 10, h), (2, -3.0, 0, h),
                          (3, -4.0, 0, END - timedelta(hours=1))])
    title, body = build(db, END, log_dir=tmp_path)
    assert title.endswith("settled -$2.60")
    lines = body.splitlines()
    assert lines[2] == "SETTLED -$2.60 on 2 trades · 1 broken hedges"
    assert lines[3] == "Locked +$0.70 on 2 trades · expected $0.90 → 78% captured"
    assert lines[0] == "Dec 13 8:00AM → Dec 14 8:00AM PT"
    assert lines[4:7] == ["", "BY ENTRY RULE", " no settings recorded yet"]
    assert " 15min: 1 traded · net +$0.40 · settled +$0.40 on 1" in body
    assert " hourly: 1 traded · net +$0.30 · settled -$3.00 on 1" in body
    assert "REFUSED 14 · $12.00 expected" in body
    assert " stale book: 1 · $50.00 (not counted)" in body
    assert " feed behind: 1 · $7.00 (not counted)" in body
    assert " per-market trade cap: 12 · $12.00" in body
    assert "⚠️ 1 hedges paid nothing (KXBTCD)" in body
    assert "💡 per-market trade cap blocked 12 trades ($12.00, mostly KXETHD-X)" in body


def test_feed_drops_pair_stale_with_resumed_and_a_restart_closes_them(tmp_path):
    """A drop should run from its stale event back-dated by silent_s to the resume; a new
    monitor session should close any drop the shutdown left open."""
    local = END.astimezone()
    day = local.date().isoformat()

    def stamp(minutes):
        return (local - timedelta(minutes=minutes)).strftime("%Y-%m-%d %H:%M:%S")

    (tmp_path / f"monitor-{day}.log").write_text("\n".join([
        f"{stamp(60)} [warning  ] monitor.feed_stale             silent_s=10.0 venue=kalshi",
        f"{stamp(55)} [info     ] monitor.feed_resumed           venue=kalshi",
        f"{stamp(30)} [warning  ] monitor.feed_stale             silent_s=10.0 venue=kalshi",
        f"{stamp(20)} [info     ] monitor.session                session=abc",
        f"{stamp(10)} [error    ] kalshi.ws_error                frame={{}}",
    ]) + "\n")
    health = read_health(tmp_path, END - timedelta(hours=24), END)
    assert health.ws_errors == 1
    first, second = health.drops
    assert round(first.seconds(END)) == 310
    assert second.seconds(END) == 0


def test_unsettled_trades_from_the_window_show_as_pending(tmp_path):
    """Trades made in the window whose markets have not resolved should be counted pending."""
    h = END - timedelta(hours=2)
    db = db_with([(h, "KXBTCD-A", "hedged", "", 0.2, 0.2, 0, "daily"),
                  (h, "KXBTCD-B", "hedged", "", 0.2, 0.2, 0, "daily")], [(1, 0.2, 5, h)])
    title, body = build(db, END, log_dir=tmp_path)
    assert title.endswith("settled +$0.20")
    assert body.splitlines()[2] == "SETTLED +$0.20 on 1 trades · 1 pending · 0 broken hedges"


def test_report_reads_a_file_database_read_only(tmp_path):
    """The report's connection should refuse writes and still build from existing tables."""
    import pytest

    from moneymaker.daily_report import open_read_only

    path = tmp_path / "m.db"
    src = sqlite3.connect(path)
    src.executescript(JOURNAL_SCHEMA.format(table="paper_trades"))
    src.close()
    db = open_read_only(path)
    with pytest.raises(sqlite3.OperationalError):
        db.execute("CREATE TABLE x (a)")
    title, _ = build(db, END, log_dir=tmp_path)
    assert title.endswith("nothing settled")


def test_results_are_split_by_the_entry_rule_each_trader_ran(tmp_path):
    """Each trader's results should be listed per entry rule from the sessions' settings, for
    the window and all time; a shadow age no session stored is inferred from its trades, and
    no-fills are neither settled nor pending."""
    def at(hours):
        return (END - timedelta(hours=hours)).isoformat(timespec="milliseconds")

    old = END - timedelta(hours=30)
    new = END - timedelta(hours=2)
    db = db_with([(old, "KXBTC15M-A", "hedged", "", 1.0, 1.0, 0, "15min"),
                  (new, "KXBTC15M-B", "hedged", "", 0.5, 0.4, 0, "15min"),
                  (new, "KXBTC15M-C", "no_fill", "", 0.3, 0, 0, "15min")],
                 [(1, 1.0, 10, old), (2, 0.4, 10, new)])
    db.executescript(JOURNAL_SCHEMA.format(table="paper_trades_shadow"))
    db.execute("INSERT INTO paper_trades_shadow (started_at, kalshi_id, pm_id, label, status, "
               "reason, planned, expected_net, locked_net, realized_loss, unhedged, detail) "
               "VALUES (?, 'k', 'p', 'L', 'hedged', '', 10, 0.6, 0.6, 0, 0, ?)",
               (at(30), json.dumps({"plan": {"horizon": "15min", "signal_age_s": 0.2513}})))
    db.execute("CREATE TABLE collector_sessions (started_at TEXT, config TEXT)")
    db.execute("INSERT INTO collector_sessions VALUES (?, ?)", (at(48), json.dumps(
        {"auto_trading": "paper", "paper_min_signal_age_s": 0.15})))
    db.execute("INSERT INTO collector_sessions VALUES (?, ?)", (at(4), json.dumps(
        {"auto_trading": "paper", "paper_min_signal_age_s": 0.04,
         "paper_late_min_signal_age_s": 0.15, "paper_late_window_s": 300,
         "paper_shadow_min_signal_age_s": 0.15})))
    _, body = build(db, END, log_dir=tmp_path)
    lines = body.splitlines()
    assert lines[1] == "Entry now: main 0.04 s, 0.15 s in last 5 min · shadow 0.15 s"
    assert "SETTLED +$0.40 on 1 trades · 0 broken hedges" in lines
    i = lines.index("BY ENTRY RULE")
    assert lines[i + 1:i + 9] == [
        "main 0.04 s, 0.15 s in last 5 min · Dec 14 4:00 AM → now PT",
        " 24h: 2 traded · settled +$0.40 on 1",
        " all: 2 traded · settled +$0.40 on 1 · +$2.40/day locked",
        "main 0.15 s · Dec 12 8:00 AM → Dec 14 4:00 AM PT",
        " 24h: 0 traded · settled +$0.00 on 0",
        " all: 1 traded · settled +$1.00 on 1 · +$0.55/day locked",
        "shadow 0.15 s · Dec 14 4:00 AM → now PT",
        " 24h: 0 traded · locked +$0.00 (not settled)",
    ]
    assert lines[i + 10:i + 13] == [
        "shadow 0.25 s (inferred) · Dec 12 8:00 AM → Dec 14 4:00 AM PT",
        " 24h: 0 traded · locked +$0.00 (not settled)",
        " all: 1 traded · locked +$0.60 (not settled) · +$0.33/day locked"]
