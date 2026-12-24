"""The live process and the monitor's desk, split, behave as the monitor's one live trader:
the live process trades and checks its own positions; the desk reports on it."""
import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from types import SimpleNamespace

from test_live import FakeClient, P, live_trader, pos, reconciler
from test_paper import T0, book, live_edge, pair, sim

from moneymaker.execution.bridge import (
    CheckFile,
    DeskWatch,
    LivePeer,
    Outbox,
    ResumeWatch,
    outbox_notifiers,
    read_events,
    write_check,
    write_json,
)
from moneymaker.execution.desk import LiveDesk, find_twin
from moneymaker.execution.executor import Executor
from moneymaker.execution.journal import TradeJournal
from moneymaker.execution.live import Reading
from moneymaker.execution.risk import RiskLimits, RiskManager
from moneymaker.fees import FeeModel
from moneymaker.live_process import ProcessTrader
from moneymaker.models import Venue
from moneymaker.treasury import Treasury

K = Venue.KALSHI
CASH = {K: D("97.91"), P: D("47.41")}
PAPER = {"status": "hedged", "contracts": D(5), "net": D("0.30"), "reason": ""}


def process_trader(books, tmp_path, db=None):
    """Returns the live process's trader on books, its outbox and the journal's database."""
    venues = {K: sim(K, books), P: sim(P, books)}
    lim = RiskLimits(allowed_statuses=frozenset({"auto_approved"}), min_signal_age_s=0.0,
                     max_contracts=D(5), max_pair_notional=D(50), max_unhedged_notional=D(50))
    db = db or sqlite3.connect(":memory:")
    journal = TradeJournal(db, "trades")
    ex = Executor(dict(venues), FeeModel(), Treasury(), RiskManager(lim, tmp_path / "HALT"))
    outbox = Outbox(db)
    notify, notify_all = outbox_notifiers(outbox)
    t = ProcessTrader(ex, lim, lambda: FeeModel(), {}, books=lambda v, m: books.get(m),
                      max_in_flight=1, mode="live", record=journal.record, outbox=outbox,
                      state_path=tmp_path / "live.state.json",
                      resumes=ResumeWatch(tmp_path / "live.resume"), notify=notify,
                      notify_all=notify_all, halt_button="halt")
    t.check_path = tmp_path / "live.check.json"
    t.desk = DeskWatch(tmp_path / "live.desk.json", began=t.began)
    now = datetime.now(UTC)
    k = FakeClient(K, positions=[pos(K, "KX", 5)])
    p = FakeClient(P, positions=[pos(P, "pm", -5)])
    t.reconciler, _ = reconciler(tmp_path, k=k, p=p,
                                 scope={(K, "KX"): now + timedelta(minutes=5),
                                        (P, "pm"): now + timedelta(minutes=5)},
                                 clock=lambda: datetime.now(UTC),
                                 busy=lambda: bool(t.tasks))
    t.reconciler.notify = notify
    t.reconciler.last_ok = now
    t.reconciler.readings = {v: Reading(D(100), D(0), now) for v in (K, P)}
    ex.journal = t.journal
    t.behind = t.gate(lambda: None)
    return t, outbox, db


def desk_for(db, tmp_path, paper_started):
    """Returns a desk on db with a paper trader whose episode started at paper_started."""
    t, _, sent = live_trader({}, tmp_path)
    loop = asyncio.get_running_loop()
    fut = loop.create_future()
    fut.set_result(PAPER)
    t.twin = lambda ep: None  # a paper trader is running

    async def read_cash(shard):
        return dict(CASH)

    peer = LivePeer(db, "trades", tmp_path / "live.state.json", tmp_path / "live.resume")
    t.stopped_for = None  # no resume alert due: only the alerts under test are sent
    desk = LiveDesk(t, peer, lambda *a, **k: sent.append(a), lambda *a, **k: sent.append(a),
                    paper=SimpleNamespace(outcomes={(pair().key, paper_started): fut}),
                    read_cash=read_cash, desk_path=tmp_path / "live.desk.json")
    t.reconciler = CheckFile(tmp_path / "live.check.json")
    desk.last_id = 0
    return desk, sent


async def test_a_trade_alert_through_the_desk_matches_the_one_process_alert(tmp_path):
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    one, _, sent_one = live_trader(books, tmp_path)

    async def read_cash(plan):
        return dict(CASH)

    loop = asyncio.get_running_loop()
    done = loop.create_future()
    done.set_result(PAPER)
    one.read_cash, one.twin = read_cash, (lambda ep: done)
    one.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await one.drain()

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, db = process_trader(books, tmp_path)
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    [(_, kind, _)] = read_events(db, 0)
    assert kind == "trade"
    # The monitor's paper trader saw the same signal 3 ms later.
    desk, sent = desk_for(db, tmp_path, T0 + timedelta(milliseconds=3))
    await desk.tick(datetime.now(UTC))
    await desk.drain()
    assert sent == sent_one
    assert "paper: filled 5 ct +$0.30" in sent[0][1].splitlines()


async def test_a_no_fill_alert_through_the_desk_matches_the_one_process_alert(tmp_path):
    def books_():
        b = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
        return b, live_edge(b)

    books, edge = books_()
    books["pm"].replace([(D("0.30"), D(100))], [(D("0.31"), D(100))])
    one, _, sent_one = live_trader(books, tmp_path)
    loop = asyncio.get_running_loop()
    done = loop.create_future()
    done.set_result(PAPER)
    one.twin = lambda ep: done
    one.on_edge(pair(), edge, T0, T0 + timedelta(seconds=1))
    await one.drain()

    books, edge = books_()
    books["pm"].replace([(D("0.30"), D(100))], [(D("0.31"), D(100))])
    t, _, db = process_trader(books, tmp_path)
    t.on_edge(pair(), edge, T0, T0 + timedelta(seconds=1))
    await t.drain()
    desk, sent = desk_for(db, tmp_path, T0)
    await desk.tick(datetime.now(UTC))
    await desk.drain()
    assert sent == sent_one == []  # both wait for the hourly summary
    later = datetime.now(UTC) + timedelta(hours=1)
    one.flush_no_fills(later)
    desk.trader.flush_no_fills(later, desk.send_trade)  # what desk.tick does each poll
    assert sent == sent_one and sent[0][0].startswith("MoneyMaker live: 1 no-fill, ")


async def test_venue_and_cash_alerts_pass_through_with_the_desks_halt_button(tmp_path):
    t, outbox, db = process_trader({}, tmp_path)
    t.venue_resumed(K, "slow answers")
    outbox.post("alert", title="cash", body="low", urgent=True, tags="warning")
    desk, _ = desk_for(db, tmp_path, T0)
    calls = []
    desk.send_all = lambda *a, **k: calls.append(("all", a, k))
    desk.send_trade = lambda *a, **k: calls.append(("trade", a, k))
    desk.trader.halt_button = "BUTTON"
    await desk.tick(datetime.now(UTC))
    assert [(c[0], c[1][0], c[2]["actions"]) for c in calls] == [
        ("all", "MoneyMaker: trading resumed", "BUTTON"), ("trade", "cash", "")]
    assert calls[1][2]["urgent"] is True


def test_twins_match_the_nearest_episode_of_the_same_pair_within_a_second():
    near, far, other = object(), object(), object()
    outcomes = {(("KX", "pm"), T0 + timedelta(milliseconds=800)): far,
                (("KX", "pm"), T0 - timedelta(milliseconds=5)): near,
                (("KX2", "pm"), T0): other}
    assert find_twin(outcomes, ("KX", "pm"), T0) is near
    assert find_twin(outcomes, ("KX", "pm"), T0 + timedelta(seconds=3)) is None


def test_the_check_file_carries_the_live_process_check_to_the_desk(tmp_path):
    rec, _ = reconciler(tmp_path)
    now = datetime.now(UTC)
    rec.last_ok, rec.strikes, rec.checks = now, {"pos:x": 1}, 4
    rec.readings = {K: Reading(D("12.5"), D("3"), now), P: Reading(D("7"), D("0"), now)}
    path = tmp_path / "check.json"
    write_check(path, rec)
    f = CheckFile(path, stale_s=120)
    assert f.load() and not f.load()  # rereads only on change
    assert f.last_ok == now and f.readings[K].spendable == D("12.5") and f.checks == 4
    assert f.stale_reason(now) == "position check found a difference; checking again"
    rec.strikes = {}
    write_check(path, rec)
    f.mtime = None
    f.load()
    assert f.stale_reason(now) is None
    assert f.stale_reason(now + timedelta(seconds=200)).startswith("positions last reconciled")


def state(tmp_path, *, at, started=0, in_flight=0, stop=None, began=T0, left="0"):
    write_json(tmp_path / "live.state.json", {
        "at": at.isoformat(), "began": began.isoformat(), "mode": "live", "started": started,
        "in_flight": in_flight, "stop": stop, "left": left, "pid": 1})


async def test_the_live_process_checks_its_own_trades_and_writes_the_check(tmp_path):
    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, _ = process_trader(books, tmp_path)
    rec = t.reconciler
    # Its own trade: the venues hold its pair, the check agrees, and the desk can read it.
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    await t.drain()
    assert rec.expected == {(K, "KX"): D(5), (P, "pm"): D(-5)}
    task = asyncio.create_task(t.check_loop(30))
    await asyncio.sleep(0.05)
    task.cancel()
    assert not rec.strikes and not rec.risk.halted()
    f = CheckFile(tmp_path / "live.check.json")
    assert f.load() and f.last_ok == rec.last_ok and f.stale_reason(datetime.now(UTC)) is None
    # A trade in flight: the check waits.
    t.tasks.add(object())
    checks = rec.checks
    assert await rec.check() == [] and rec.checks == checks


async def test_the_live_process_pauses_after_the_monitor_is_down_for_ten_minutes(tmp_path):
    t, _, _ = process_trader({}, tmp_path)
    t.reconciler.stale_s = 3600.0  # only the desk's silence matters here
    now = t.began
    assert t.stop_reason(now + timedelta(minutes=9)) is None  # no desk yet: counts from start
    why = t.stop_reason(now + timedelta(minutes=10, seconds=1))
    assert why.startswith("the monitor has been down for 10 min")
    desk, _ = desk_for(sqlite3.connect(":memory:"), tmp_path, T0)
    await desk.tick(datetime.now(UTC))  # the desk's heartbeat
    assert t.stop_reason(datetime.now(UTC) + timedelta(minutes=9)) is None
    assert t.stop_reason(datetime.now(UTC) + timedelta(minutes=11)) is not None


async def test_resume_from_the_desk_clears_the_live_process_halt_and_trade_count(tmp_path):
    t, _, _ = process_trader({}, tmp_path)
    t.resumes.start()
    t.executor.risk.halt("trade cap reached")
    t.filled = 5
    assert not t.poll_resume()
    (tmp_path / "live.resume").write_text("first\n")
    assert not t.poll_resume()  # HALT still there: ignored
    assert t.executor.risk.halted()
    (tmp_path / "HALT").unlink()
    assert t.executor.risk.halted() == "trade cap reached"  # removing the file alone is not enough
    (tmp_path / "live.resume").write_text("second\n")
    assert t.poll_resume()
    assert t.executor.risk.halted() is None and t.filled == 0


async def test_the_desk_is_stopped_while_the_live_process_is_down_or_not_trading(tmp_path):
    db = sqlite3.connect(":memory:")
    desk, sent = desk_for(db, tmp_path, T0)
    t = desk.trader
    t.peer = desk.peer
    now = datetime.now(UTC)
    t.stopped_for = None
    assert t.stop_reason(now) == "the live process is not running"
    state(tmp_path, at=now, stop="positions not yet reconciled")
    desk.peer.load()
    assert t.stop_reason(now) == "positions not yet reconciled"
    state(tmp_path, at=now)
    await desk.tick(now)
    assert t.stop_reason(now) is None
    state(tmp_path, at=now, began=T0 + timedelta(hours=1))  # the live process restarted
    await desk.tick(now)
    assert any(a[0] == "MoneyMaker: trading resumed"
               and "the live process (re)started" in a[1] for a in sent)


async def test_the_live_process_state_tells_the_desk_about_trades_and_halts(tmp_path):
    t, _, _ = process_trader({}, tmp_path)
    now = datetime.now(UTC)
    t.write_state(now)
    peer = LivePeer(sqlite3.connect(":memory:"), "trades", tmp_path / "live.state.json")
    s = peer.load()
    assert (s.started, s.in_flight, s.stop) == (0, 0, None)
    t.executor.risk.halt("halted from the phone")
    t.started = 2
    t.write_state(now + timedelta(seconds=1))
    peer.load()
    assert peer.stop_reason(now) == "halted: halted from the phone"
    assert peer.state.started == 2


def test_the_two_roles_split_one_live_trader(tmp_path, monkeypatch):
    """The live process's trader takes the edges, checks its own positions and posts its
    alerts; the monitor's desk takes no edges and reads the live process's files."""
    from test_live import settings
    from test_monitor import Clock

    from moneymaker.execution.live import Reconciler
    from moneymaker.execution.paper import AutoTrader
    from moneymaker.matching.store import MatchStore
    from moneymaker.monitor import Monitor, PhoneUpdates, attach_live_trader

    monkeypatch.chdir(tmp_path)
    seen = []
    monkeypatch.setattr(AutoTrader, "on_edge", lambda self, *a: seen.append(self))
    s = settings(auto_trading="live", live_trading=True, fees_verified=True,
                 pm_short_price_verified=True)
    store = MatchStore(":memory:")
    mon = Monitor(store, clock=Clock())
    outbox = Outbox(store.db)
    trader = attach_live_trader(mon, store, s, FakeClient(K), FakeClient(P), None,
                                role="trader", trader_cls=ProcessTrader, outbox=outbox)
    mon.on_edge("pair", "edge", "start", "now")
    assert seen == [trader] and isinstance(trader.reconciler, Reconciler)
    assert trader.read_cash is None and trader.peer is None and trader.watch is None
    trader.reconciler.notify("t", "b")
    assert [k for _, k, _ in read_events(store.db, 0)] == ["alert"]

    mon2 = Monitor(store, clock=Clock())
    updates = PhoneUpdates(None, tmp_path / "status.txt", 3600)
    desk = attach_live_trader(mon2, store, s, FakeClient(K), FakeClient(P), updates,
                              role="desk")
    assert mon2.on_edge is None
    assert isinstance(desk.peer, LivePeer) and isinstance(desk.reconciler, CheckFile)
    assert desk.watch is not None and desk.peer.table == "trades"


async def test_the_live_process_never_trades_live_unless_the_monitor_has_stopped_trading():
    """LIVE_PROCESS is the switch both processes read: off, the monitor trades and the live
    process exits; live mode without it refuses to start."""
    import pytest
    from test_live import settings

    from moneymaker.live_process import run_live_process

    s = settings(auto_trading="live", live_trading=True, fees_verified=True,
                 pm_short_price_verified=True)
    assert await run_live_process("crypto", settings=s) is None
    with pytest.raises(RuntimeError, match="LIVE_PROCESS=true"):
        await run_live_process("crypto", mode="live", settings=s)
    paper = settings(auto_trading="paper", live_process=True)
    assert await run_live_process("crypto", settings=paper) is None


def test_the_desk_ignores_a_process_in_another_mode(tmp_path):
    now = datetime.now(UTC)
    peer = LivePeer(sqlite3.connect(":memory:"), "trades", tmp_path / "live.state.json",
                    mode="live")
    write_json(tmp_path / "live.state.json", {
        "at": now.isoformat(), "began": now.isoformat(), "mode": "dry-run", "started": 3,
        "in_flight": 0, "stop": None, "left": "0", "pid": 1})
    assert peer.load() is None and peer.stop_reason(now) == "the live process is not running"


async def test_the_desk_alerts_once_when_the_live_process_is_down_and_when_it_is_back(tmp_path):
    db = sqlite3.connect(":memory:")
    desk, _ = desk_for(db, tmp_path, T0)
    calls = []
    desk.send_all = lambda *a, **k: calls.append((a[0], k.get("urgent")))
    now = datetime.now(UTC)
    await desk.tick(now)
    await desk.tick(now + timedelta(seconds=30))
    assert calls == []
    await desk.tick(now + timedelta(seconds=61))
    await desk.tick(now + timedelta(seconds=90))
    assert calls == [("MoneyMaker: live process down", True)]
    state(tmp_path, at=now + timedelta(seconds=95))
    await desk.tick(now + timedelta(seconds=95))
    assert calls[-1][0] == "MoneyMaker: live process back"


def test_the_file_writer_writes_the_latest_value_off_the_calling_thread(tmp_path):
    """put() should return at once and the file should end with the newest value."""
    import threading

    from moneymaker.execution.bridge import FileWriter, read_json

    w = FileWriter()
    path = tmp_path / "state.json"
    for i in range(50):
        w.put(path, {"n": i})
    w.flush()
    assert read_json(path) == {"n": 49}
    assert w.thread.name == "live-files" and w.thread is not threading.current_thread()


async def test_a_live_trade_closes_the_trade_gate_until_its_task_ends(tmp_path):
    """While the live process's trade runs, background threads must find the gate closed."""
    from moneymaker.execution.gate import GATE

    books = {"KX": book(K, "KX", "0.39", "0.40"), "pm": book(P, "pm", "0.50", "0.51")}
    t, _, _ = process_trader(books, tmp_path)
    seen = []
    real = t.executor.execute

    async def execute(*a, **k):
        seen.append(GATE.is_open())
        return await real(*a, **k)

    t.executor.execute = execute
    assert GATE.is_open()
    t.on_edge(pair(), live_edge(books), T0, T0 + timedelta(seconds=1))
    assert not GATE.is_open()
    await t.drain()
    await asyncio.sleep(0)
    assert seen == [False] and GATE.is_open() and GATE.in_flight == 0
