"""Halt and Resume buttons (execution/control.py)."""
import asyncio
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

import httpx
from test_live import live_trader

from moneymaker.execution.control import PhoneControl

TOKEN = "s3cret-token"


def control(tmp_path, **kw):
    t, _, sent = live_trader({}, tmp_path, **kw)
    c = PhoneControl(t, "https://ntfy.example", "ctl-topic", TOKEN,
                     notify=lambda *a, **k: sent.append(a))
    return t, c, sent


def test_buttons_post_the_command_and_token_to_the_control_topic(tmp_path):
    _, c, _ = control(tmp_path)
    assert c.button("resume") == ("http, Resume, https://ntfy.example/ctl-topic, method=POST, "
                                  "body=resume:s3cret-token, clear=true")


def test_halt_writes_the_halt_file(tmp_path):
    t, c, _ = control(tmp_path)
    assert c.handle(f"halt:{TOKEN}") == "halted"
    assert t.executor.risk.halted() == "halted from the phone"
    assert (tmp_path / "HALT").read_text().strip() == "halted from the phone"
    assert c.handle(f"halt:{TOKEN}") == "already halted"


def test_resume_clears_the_halt_without_a_restart_and_alerts(tmp_path):
    t, c, sent = control(tmp_path)
    t.watch_resume(datetime.now(UTC))  # the start's own resume alert
    t.executor.risk.halt("position check: Kalshi KX: venue holds 0, bot expects 5")
    t.filled = 5
    assert c.handle(f"resume:{TOKEN}") == "resumed"
    assert not t.executor.risk.halted() and not (tmp_path / "HALT").exists()
    assert t.filled == 0  # the trade cap counts again
    assert sent[-1][0] == "MoneyMaker: trading resumed"
    assert "position check" in sent[-1][1]


def test_wrong_token_or_unknown_command_does_nothing(tmp_path):
    t, c, sent = control(tmp_path)
    t.executor.risk.halt("x")
    assert c.handle("resume:guess") is None
    assert c.handle("resume") is None
    assert c.handle(f"reboot:{TOKEN}") is None
    assert t.executor.risk.halted() and sent == []


def test_old_or_repeated_messages_do_nothing(tmp_path):
    t, c, _ = control(tmp_path)
    old = datetime.now(UTC) - timedelta(minutes=10)
    assert c.handle(f"halt:{TOKEN}", sent_at=old) is None
    assert c.handle(f"halt:{TOKEN}", msg_id="m1") == "halted"
    t.executor.risk.halt_path.unlink()
    t.executor.risk.resume()
    assert c.handle(f"halt:{TOKEN}", msg_id="m1") is None  # the same message again
    assert not t.executor.risk.halted()


def test_resume_refuses_while_positions_differ(tmp_path):
    t, c, sent = control(tmp_path)
    t.executor.risk.halt("position check: Kalshi KX: venue holds 0, bot expects 5")
    t.reconciler.strikes = {"pos:kalshi:KX": 3}
    assert c.handle(f"resume:{TOKEN}").startswith("refused: the position check still shows")
    assert t.executor.risk.halted() and (tmp_path / "HALT").exists()
    assert sent[-1][0] == "MoneyMaker: resume refused"


def test_resume_refuses_after_unhedged_contracts_or_a_stale_check(tmp_path):
    t, c, _ = control(tmp_path)
    t.executor.risk.halt("unhedged")
    t.executor.risk.left = D("2.50")
    assert "left $2.50 unhedged" in c.handle(f"resume:{TOKEN}")
    t.executor.risk.left = D(0)
    t.reconciler.last_ok = datetime.now(UTC) - timedelta(seconds=600)
    assert "positions last checked" in c.handle(f"resume:{TOKEN}")


def test_resume_when_not_halted_says_so(tmp_path):
    _, c, sent = control(tmp_path)
    assert c.handle(f"resume:{TOKEN}") == "refused: trading is not halted"
    assert sent[-1][1] == "trading is not halted"


def test_stream_lines_act_and_remember_the_last_id(tmp_path):
    _, c, _ = control(tmp_path)
    now = int(datetime.now(UTC).timestamp())
    assert c.on_line(json.dumps({"event": "keepalive", "time": now})) is None
    assert c.on_line("not json") is None
    msg = {"event": "message", "id": "abc", "time": now, "message": f"halt:{TOKEN}"}
    assert c.on_line(json.dumps(msg)) == "halted" and c.last_id == "abc"


async def test_listen_reads_the_topic_stream(tmp_path):
    t, c, _ = control(tmp_path)
    now = int(datetime.now(UTC).timestamp())
    body = "\n".join(json.dumps(e) for e in (
        {"event": "open", "time": now},
        {"event": "message", "id": "q1", "time": now, "message": f"halt:{TOKEN}"})) + "\n"
    calls = []

    def handler(request):
        calls.append(request.url)
        if len(calls) > 1:
            raise httpx.ConnectError("stop")
        return httpx.Response(200, text=body)

    c.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    task = asyncio.create_task(c.listen())
    for _ in range(100):
        await asyncio.sleep(0.01)
        if len(calls) > 1:
            break
    task.cancel()
    assert t.executor.risk.halted() == "halted from the phone"
    assert str(calls[0]).endswith("/ctl-topic/json")
    assert "since=q1" in str(calls[1])  # a reconnect asks for what it missed


async def test_a_halt_alert_goes_out_at_once_through_on_halt(tmp_path):
    """RiskManager.on_halt lets the monitor send the halt alert without waiting a minute."""
    from test_notify import FakeNotifier

    from moneymaker.monitor import PhoneUpdates

    t, c, _ = control(tmp_path)
    fake = FakeNotifier()
    u = PhoneUpdates(fake, tmp_path / "none.txt", 7200, halt_files=(tmp_path / "HALT",))
    u.resume_button[tmp_path / "HALT"] = c.button("resume")
    t.executor.risk.on_halt = lambda reason: u.tick(datetime.now(UTC), first_refresh_done=False)
    c.handle(f"halt:{TOKEN}")
    await asyncio.sleep(0)
    assert [x[0] for x in fake.sent] == ["MoneyMaker: Trading halted"]
    assert fake.sent[0][2]["actions"].startswith("http, Resume,")


def test_a_failing_halt_alert_never_stops_the_halt(tmp_path):
    from moneymaker.execution.risk import RiskManager

    def boom(reason):
        raise RuntimeError("no loop")

    r = RiskManager(halt_path=tmp_path / "HALT", on_halt=boom)
    r.halt("x")
    assert r.halted() == "x" and (tmp_path / "HALT").exists()
