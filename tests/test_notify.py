import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import respx
import structlog

from moneymaker.monitor import PhoneUpdates
from moneymaker.notify import Notifier

T0 = datetime(2026, 12, 3, 12, tzinfo=UTC)


@respx.mock
async def test_notifier_posts_title_tags_and_body():
    """A notification should POST the body to the topic with title, tags and priority."""
    route = respx.post("https://ntfy.sh/mm-secret").mock(return_value=httpx.Response(200))
    n = Notifier("https://ntfy.sh/", "mm-secret")
    assert await n.send("Hi", "line one\nline two", tags="tada", urgent=True)
    req = route.calls[0].request
    assert req.content == b"line one\nline two"
    assert (req.headers["Title"], req.headers["Tags"], req.headers["Priority"]) == (
        "Hi", "tada", "high")
    await n.aclose()


@respx.mock
async def test_notifier_sends_non_ascii_titles_encoded():
    """A title with a non-ASCII character such as "·" should be sent RFC 2047-encoded."""
    from email.header import decode_header

    route = respx.post("https://ntfy.sh/mm-secret").mock(return_value=httpx.Response(200))
    n = Notifier("https://ntfy.sh", "mm-secret")
    assert await n.send("MoneyMaker daily · Dec 14: settled +$1.48", "body → ok")
    raw, charset = decode_header(route.calls[0].request.headers["Title"])[0]
    assert raw.decode(charset) == "MoneyMaker daily · Dec 14: settled +$1.48"
    assert route.calls[0].request.content == "body → ok".encode()
    await n.aclose()


@respx.mock
async def test_notifier_failures_return_false_without_logging_the_topic():
    """Errors should return False, and no log line may contain the topic."""
    route = respx.post("https://ntfy.sh/mm-secret")
    route.side_effect = [httpx.ConnectError("down"), httpx.Response(500)]
    n = Notifier("https://ntfy.sh", "mm-secret")
    with structlog.testing.capture_logs() as logs:
        assert not await n.send("a", "b")
        assert not await n.send("a", "b")
    assert logs and all("mm-secret" not in str(entry) for entry in logs)
    await n.aclose()


class FakeNotifier:
    """Records notifications instead of sending them."""

    def __init__(self):
        self.sent = []

    async def send(self, title, body, **kw):
        self.sent.append((title, body, kw))
        return True

    async def aclose(self):
        return None


async def test_updates_start_after_first_refresh_then_every_interval(tmp_path):
    """The first update waits for the status file, then repeats every interval."""
    status = tmp_path / "status.txt"
    fake = FakeNotifier()
    u = PhoneUpdates(fake, status, 7200, halt_files=())
    u.tick(T0, first_refresh_done=False)
    status.write_text("paper 24h: 3 trades\n")
    u.tick(T0, first_refresh_done=False)
    u.note_lag(42.0)
    u.tick(T0, first_refresh_done=True)
    u.tick(T0 + timedelta(minutes=30), first_refresh_done=True)
    u.tick(T0 + timedelta(hours=2), first_refresh_done=True)
    await asyncio.sleep(0)
    assert [t for t, _, _ in fake.sent] == ["MoneyMaker started", "MoneyMaker update"]
    assert "paper 24h: 3 trades" in fake.sent[0][1] and "42 ms" in fake.sent[0][1]
    assert "0 ms" in fake.sent[1][1]


async def test_halt_alerts_once_and_again_after_it_clears(tmp_path):
    """A halt file should alert once, urgently, and again only after it reappears."""
    halt = tmp_path / "HALT.paper"
    fake = FakeNotifier()
    u = PhoneUpdates(fake, tmp_path / "none.txt", 7200, halt_files=(halt,))
    halt.write_text("daily loss $10.00 reached $10\n")
    u.tick(T0, first_refresh_done=True)
    u.tick(T0, first_refresh_done=True)
    halt.unlink()
    u.tick(T0, first_refresh_done=True)
    halt.write_text("again\n")
    u.tick(T0, first_refresh_done=True)
    await asyncio.sleep(0)
    assert [(t, b) for t, b, _ in fake.sent] == [
        ("MoneyMaker: Paper trading halted", "daily loss $10.00 reached $10"),
        ("MoneyMaker: Paper trading halted", "again")]
    assert all(kw["urgent"] for _, _, kw in fake.sent)


def test_updates_are_off_without_a_topic(tmp_path):
    """Without NTFY_TOPIC nothing should be sent."""
    from moneymaker.config import Settings

    u = PhoneUpdates.from_settings(Settings(_env_file=None), tmp_path / "s.txt")
    assert u.notifier is None
    u.tick(T0, first_refresh_done=True)


async def test_trade_alerts_go_to_their_own_topic_when_set(tmp_path):
    """The trader's alerts use the trades topic when there is one, the main topic otherwise;
    the status stays on the main topic."""
    main, trades = FakeNotifier(), FakeNotifier()
    u = PhoneUpdates(main, tmp_path / "none.txt", 7200, halt_files=(), trades_notifier=trades)
    u.send_trade("MoneyMaker dry-run: 10 ct hedged +$2.14", "body")
    u.send("MoneyMaker update", "status")
    await asyncio.sleep(0)
    assert [t for t, _, _ in trades.sent] == ["MoneyMaker dry-run: 10 ct hedged +$2.14"]
    assert [t for t, _, _ in main.sent] == ["MoneyMaker update"]
    alone = PhoneUpdates(main, tmp_path / "none.txt", 7200, halt_files=())
    alone.send_trade("trade", "body", urgent=True)
    await asyncio.sleep(0)
    assert main.sent[-1] == ("trade", "body", {"urgent": True, "tags": ""})
    await u.close()


@respx.mock
async def test_notifier_sends_action_buttons():
    route = respx.post("https://ntfy.sh/mm-secret").mock(return_value=httpx.Response(200))
    n = Notifier("https://ntfy.sh", "mm-secret")
    button = "http, Resume, https://ntfy.sh/ctl, method=POST, body=resume:t, clear=true"
    assert await n.send("Halted", "why", actions=button)
    assert route.calls[0].request.headers["Actions"] == button
    await n.aclose()


async def test_live_halt_alert_has_resume_and_status_update_has_halt(tmp_path):
    """Only the halt file the buttons control gets Resume; the status update gets Halt."""
    halt, paper = tmp_path / "HALT", tmp_path / "HALT.paper"
    status = tmp_path / "status.txt"
    status.write_text("ok\n")
    fake = FakeNotifier()
    u = PhoneUpdates(fake, status, 7200, halt_files=(halt, paper))
    u.resume_button[halt], u.halt_button = "RESUME", "HALT"
    halt.write_text("position check: x\n")
    paper.write_text("daily loss\n")
    u.tick(T0, first_refresh_done=True)
    await asyncio.sleep(0)
    by_title = {t: (b, kw) for t, b, kw in fake.sent}
    body, kw = by_title["MoneyMaker: Trading halted"]
    assert kw["actions"] == "RESUME" and "Resume refuses while positions differ" in body
    assert "actions" not in by_title["MoneyMaker: Paper trading halted"][1]
    assert by_title["MoneyMaker started"][1]["actions"] == "HALT"


def test_phone_control_is_off_without_its_topic_and_token(tmp_path):
    from types import SimpleNamespace

    from moneymaker.monitor import attach_phone_control

    s = SimpleNamespace(ntfy_control_topic=None, control_token=None, ntfy_server="x")
    u = PhoneUpdates(FakeNotifier(), tmp_path / "s", 7200, halt_files=())
    assert attach_phone_control(SimpleNamespace(), u, s) is None


async def test_trader_halt_alerts_go_to_both_topics(tmp_path):
    """The live trader's halt alert reaches the trades topic too; paper halts stay on main."""
    live, paper = tmp_path / "HALT", tmp_path / "HALT.paper"
    main, trades = FakeNotifier(), FakeNotifier()
    u = PhoneUpdates(main, tmp_path / "none.txt", 7200, halt_files=(live, paper),
                     trades_notifier=trades)
    u.trader_halts.add(live)
    u.resume_button[live] = "RESUME"
    live.write_text("halted from the phone\n")
    paper.write_text("daily loss\n")
    u.tick(T0, first_refresh_done=False)
    await asyncio.sleep(0)
    assert sorted(t for t, _, _ in main.sent) == ["MoneyMaker: Paper trading halted",
                                                 "MoneyMaker: Trading halted"]
    assert [(t, kw["actions"]) for t, _, kw in trades.sent] == [
        ("MoneyMaker: Trading halted", "RESUME")]


async def test_send_all_without_a_trades_topic_sends_once(tmp_path):
    main = FakeNotifier()
    u = PhoneUpdates(main, tmp_path / "none.txt", 7200, halt_files=())
    u.send_all("t", "b")
    await asyncio.sleep(0)
    assert len(main.sent) == 1
