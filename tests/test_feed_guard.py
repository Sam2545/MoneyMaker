"""Stale-feed protection: the monitor's venue-silence guard and Kalshi feed loss handling."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from test_monitor import ETH_K, ETH_P, Clock, kalshi_book, monitored, pm_book

from moneymaker.config import Settings
from moneymaker.matching.store import MatchStore
from moneymaker.monitor import Monitor
from moneymaker.venues.kalshi import client as kalshi_client


def guarded(stale_s: float | None = 10.0) -> tuple[Monitor, Clock, MatchStore]:
    """Returns a monitor on the ETH pair with the feed guard at stale_s, and its clock."""
    store = MatchStore(":memory:")
    clock = Clock()
    mon = Monitor(store, clock=clock, feed_stale_s=stale_s)
    mon.set_pairs([monitored()])
    return mon, clock, store


def test_a_silent_venue_closes_episodes_as_feed_stale():
    """With Kalshi silent past the limit, the open episode should close as censored feed_stale
    and a PM update should not reopen it."""
    mon, clock, store = guarded()
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    assert set(mon.tracker.open) == {(ETH_K, ETH_P)}
    clock.advance(11)
    mon.sweep()
    assert not mon.tracker.open and set(mon.stale) == {"kalshi", "pm"}
    [opp] = store.opportunities_between("0", "9")
    assert opp["end_reason"] == "feed_stale" and opp["censored"] == 1
    assert mon.on_book("pm", pm_book("0.50")) is None and not mon.tracker.open


def test_a_resumed_venue_trades_again():
    """An update from the silent venue should clear the stale flag and allow episodes."""
    mon, clock, _ = guarded()
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(11)
    mon.on_book("pm", pm_book("0.50"))
    assert set(mon.stale) == {"kalshi"} and not mon.tracker.open
    mon.on_book("kalshi", kalshi_book("0.40"))
    assert not mon.stale and set(mon.tracker.open) == {(ETH_K, ETH_P)}
    assert mon.stale_events == 1


def test_quiet_within_the_limit_is_not_stale():
    """A venue quiet for less than the limit should keep its episodes open."""
    mon, clock, _ = guarded()
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(9)
    mon.sweep()
    assert set(mon.tracker.open) == {(ETH_K, ETH_P)} and not mon.stale


def test_the_guard_can_be_turned_off():
    """With feed_stale_s None, silence alone should never close an episode."""
    mon, clock, _ = guarded(None)
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(600)
    mon.sweep()
    assert set(mon.tracker.open) == {(ETH_K, ETH_P)}


SNAPSHOT = {"type": "orderbook_snapshot", "sid": 1, "seq": 1,
            "msg": {"market_ticker": ETH_K, "yes_dollars_fp": [["0.39", "100"]],
                    "no_dollars_fp": [["0.60", "100"]]}}
OVERFLOW = {"type": "error", "sid": 1, "seq": 2,
            "msg": {"code": 25, "msg": "Subscription buffer overflow"}}


class FakeWS:
    """A WebSocket that replays frames, then stays silent."""

    def __init__(self, frames: list[dict]) -> None:
        """Stores the frames to return from recv."""
        self.frames = [json.dumps(f) for f in frames]

    async def __aenter__(self):
        """Returns itself as the open socket."""
        return self

    async def __aexit__(self, *exc) -> None:
        """Closes nothing."""

    async def send(self, _: str) -> None:
        """Accepts the subscribe command."""

    async def recv(self) -> str:
        """Returns the next frame, or waits forever once they run out."""
        if self.frames:
            return self.frames.pop(0)
        await asyncio.sleep(3600)
        raise AssertionError("unreachable")


def stream(monkeypatch, sessions: list[list[dict]], silence_s: float = 30.0):
    """Returns a Kalshi book stream over fake sockets, one per connection, and the connect log."""
    connects: list[int] = []

    def connect(*_a, **_k):
        connects.append(1)
        return FakeWS(sessions[len(connects) - 1])

    monkeypatch.setattr(kalshi_client.websockets, "connect", connect)
    monkeypatch.setattr(kalshi_client, "backoff_delay", lambda *a, **k: 0)
    client = kalshi_client.KalshiClient(Settings(_env_file=None, kalshi_ws_silence_s=silence_s))
    client.signer = SimpleNamespace(headers=lambda *a: {})
    return client._stream_ws([ETH_K]), connects


@pytest.mark.parametrize("frames,silence_s", [([SNAPSHOT, OVERFLOW], 30.0), ([SNAPSHOT], 0.05)])
def test_kalshi_reconnects_when_its_feed_is_lost(monkeypatch, frames, silence_s):
    """A subscription error, or silence past the limit, should unsync the books and
    reconnect, and the new snapshot should sync them again."""
    books, connects = stream(monkeypatch, [frames, [SNAPSHOT]], silence_s)

    async def run():
        first = await anext(books)
        assert first.synced
        seen = []
        orig = first.invalidate

        def invalidate():
            seen.append(first.synced)
            orig()
        first.invalidate = invalidate
        again = await asyncio.wait_for(anext(books), 5)
        await books.aclose()
        return first, again, seen

    first, again, seen = asyncio.run(run())
    assert seen == [True] and again is first and again.synced and len(connects) == 2


def test_kalshi_errors_without_a_subscription_do_not_reconnect(monkeypatch):
    """An error not tied to a subscription should be logged and the feed kept."""
    plain = {"type": "error", "msg": {"code": 8, "msg": "Unknown command"}}
    books, connects = stream(monkeypatch, [[SNAPSHOT, plain, {**SNAPSHOT, "seq": 2}]])

    async def run():
        await anext(books)
        await asyncio.wait_for(anext(books), 5)
        await books.aclose()

    asyncio.run(run())
    assert len(connects) == 1


class Sent:
    """A notifier that records what it was asked to send."""

    def __init__(self) -> None:
        """Starts with nothing sent."""
        self.sent: list[tuple[str, bool]] = []

    async def send(self, title: str, body: str, *, tags: str = "", urgent: bool = False) -> bool:
        """Records the title and urgency."""
        self.sent.append((title, urgent))
        return True


def alerts(steps) -> list[tuple[str, bool]]:
    """Runs (seconds after T0, stale map) steps through PhoneUpdates.feeds; returns sends."""
    from datetime import timedelta

    from test_monitor import T0

    from moneymaker.monitor import PhoneUpdates

    note = Sent()

    async def run():
        phone = PhoneUpdates(note, __import__("pathlib").Path("/nonexistent"), 3600)
        for at, stale in steps:
            phone.feeds(T0 + timedelta(seconds=at),
                        {v: T0 + timedelta(seconds=s) for v, s in stale.items()})
        await asyncio.sleep(0)
    asyncio.run(run())
    return note.sent


def test_a_feed_down_for_30_s_alerts_once_then_reports_recovery():
    """A venue silent 30 s should send one urgent alert and one recovery message."""
    sent = alerts([(15, {"kalshi": 0}), (31, {"kalshi": 0}), (60, {"kalshi": 0}), (90, {})])
    assert sent == [("MoneyMaker: Kalshi feed down", True),
                    ("MoneyMaker: Kalshi feed back", False)]


def test_short_silences_do_not_alert():
    """A venue stale for under 30 s, as around a resubscribe, should send nothing."""
    assert alerts([(12, {"pm": 0}), (25, {"pm": 0}), (26, {})]) == []


def test_a_flapping_feed_alerts_at_most_every_ten_minutes():
    """A second outage within ten minutes of the first alert should not alert again."""
    sent = alerts([(31, {"kalshi": 0}), (40, {}), (300, {"kalshi": 200}), (400, {}),
                   (700, {"kalshi": 650}), (720, {})])
    assert [t for t, _ in sent] == ["MoneyMaker: Kalshi feed down", "MoneyMaker: Kalshi feed back",
                                    "MoneyMaker: Kalshi feed down", "MoneyMaker: Kalshi feed back"]


def test_a_feed_that_never_connects_goes_stale_after_the_grace():
    """A venue that sends nothing after startup should go stale once the grace has passed."""
    mon, clock, _ = guarded()
    mon.expect_feeds(("kalshi", "pm"), clock(), 60)
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(65)
    mon.on_book("pm", pm_book("0.50"))
    assert mon.stale_feed(clock()) is None
    clock.advance(10)
    mon.on_book("pm", pm_book("0.50"))
    mon.sweep()
    assert set(mon.stale) == {"kalshi"}


def test_silence_with_nothing_open_is_not_stale():
    """Once every watched market has closed, silence should not go stale or keep a venue
    stale, and the clock should restart so a successor gets the full limit."""
    from dataclasses import replace

    mon, clock, _ = guarded()
    pair = monitored()
    closing = replace(pair, kalshi=pair.kalshi.model_copy(update={"close_time": clock.now}))
    mon.set_pairs([closing])
    mon.on_book("kalshi", kalshi_book("0.40"))
    mon.on_book("pm", pm_book("0.50"))
    clock.advance(60)
    mon.sweep()
    assert not mon.stale and mon.stale_events == 0
    mon.set_pairs([pair])
    clock.advance(9)
    assert mon.stale_feed(clock()) is None
    clock.advance(2)
    assert mon.stale_feed(clock()) is not None


class SlowWS(FakeWS):
    """A FakeWS that waits gap_s before each frame."""

    def __init__(self, frames: list[dict], gap_s: float) -> None:
        """Stores the frames and the wait between them."""
        super().__init__(frames)
        self.gap_s = gap_s

    async def recv(self) -> str:
        """Waits gap_s, then returns the next frame as FakeWS does."""
        await asyncio.sleep(self.gap_s)
        return await super().recv()


def test_a_steady_feed_longer_than_the_silence_limit_is_kept(monkeypatch):
    """Frames every 40 ms for 0.6 s should keep pushing a 0.2 s deadline forward, so the
    connection is never dropped."""
    delta = {"type": "orderbook_delta", "sid": 1,
             "msg": {"market_ticker": ETH_K, "price_dollars": "0.40", "delta_fp": "1",
                     "side": "yes"}}
    frames = [SNAPSHOT] + [{**delta, "seq": 2 + i} for i in range(15)]
    connects: list[int] = []

    def connect(*_a, **_k):
        connects.append(1)
        return SlowWS(frames, 0.04)

    monkeypatch.setattr(kalshi_client.websockets, "connect", connect)
    client = kalshi_client.KalshiClient(Settings(_env_file=None, kalshi_ws_silence_s=0.2))
    client.signer = SimpleNamespace(headers=lambda *a: {})

    async def run():
        books = client._stream_ws([ETH_K])
        n = 0
        async for _ in books:
            n += 1
            if n == 16:
                break
        await books.aclose()
        return n

    assert asyncio.run(run()) == 16 and connects == [1]


def delta(seq: int, ts_ms: int, qty: str = "5") -> dict:
    """Returns a Kalshi orderbook_delta frame adding qty YES bids at 0.39."""
    return {"type": "orderbook_delta", "sid": 1, "seq": seq,
            "msg": {"market_ticker": ETH_K, "price_dollars": "0.39", "delta_fp": qty,
                    "side": "yes", "ts_ms": ts_ms}}


class PacedWS(FakeWS):
    """A FakeWS whose frames may include {"wait": seconds}, a pause before the next frame."""

    async def recv(self) -> str:
        """Waits out any pauses, then returns the next frame as FakeWS does."""
        while self.frames and '"wait"' in self.frames[0]:
            await asyncio.sleep(json.loads(self.frames.pop(0))["wait"])
        return await super().recv()


def redundant(monkeypatch, sessions: list[list[dict]], copies: int):
    """Returns the redundant Kalshi stream over fake sockets (in connect order) and the client."""
    connects: list[int] = []

    def connect(*_a, **_k):
        connects.append(1)
        return PacedWS(sessions[len(connects) - 1])

    monkeypatch.setattr(kalshi_client.websockets, "connect", connect)
    monkeypatch.setattr(kalshi_client, "backoff_delay", lambda *a, **k: 0)
    client = kalshi_client.KalshiClient(Settings(_env_file=None, kalshi_ws_stagger_s=0))
    client.signer = SimpleNamespace(headers=lambda *a: {})
    return client._stream_redundant([ETH_K], copies), client


def test_kalshi_redundant_stream_yields_only_the_freshest_connections_book(monkeypatch):
    """A connection's delta is yielded only when it moves the market past what the followed
    connection has; the same delta arriving later on another connection is not."""
    books, client = redundant(monkeypatch, [
        [SNAPSHOT, delta(2, 100)],
        [SNAPSHOT, delta(2, 100), delta(3, 200, "7")],
    ], 2)

    async def run():
        got = [await asyncio.wait_for(anext(books), 5) for _ in range(3)]
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(books), 0.1)
        await books.aclose()
        return got

    got = asyncio.run(run())
    assert got[0] is got[1] and got[2] is not got[0]  # conn 0's snapshot and delta, then conn 1
    assert got[2].best_bid() is not None and client.ws_first == [2, 1]


def test_kalshi_redundant_stream_switches_when_the_followed_connection_drops(monkeypatch):
    """When the connection being followed loses its feed, the stream should yield another
    connection's synced book at once, so the consumer never holds an unsynced one."""
    books, _ = redundant(monkeypatch, [
        [SNAPSHOT, delta(2, 100), {"wait": 0.05}, OVERFLOW],  # conn 0, dropping after 50 ms
        [SNAPSHOT, delta(2, 90)],  # conn 1, synced but behind
        [{"wait": 3600}],  # conn 0's reconnect, which never comes back
    ], 2)

    async def run():
        first = await asyncio.wait_for(anext(books), 5)
        assert await asyncio.wait_for(anext(books), 5) is first  # conn 0's delta
        switched = await asyncio.wait_for(anext(books), 5)
        await books.aclose()
        return first, switched

    first, switched = asyncio.run(run())
    assert switched is not first and switched.synced and not first.synced
