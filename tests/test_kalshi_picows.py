"""The picows Kalshi book stream, over a fake picows module: following the freshest
connection, switching when it drops, fragmented frames and silence."""
import asyncio
import enum
import json
import sys
import types
from types import SimpleNamespace

import pytest
from test_feed_guard import OVERFLOW, SNAPSHOT, delta
from test_monitor import ETH_K

from moneymaker.config import Settings
from moneymaker.venues.kalshi import client as kalshi_client


class MsgType(enum.IntEnum):
    """picows.WSMsgType's values used here."""

    CONTINUATION = 0
    TEXT = 1
    CLOSE = 8


class Frame:
    """A received frame."""

    def __init__(self, payload: bytes, kind: MsgType = MsgType.TEXT, fin: bool = True) -> None:
        """Stores the payload, type and fin bit."""
        self.payload, self.msg_type, self.fin = payload, kind, fin

    def get_payload_as_memoryview(self) -> memoryview:
        """Returns the payload as a memoryview, as picows does."""
        return memoryview(self.payload)

    def get_payload_as_bytes(self) -> bytes:
        """Returns the payload as bytes."""
        return self.payload

    def get_close_code(self) -> int:
        """Returns a normal close code."""
        return 1000


class Transport:
    """A connection: records what was sent and whether it was disconnected."""

    def __init__(self) -> None:
        """Starts connected."""
        self.is_disconnected = False
        self.sent: list[bytes] = []

    def send(self, _kind, data: bytes) -> None:
        """Records a sent message."""
        self.sent.append(data)

    def disconnect(self) -> None:
        """Marks the connection closed."""
        self.is_disconnected = True


def fake_picows(monkeypatch, sessions: list[list]) -> list[Transport]:
    """Installs a fake picows whose ws_connect plays sessions in connect order: each item a
    frame dict, a Frame, or ("wait", seconds). Returns the transports made."""
    transports: list[Transport] = []

    async def ws_connect(factory, _url, **_kw):
        frames = sessions[len(transports)]
        transport = Transport()
        transports.append(transport)
        listener = factory()

        async def play():
            for item in frames:
                if transport.is_disconnected:
                    return
                if isinstance(item, tuple):
                    await asyncio.sleep(item[1])
                    continue
                frame = item if isinstance(item, Frame) else Frame(json.dumps(item).encode())
                listener.on_ws_frame(transport, frame)
                await asyncio.sleep(0)
        asyncio.get_running_loop().create_task(play())
        return transport, listener

    mod = types.ModuleType("picows")
    mod.WSListener = object
    mod.WSMsgType = MsgType
    mod.ws_connect = ws_connect
    monkeypatch.setitem(sys.modules, "picows", mod)
    monkeypatch.setattr(kalshi_client, "backoff_delay", lambda *a, **k: 0)
    return transports


def picows_stream(monkeypatch, sessions, copies: int, **settings):
    """Returns the picows stream over the fake, its client and the transports."""
    transports = fake_picows(monkeypatch, sessions)
    client = kalshi_client.KalshiClient(Settings(
        _env_file=None, kalshi_ws_stagger_s=0, kalshi_ws_client="picows",
        kalshi_ws_connections=copies, **settings))
    client.signer = SimpleNamespace(headers=lambda *a: {})
    return client.stream_orderbooks([ETH_K]), client, transports


def test_picows_stream_follows_the_freshest_connection(monkeypatch):
    """Only a book that moved past the followed connection is yielded, and each connection
    subscribed to the markets."""
    books, client, transports = picows_stream(monkeypatch, [
        [SNAPSHOT, delta(2, 100)],
        [("wait", 0.02), SNAPSHOT, delta(2, 100), delta(3, 200, "7")],
    ], 2)

    async def run():
        got = [await asyncio.wait_for(anext(books), 5) for _ in range(3)]
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(books), 0.1)
        await books.aclose()
        return got

    got = asyncio.run(run())
    assert got[0] is got[1] and got[2] is not got[0] and client.ws_first == [2, 1]
    assert [json.loads(t.sent[0])["params"]["market_tickers"] for t in transports] == [
        [ETH_K], [ETH_K]]


def test_picows_stream_switches_when_the_followed_connection_drops(monkeypatch):
    """A subscription error on the followed connection hands out the other synced book."""
    books, _, _ = picows_stream(monkeypatch, [
        [SNAPSHOT, delta(2, 100), ("wait", 0.05), OVERFLOW],
        [SNAPSHOT, delta(2, 90)],
        [("wait", 3600)],
    ], 2)

    async def run():
        first = await asyncio.wait_for(anext(books), 5)
        assert await asyncio.wait_for(anext(books), 5) is first
        switched = await asyncio.wait_for(anext(books), 5)
        await books.aclose()
        return first, switched

    first, switched = asyncio.run(run())
    assert switched is not first and switched.synced and not first.synced


def test_picows_stream_joins_fragmented_frames(monkeypatch):
    """A message split over a text frame and a continuation should be decoded whole."""
    raw = json.dumps(SNAPSHOT).encode()
    books, _, _ = picows_stream(monkeypatch, [[
        Frame(raw[:20], MsgType.TEXT, fin=False), Frame(raw[20:], MsgType.CONTINUATION),
        delta(2, 100)]], 1)

    async def run():
        snap = await asyncio.wait_for(anext(books), 5)
        assert snap.synced
        await asyncio.wait_for(anext(books), 5)
        await books.aclose()
        return snap

    assert asyncio.run(run()).best_bid() is not None


def test_picows_stream_reconnects_after_silence(monkeypatch):
    """A connection silent past kalshi_ws_silence_s is dropped and reconnected, and its new
    snapshot syncs the book again."""
    books, _, transports = picows_stream(
        monkeypatch, [[SNAPSHOT], [SNAPSHOT]], 1, kalshi_ws_silence_s=0.5)

    async def run():
        first = await asyncio.wait_for(anext(books), 5)
        again = await asyncio.wait_for(anext(books), 5)
        await books.aclose()
        return first, again

    first, again = asyncio.run(run())
    assert again is first and again.synced and len(transports) == 2
    assert transports[0].is_disconnected
