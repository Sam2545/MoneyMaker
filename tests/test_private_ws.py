import asyncio
import json
import time
from collections import deque

import websockets

from moneymaker.venues.polymarket_us.private_ws import (
    PrivateOrderWatch,
    compare_line,
    first_times,
)

MS = 1_000_000


def test_compare_finds_the_first_message_and_the_first_fill_for_an_order():
    sent = 1_000 * MS
    messages = [(sent + 5 * MS, '{"heartbeat":{}}'),
                (sent + 12 * MS, '{"orderUpdate":{"id":"o1","state":"NEW"}}'),
                (sent + 20 * MS, '{"orderUpdate":{"id":"o2","type":"FILL"}}'),
                (sent + 25 * MS, '{"orderUpdate":{"id":"o1","type":"FILL"}}')]
    assert first_times("o1", messages) == (sent + 12 * MS, sent + 25 * MS)
    line = compare_line(("o1", "slug", sent, sent + 316 * MS), messages)
    assert line == {"order": "o1", "market": "slug", "reply_ms": 316.0, "ws_first_ms": 12.0,
                    "ws_fill_ms": 25.0, "ws_vs_reply_ms": -291.0}
    none = compare_line(("o3", "slug", sent, sent + 40 * MS), messages)
    assert none["ws_first_ms"] is None and none["ws_vs_reply_ms"] is None


class Client:
    def __init__(self):
        self.order_times = deque(maxlen=200)

        class Signer:
            def headers(self, method, path):
                return {"X-Test": path}
        self.signer = Signer()


def test_each_order_is_reported_once_after_its_reply_has_aged():
    c = Client()
    w = PrivateOrderWatch(c)
    now = time.time_ns()
    c.order_times.append(("o1", "s", now - 10 * 10**9, now - 9 * 10**9))
    c.order_times.append(("o2", "s", now - 2 * 10**9, now - 1 * 10**9))
    w.messages.append((now - 9 * 10**9 - 300 * MS, '{"id":"o1","type":"FILL"}'))
    w.compare(now)
    assert w.reported == {"o1"}
    w.compare(now)
    assert w.reported == {"o1"}


async def test_the_watch_subscribes_and_records_messages_on_its_own_thread():
    """Against a local websocket server: the watch should send the order subscription with
    signed headers and record what arrives, without running on this event loop."""
    got = {}

    async def handler(ws):
        got["headers"] = ws.request.headers.get("X-Test")
        got["sub"] = json.loads(await ws.recv())
        await ws.send('{"orderUpdate":{"id":"o9"}}')
        await asyncio.sleep(1)

    async with websockets.serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        c = Client()
        w = PrivateOrderWatch(c, url=f"ws://127.0.0.1:{port}")
        w.start()
        for _ in range(100):
            if w.messages:
                break
            await asyncio.sleep(0.02)
        w.stop()
    assert got["headers"] == "/v1/ws/private"
    assert got["sub"]["subscribe"]["subscriptionType"] == "SUBSCRIPTION_TYPE_ORDER"
    assert w.messages[0][1] == '{"orderUpdate":{"id":"o9"}}'
    assert w.thread.name == "pm-private-ws"
