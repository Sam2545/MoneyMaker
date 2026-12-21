import asyncio

import httpx
import respx
from test_kalshi import signed_client
from test_polymarket_us import API, pm_signed_client

from moneymaker.ratelimit import TokenBucket
from moneymaker.venues.keepalive import (
    CONNECT_EVENT,
    KeepAlive,
    watch_connects,
)


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def keepalive(read, idle_s=30.0):
    clock = Clock()
    return KeepAlive("test", read, idle_s, tick_s=0.01, clock=clock), clock


async def test_fires_only_after_the_idle_threshold():
    calls = []

    async def read():
        calls.append(1)

    ka, clock = keepalive(read)
    clock.now += 29.9
    assert await ka.tick() is False and calls == []
    clock.now += 0.2
    assert await ka.tick() is True and calls == [1]
    clock.now += 5
    assert await ka.tick() is False and calls == [1]


async def test_recent_activity_skips_the_read():
    calls = []

    async def read():
        calls.append(1)

    ka, clock = keepalive(read)
    clock.now += 25
    await ka._on_response(httpx.Response(200))
    clock.now += 25
    assert await ka.tick() is False and calls == []
    clock.now += 6
    assert await ka.tick() is True and calls == [1]


async def test_a_failing_read_is_logged_and_retried_next_tick():
    calls = []

    async def read():
        calls.append(1)
        if len(calls) == 1:
            raise httpx.ConnectError("down")

    ka, clock = keepalive(read)
    clock.now += 31
    assert await ka.tick() is False and ka.failures == 1
    assert await ka.tick() is True and calls == [1, 1] and ka.sent == 1


async def test_a_skipped_read_does_not_count_as_activity():
    async def read():
        return False

    ka, clock = keepalive(read)
    clock.now += 31
    assert await ka.tick() is False and ka.sent == 0
    assert clock.now - ka.last_activity > 30


async def test_runs_in_the_background_survives_failures_and_stops_cleanly():
    calls = []

    async def read():
        calls.append(1)
        raise RuntimeError("boom")

    ka = KeepAlive("test", read, 0.001, tick_s=0.005)
    ka.start()
    ka.start()
    await asyncio.sleep(0.05)
    assert ka.running and len(calls) >= 2
    await ka.stop()
    assert not ka.running
    n = len(calls)
    await asyncio.sleep(0.02)
    assert len(calls) == n
    await ka.stop()


async def test_zero_idle_disables_it():
    async def read():
        raise AssertionError("must not run")

    ka = KeepAlive("test", read, 0)
    ka.start()
    assert not ka.running


async def test_trace_counts_new_connections_only_for_the_watching_task():
    async def read():
        pass

    ka, _ = keepalive(read)
    req = httpx.Request("GET", "https://example.test/x")
    await ka._on_request(req)
    trace = req.extensions["trace"]
    await trace(CONNECT_EVENT, {})
    with watch_connects() as seen:
        req2 = httpx.Request("GET", "https://example.test/y")
        await ka._on_request(req2)
        await req2.extensions["trace"](CONNECT_EVENT, {})
        await req2.extensions["trace"]("connection.start_tls.started", {})
    assert seen == ["example.test"] and ka.connects == 2


def test_try_acquire_never_waits():
    bucket = TokenBucket(rate=1, capacity=2)
    assert bucket.try_acquire() and bucket.try_acquire()
    assert not bucket.try_acquire()


def test_order_clients_never_expire_idle_connections():
    kalshi, _ = signed_client()
    pm = pm_signed_client()
    for c in (kalshi._http, pm._api, pm._http):
        assert c._transport._pool._keepalive_expiry is None


@respx.mock
async def test_kalshi_keepalive_reads_one_resting_order_signed_and_tracks_activity():
    client, base = signed_client()
    route = respx.get(f"{base}/portfolio/orders").mock(
        return_value=httpx.Response(200, json={"orders": [], "cursor": ""}))
    balance = respx.get(f"{base}/portfolio/balance").mock(
        return_value=httpx.Response(200, json={"balance": 1, "portfolio_value": 1}))
    ka = client.keepalive
    ka.last_activity -= 31
    await client.get_balance()
    assert await ka.tick() is False and not route.called
    ka.last_activity -= 31
    assert await ka.tick() is True
    req = route.calls[0].request
    assert req.url.params["limit"] == "1" and "KALSHI-ACCESS-SIGNATURE" in req.headers
    assert balance.call_count == 1
    await client.aclose()


@respx.mock
async def test_kalshi_keepalive_skips_when_the_limiter_is_empty():
    client, base = signed_client()
    route = respx.get(f"{base}/portfolio/orders").mock(return_value=httpx.Response(200, json={}))
    client._limiter._tokens = 0
    client.keepalive.last_activity -= 31
    assert await client.keepalive.tick() is False and not route.called
    await client.aclose()


@respx.mock
async def test_pm_keepalive_reads_the_balance_on_the_order_host():
    client = pm_signed_client()
    route = respx.get(f"{API}/v1/account/balances").mock(
        return_value=httpx.Response(200, json={}))
    client.keepalive.last_activity -= 31
    assert await client.keepalive.tick() is True
    assert route.calls[0].request.url.host == "api.polymarket.us"
    await client.aclose()


async def test_clients_without_keys_do_not_start_it():
    kalshi, _ = signed_client()
    kalshi.signer = None
    kalshi.start_keepalive()
    assert not kalshi.keepalive.running
    pm = pm_signed_client()
    pm.start_keepalive()
    assert pm.keepalive.running
    await pm.aclose()
    assert not pm.keepalive.running
    await kalshi.aclose()


def test_order_clients_talk_http2_unless_turned_off():
    """Both venues' REST clients should offer HTTP/2, so orders sent together share one
    connection, and HTTP2=false should fall back to HTTP/1.1."""
    from moneymaker.config import Settings
    from moneymaker.venues.kalshi.client import KalshiClient
    from moneymaker.venues.polymarket_us.client import PolymarketUSClient

    def http2(client):
        return client._transport._pool._http2

    for on in (True, False):
        s = Settings(_env_file=None, http2=on)
        k, p = KalshiClient(s), PolymarketUSClient(s)
        assert http2(k._http) is on
        assert http2(p._api) is on and http2(p._http) is on
