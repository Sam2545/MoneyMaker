import base64
from datetime import UTC, datetime
from decimal import Decimal as D

import httpx
import pytest
import respx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat

from moneymaker.config import Settings
from moneymaker.models import Side, Venue
from moneymaker.orders import (
    Action,
    OrderNotSent,
    OrderRejected,
    OrderRequest,
    OrderUnknown,
    TimeInForce,
    ack_status,
)
from moneymaker.venues.kalshi import client as kalshi
from moneymaker.venues.kalshi.auth import KalshiSigner
from moneymaker.venues.polymarket_us import client as pm
from moneymaker.venues.polymarket_us.auth import PolymarketUSSigner

K, P = Venue.KALSHI, Venue.POLYMARKET_US
IOC, GTC = TimeInForce.IOC, TimeInForce.GTC
PM_API = "https://api.polymarket.us"


def req(venue, side, action=Action.BUY, price="0.40", tif=IOC, n="3"):
    """Returns an order request with a fixed client order id."""
    return OrderRequest(venue, "M", side, action, D(n), D(price), tif, client_order_id="c1")


def kalshi_client(live=True) -> kalshi.KalshiClient:
    """Returns a Kalshi client with a throwaway signer and live trading set as given."""
    c = kalshi.KalshiClient(Settings(_env_file=None, live_trading=live))
    c.signer = KalshiSigner("kid", Ed25519PrivateKey.generate())
    return c


def pm_client(live=True, verified=False) -> pm.PolymarketUSClient:
    """Returns a PM client with a throwaway signer and the given trading flags."""
    c = pm.PolymarketUSClient(Settings(_env_file=None, live_trading=live,
                                       pm_short_price_verified=verified))
    seed = Ed25519PrivateKey.generate().private_bytes(Encoding.Raw, PrivateFormat.Raw,
                                                      NoEncryption())
    c.signer = PolymarketUSSigner("kid", base64.b64encode(seed).decode())
    return c


@pytest.mark.parametrize(("side", "action", "book_side", "price"), [
    (Side.YES, Action.BUY, "bid", "0.4000"),
    (Side.NO, Action.BUY, "ask", "0.6000"),
    (Side.YES, Action.SELL, "ask", "0.4000"),
    (Side.NO, Action.SELL, "bid", "0.6000"),
])
def test_kalshi_body_is_in_yes_terms(side, action, book_side, price):
    """Each side and action should map to Kalshi's YES-terms book side and price."""
    body = kalshi.order_body(req(K, side, action))
    assert (body["side"], body["price"], body["count"]) == (book_side, price, "3.00")
    assert body["reduce_only"] is True if action is Action.SELL else "reduce_only" not in body


@pytest.mark.parametrize(("side", "action", "intent", "price"), [
    (Side.YES, Action.BUY, "ORDER_INTENT_BUY_LONG", "0.4000"),
    (Side.NO, Action.BUY, "ORDER_INTENT_BUY_SHORT", "0.6000"),
    (Side.NO, Action.SELL, "ORDER_INTENT_SELL_SHORT", "0.6000"),
])
def test_pm_body_sends_yes_terms_and_blocks_for_ioc(side, action, intent, price):
    """PM bodies should send the YES price and block at most 4 s for IOC executions."""
    body = pm.order_body(req(P, side, action))
    assert (body["intent"], body["price"]["value"]) == (intent, price)
    assert (body["synchronousExecution"], body["maxBlockTime"]) == (True, "4")
    assert "synchronousExecution" not in pm.order_body(req(P, side, action, tif=GTC))


def test_ioc_status_counts_requested_size_not_remaining():
    """An IOC that filled part of its size should be partial even though nothing remains."""
    assert ack_status(IOC, D(3), D(1), D(0)) == "partial"
    assert ack_status(IOC, D(3), D(3), D(0)) == "filled"
    assert ack_status(IOC, D(3), D(0), D(0)) == "canceled"
    assert ack_status(GTC, D(3), D(1), D(2)) == "resting"


def test_request_validates_size_and_price():
    """Orders with no size or a price outside (0, 1) should be refused at construction."""
    with pytest.raises(ValueError):
        req(K, Side.YES, n="0")
    with pytest.raises(ValueError):
        req(K, Side.YES, price="1")


async def test_orders_are_refused_while_live_trading_is_off():
    """With LIVE_TRADING off, no order should be sent on either venue."""
    for client, venue in ((kalshi_client(live=False), K), (pm_client(live=False), P)):
        with pytest.raises(OrderNotSent, match="LIVE_TRADING"):
            await client.place_order(req(venue, Side.YES))
        await client.aclose()


async def test_pm_no_side_needs_the_short_price_check():
    """A PM NO order should be refused until the short-price convention is verified."""
    client = pm_client()
    with pytest.raises(OrderNotSent, match="PM_SHORT_PRICE_VERIFIED"):
        await client.place_order(req(P, Side.NO))
    await client.aclose()


@respx.mock
async def test_kalshi_ioc_ack_reports_own_side_price_and_total_fee():
    """A NO buy that partly fills should report the NO price and fee for filled contracts."""
    client = kalshi_client()
    base = client.settings.kalshi_rest_url
    route = respx.post(f"{base}/portfolio/events/orders").mock(return_value=httpx.Response(
        201, json={"order_id": "o1", "client_order_id": "c1", "fill_count": "2.00",
                   "remaining_count": "0.00", "average_fill_price": "0.6100",
                   "average_fee_paid": "0.0170", "ts_ms": 1796040000000}))
    ack = await client.place_order(req(K, Side.NO))
    assert (ack.status, ack.filled, ack.avg_price, ack.fee) == ("partial", D(2), D("0.39"),
                                                              D("0.034"))
    assert "KALSHI-ACCESS-SIGNATURE" in route.calls[0].request.headers
    await client.aclose()


@respx.mock
async def test_kalshi_write_failures_are_classified_and_never_retried():
    """A 4xx should be a rejection, 5xx and timeouts unknown, each from a single attempt."""
    client = kalshi_client()
    route = respx.post(f"{client.settings.kalshi_rest_url}/portfolio/events/orders")
    route.side_effect = [httpx.Response(400, json={"error": "bad"}),
                         httpx.Response(503), httpx.ReadTimeout("slow"),
                         httpx.ConnectError("down")]
    with pytest.raises(OrderRejected):
        await client.place_order(req(K, Side.YES))
    with pytest.raises(OrderUnknown):
        await client.place_order(req(K, Side.YES))
    with pytest.raises(OrderUnknown):
        await client.place_order(req(K, Side.YES))
    with pytest.raises(OrderNotSent):
        await client.place_order(req(K, Side.YES))
    assert route.call_count == 4
    await client.aclose()


@respx.mock
async def test_kalshi_cancel_returns_contracts_canceled():
    """Canceling should DELETE the order with its market ticker and return reduced_by."""
    client = kalshi_client()
    route = respx.delete(f"{client.settings.kalshi_rest_url}/portfolio/events/orders/o1").mock(
        return_value=httpx.Response(200, json={"order_id": "o1", "reduced_by": "3.00",
                                               "ts_ms": 1}))
    assert await client.cancel_order("o1", "M") == D(3)
    assert route.calls[0].request.url.params["market_ticker"] == "M"
    await client.aclose()


def pm_exec(kind, shares="0", px="0.60", fee="0", reason=None):
    """Returns a PM execution report."""
    e = {"type": kind, "lastShares": shares, "lastPx": {"value": px, "currency": "USD"},
         "commissionNotionalCollected": {"value": fee, "currency": "USD"},
         "transactTime": "2026-12-01T12:00:00Z"}
    if reason:
        e["orderRejectReason"] = reason
    return e


@respx.mock
async def test_pm_ioc_ack_from_executions():
    """A verified NO buy should report fills, NO-terms average price and summed fees."""
    client = pm_client(verified=True)
    respx.post(f"{PM_API}/v2/orders").mock(return_value=httpx.Response(200, json={
        "id": "p1", "executions": [pm_exec("EXECUTION_TYPE_PARTIAL_FILL", "1", "0.60", "0.02"),
                                   pm_exec("EXECUTION_TYPE_FILL", "2", "0.62", "0.05")]}))
    ack = await client.place_order(req(P, Side.NO))
    assert (ack.order_id, ack.status, ack.filled, ack.fee) == ("p1", "filled", D(3), D("0.07"))
    assert ack.avg_price == 1 - (D("0.60") + 2 * D("0.62")) / 3
    # The order's send and reply times are kept for the private websocket's measuring thread.
    [(order_id, slug, sent, replied)] = client.order_times
    assert (order_id, slug) == ("p1", ack.raw.get("marketSlug") or slug) and sent <= replied
    await client.aclose()


@respx.mock
async def test_pm_rejection_and_missing_terminal_execution():
    """A rejected execution should raise OrderRejected; no terminal one, OrderUnknown."""
    client = pm_client()
    route = respx.post(f"{PM_API}/v2/orders")
    route.side_effect = [
        httpx.Response(200, json={"id": "p1", "executions": [
            pm_exec("EXECUTION_TYPE_REJECTED", reason="ORD_REJECT_REASON_EXCHANGE_OPTION")]}),
        httpx.Response(200, json={"id": "p2", "executions": [pm_exec("EXECUTION_TYPE_NEW")]}),
    ]
    with pytest.raises(OrderRejected):
        await client.place_order(req(P, Side.YES))
    with pytest.raises(OrderUnknown) as unknown:
        await client.place_order(req(P, Side.YES))
    assert unknown.value.order_id == "p2"
    await client.aclose()


@respx.mock
async def test_pm_gtc_is_accepted_and_cancel_posts_slug():
    """A resting PM order should be accepted, and cancel should post its market slug."""
    client = pm_client()
    respx.post(f"{PM_API}/v2/orders").mock(return_value=httpx.Response(200, json={"id": "p9"}))
    cancel = respx.post(f"{PM_API}/v1/order/p9/cancel").mock(
        return_value=httpx.Response(200, json={}))
    ack = await client.place_order(req(P, Side.YES, tif=GTC))
    assert (ack.order_id, ack.status) == ("p9", "accepted")
    await client.cancel_order("p9", "M")
    assert b'"marketSlug":"M"' in cancel.calls[0].request.content.replace(b" ", b"")
    await client.aclose()


@respx.mock
async def test_cancels_work_even_with_live_trading_off():
    """The kill switch must be able to cancel orders while LIVE_TRADING is off."""
    k = kalshi_client(live=False)
    respx.delete(f"{k.settings.kalshi_rest_url}/portfolio/events/orders/o1").mock(
        return_value=httpx.Response(200, json={"order_id": "o1", "reduced_by": "1.00",
                                               "ts_ms": 1}))
    assert await k.cancel_order("o1", "M") == D(1)
    p = pm_client(live=False)
    respx.post(f"{PM_API}/v1/order/p1/cancel").mock(return_value=httpx.Response(200, json={}))
    await p.cancel_order("p1", "M")
    await k.aclose()
    await p.aclose()


def test_pm_v2_body_quotes_the_yes_book():
    """Buying YES or selling NO should be a BID, selling YES or buying NO an ASK, all at the
    YES price, with plain decimal strings."""
    from moneymaker.orders import Action, OrderRequest, TimeInForce

    def body(side, action, price, n="5"):
        return pm.order_body_v2(OrderRequest(P, "m", side, action, D(n), D(price),
                                             TimeInForce.IOC))

    assert body(Side.YES, Action.BUY, "0.4600") == {
        "marketSlug": "m", "side": "BID", "price": {"value": "0.46", "currency": "USD"},
        "quantity": "5", "time_in_force": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL"}
    no_buy = body(Side.NO, Action.BUY, "0.7200", "10")
    assert (no_buy["side"], no_buy["price"]["value"], no_buy["quantity"]) == ("ASK", "0.28", "10")
    assert body(Side.YES, Action.SELL, "0.50")["side"] == "ASK"
    no_sell = body(Side.NO, Action.SELL, "0.65", "2.5")
    assert (no_sell["side"], no_sell["price"]["value"], no_sell["quantity"]) == ("BID", "0.35",
                                                                                 "2.5")


def test_pm_order_api_setting_and_price_probe_choose_the_endpoint():
    from moneymaker.orders import Action, OrderRequest, TimeInForce

    r = OrderRequest(P, "m", Side.YES, Action.BUY, D(1), D("0.40"), TimeInForce.IOC)
    assert pm_client().order_request(r)[0] == "/v2/orders"
    assert pm_client().order_request(r, price_value=D("0.4"))[0] == "/v1/orders"
    c = pm.PolymarketUSClient(Settings(_env_file=None, pm_order_api="v1"))
    path, body = c.order_request(r)
    assert path == "/v1/orders" and body["intent"] == "ORDER_INTENT_BUY_LONG"


@respx.mock
async def test_pm_v2_gtc_reply_and_ms_timestamps():
    """A resting v2 order replies with a NEW execution and millisecond times."""
    client = pm_client()
    respx.post(f"{PM_API}/v2/orders").mock(return_value=httpx.Response(200, json={
        "id": "p9", "pending": False, "executions": [{
            "type": "EXECUTION_TYPE_NEW", "lastShares": "0.0000",
            "lastPx": {"value": "0.0000", "currency": "USD"},
            "commissionNotionalCollected": {"value": "0.0000", "currency": "USD"},
            "transact_time_ms": "1797927498101"}]}))
    from moneymaker.orders import Action, OrderRequest, TimeInForce

    ack = await client.place_order(OrderRequest(P, "m", Side.YES, Action.BUY, D(1), D("0.01"),
                                                TimeInForce.GTC))
    assert ack.order_id == "p9" and ack.filled == 0 and ack.remaining == 1
    assert ack.exchange_ts == datetime.fromtimestamp(1797927498.101, UTC)
    await client.aclose()


@respx.mock
async def test_pm_v2_pending_reply_is_unknown():
    """pending: the exchange has the order but its outcome was not read: reconcile by id."""
    client = pm_client()
    respx.post(f"{PM_API}/v2/orders").mock(return_value=httpx.Response(
        200, json={"id": "p8", "executions": [], "pending": True}))
    with pytest.raises(OrderUnknown) as unknown:
        await client.place_order(req(P, Side.YES))
    assert unknown.value.order_id == "p8"
    await client.aclose()
