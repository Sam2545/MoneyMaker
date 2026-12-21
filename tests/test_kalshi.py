import base64
from decimal import Decimal as D

import httpx
import pytest
import respx
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from moneymaker.config import Settings
from moneymaker.models import MarketStatus, Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.venues.kalshi.auth import KalshiSigner
from moneymaker.venues.kalshi.client import KalshiClient, apply_ws_delta, load_bids, parse_market

MARKET = {
    "ticker": "KXFED-26DEC-T3.75",
    "event_ticker": "KXFED-26DEC",
    "market_type": "binary",
    "title": "Fed funds rate above 3.75%?",
    "yes_sub_title": "Above 3.75%",
    "status": "active",
    "close_time": "2026-12-10T19:00:00Z",
    "latest_expiration_time": "2026-12-17T19:00:00Z",
    "rules_primary": "If the upper bound is above 3.75% ... resolves to Yes.",
    "rules_secondary": "Source: FOMC statement.",
    "price_ranges": [{"start": "0.0000", "end": "1.0000", "step": "0.0100"}],
}


def test_parse_market():
    """When given a Kalshi payload, it should normalize ids, title, status, tick, and rules."""
    m = parse_market(MARKET)
    assert m.venue is Venue.KALSHI
    assert m.event_id == "KXFED-26DEC"
    assert m.title == "Fed funds rate above 3.75%?: Above 3.75%"
    assert m.status is MarketStatus.OPEN
    assert m.tick_size == D("0.01")
    assert "FOMC" in m.rules
    assert m.expiration_time.day == 17


def test_load_bids_inverts_no_side():
    """When loading bid-only ladders, it should turn NO bids into YES asks at 1 - price."""
    book = OrderBook(Venue.KALSHI, "T")
    load_bids(
        book,
        yes=[["0.0100", "200.00"], ["0.4200", "13.00"]],
        no=[["0.0100", "100.00"], ["0.5600", "17.00"]],
    )
    assert book.best_bid() == (D("0.4200"), D("13.00"))
    assert book.best_ask() == (D("0.4400"), D("17.00"))
    assert book.walk(Side.NO, D(13)).avg_price == D("0.5800")
    assert book.synced


def test_ws_delta_routes_sides():
    """When a delta arrives, it should apply YES deltas to bids and NO deltas to inverted asks."""
    book = OrderBook(Venue.KALSHI, "T")
    load_bids(book, yes=[["0.4200", "13.00"]], no=[["0.5600", "17.00"]])
    apply_ws_delta(book, {"price_dollars": "0.4200", "delta_fp": "-13.00", "side": "yes"})
    assert book.best_bid() is None
    apply_ws_delta(book, {"price_dollars": "0.5700", "delta_fp": "5.00", "side": "no",
                          "ts_ms": 1669149841000})
    assert book.best_ask() == (D("0.4300"), D("5.00"))


@pytest.mark.parametrize("kind", ["rsa", "ed25519"])
def test_signer_signs_path_without_query(kind):
    """When signing with RSA or Ed25519, it should sign the path without the query string."""
    key = rsa.generate_private_key(65537, 2048) if kind == "rsa" else Ed25519PrivateKey.generate()
    h = KalshiSigner("kid", key).headers("get", "/trade-api/v2/markets?limit=5", 1703123456789)
    sig = base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"])
    msg = b"1703123456789GET/trade-api/v2/markets"
    if kind == "rsa":
        key.public_key().verify(
            sig, msg,
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )
    else:
        key.public_key().verify(sig, msg)
    assert h["KALSHI-ACCESS-KEY"] == "kid"


@respx.mock
async def test_list_markets_follows_cursor_and_filters_non_binary():
    """When the API pages with a cursor, it should fetch every page and drop non-binary markets."""
    settings = Settings(_env_file=None)
    base = settings.kalshi_rest_url
    route = respx.get(f"{base}/markets")
    route.side_effect = [
        httpx.Response(200, json={"markets": [MARKET, {**MARKET, "ticker": "X",
                                                       "market_type": "scalar"}], "cursor": "c1"}),
        httpx.Response(200, json={"markets": [{**MARKET, "ticker": "Y"}], "cursor": ""}),
    ]
    respx.get(f"{base}/markets/Y/orderbook").mock(return_value=httpx.Response(
        200, json={"orderbook_fp": {"yes_dollars": [["0.30", "5.00"]], "no_dollars": []}}))
    client = KalshiClient(settings)
    markets = await client.list_markets()
    assert [m.venue_market_id for m in markets] == ["KXFED-26DEC-T3.75", "Y"]
    assert route.calls[1].request.url.params["cursor"] == "c1"
    book = await client.get_orderbook("Y")
    assert book.best_bid() == (D("0.30"), D("5.00"))
    assert book.best_ask() is None
    await client.aclose()


def signed_client() -> tuple[KalshiClient, str]:
    """Returns a client with a throwaway Ed25519 signer and its REST base URL."""
    settings = Settings(_env_file=None)
    client = KalshiClient(settings)
    client.signer = KalshiSigner("kid", Ed25519PrivateKey.generate())
    return client, settings.kalshi_rest_url


ORDER = {
    "order_id": "o1", "user_id": "u", "client_order_id": "c1", "ticker": "KXBTC-T1",
    "outcome_side": "no", "book_side": "ask", "type": "limit", "status": "resting",
    "yes_price_dollars": "0.5600", "no_price_dollars": "0.4400", "fill_count_fp": "2.00",
    "remaining_count_fp": "8.00", "initial_count_fp": "10.00",
    "taker_fill_cost_dollars": "0.88", "maker_fill_cost_dollars": "0",
    "taker_fees_dollars": "0.04", "maker_fees_dollars": "0.00",
    "created_time": "2026-11-30T12:00:00Z",
}


@respx.mock
async def test_balance_converts_cents_to_dollars_and_signs_request():
    """When reading the balance, it should convert cents to dollars and send signed headers."""
    client, base = signed_client()
    route = respx.get(f"{base}/portfolio/balance").mock(return_value=httpx.Response(
        200, json={"balance": 12345, "portfolio_value": 20000, "updated_ts": 1796040000}))
    bal = await client.get_balance()
    assert (bal.spendable, bal.portfolio_value) == (D("123.45"), D("200"))
    assert bal.venue is Venue.KALSHI and bal.updated_at.year == 2026
    assert "KALSHI-ACCESS-SIGNATURE" in route.calls[0].request.headers
    await client.aclose()


@respx.mock
async def test_positions_page_and_keep_signed_counts():
    """When positions span pages, it should follow the cursor and keep NO as negative."""
    client, base = signed_client()
    pos = {"ticker": "A", "exchange_index": 0, "total_traded_dollars": "5", "position_fp": "-3.00",
           "market_exposure_dollars": "1.32", "realized_pnl_dollars": "0",
           "fees_paid_dollars": "0.05", "last_updated_ts": "2026-11-30T12:00:00Z",
           "netting_enabled": False}
    route = respx.get(f"{base}/portfolio/positions")
    route.side_effect = [
        httpx.Response(200, json={"market_positions": [pos], "event_positions": [],
                                  "cursor": "n"}),
        httpx.Response(200, json={"market_positions": [{**pos, "ticker": "B",
                                                        "position_fp": "4.00"}],
                                  "event_positions": [], "cursor": ""}),
    ]
    a, b = await client.list_positions()
    assert (a.market_id, a.contracts, a.side) == ("A", D("-3.00"), Side.NO)
    assert (b.contracts, b.side) == (D("4.00"), Side.YES)
    assert route.calls[0].request.url.params["settlement_status"] == "unsettled"
    assert route.calls[1].request.url.params["cursor"] == "n"
    await client.aclose()


@respx.mock
async def test_orders_report_side_price_and_reserved_cash():
    """When reading a resting NO order, it should price it in NO terms and reserve its remainder."""
    client, base = signed_client()
    respx.get(f"{base}/portfolio/orders").mock(
        return_value=httpx.Response(200, json={"orders": [ORDER], "cursor": ""}))
    respx.get(f"{base}/portfolio/orders/o1").mock(
        return_value=httpx.Response(200, json={"order": {**ORDER, "status": "executed"}}))
    [o] = await client.list_orders()
    assert (o.side, o.yes_price, o.price) == (Side.NO, D("0.5600"), D("0.4400"))
    assert (o.filled, o.remaining, o.fees, o.reserved) == (D("2"), D("8"), D("0.04"),
                                                          D("3.52"))
    assert (await client.get_order("o1")).reserved == 0
    await client.aclose()


@respx.mock
async def test_fills_and_settlements_parse_fees_and_payout():
    """When reading fills and settlements, it should parse fees and convert revenue cents."""
    client, base = signed_client()
    respx.get(f"{base}/portfolio/fills").mock(return_value=httpx.Response(200, json={
        "fills": [{"fill_id": "f1", "trade_id": "f1", "order_id": "o1", "ticker": "A",
                   "market_ticker": "A", "outcome_side": "yes", "book_side": "bid",
                   "count_fp": "5.00", "yes_price_dollars": "0.4500",
                   "no_price_dollars": "0.5500", "is_taker": True, "fee_cost": "0.0900",
                   "exchange_index": 0}], "cursor": ""}))
    respx.get(f"{base}/portfolio/settlements").mock(return_value=httpx.Response(200, json={
        "settlements": [{"ticker": "A", "event_ticker": "E", "exchange_index": 0,
                         "market_result": "yes", "yes_count_fp": "5.00",
                         "yes_total_cost_dollars": "2.25", "no_count_fp": "0.00",
                         "no_total_cost_dollars": "0", "revenue": 500,
                         "settled_time": "2026-11-30T12:15:00Z", "fee_cost": "0.0900"}]}))
    [f] = await client.list_fills()
    assert (f.contracts, f.price, f.is_taker, f.fee) == (D("5"), D("0.45"), True, D("0.09"))
    [st] = await client.list_settlements()
    assert (st.result, st.payout, st.yes_contracts) == ("yes", D("5"), D("5"))
    await client.aclose()


async def test_portfolio_reads_need_keys():
    """When no Kalshi keys are configured, portfolio reads should fail before any request."""
    client = KalshiClient(Settings(_env_file=None))
    client.signer = None
    with pytest.raises(RuntimeError):
        await client.get_balance()
    await client.aclose()


def test_shard_balances_and_market_exchange_index():
    """Balance breakdowns should map shards to dollars and markets should keep their shard."""
    from moneymaker.venues.kalshi.client import shard_balances

    raw = {"balance": 993, "balance_breakdown": [
        {"exchange_index": 0, "balance": "9.9316"}, {"exchange_index": 2, "balance": "0.0000"}]}
    assert shard_balances(raw) == {0: D("9.9316"), 2: D("0")}
    assert parse_market({**MARKET, "exchange_index": 2}).exchange_index == 2
    assert parse_market(MARKET).exchange_index is None


@respx.mock
async def test_balance_can_be_read_for_one_shard():
    """Asking for one shard's balance should send exchange_index."""
    client, base = signed_client()
    route = respx.get(f"{base}/portfolio/balance").mock(
        return_value=httpx.Response(200, json={"balance": 0}))
    await client.get_balance(exchange_index=2)
    assert route.calls[0].request.url.params["exchange_index"] == "2"
    await client.aclose()


@respx.mock
async def test_list_series_asks_kalshi_for_one_category():
    """With a category, list_series should pass it to Kalshi instead of listing every series."""
    client = KalshiClient(Settings(_env_file=None))
    route = respx.get(url__regex=r".*/series.*").mock(
        return_value=httpx.Response(200, json={"series": [{"ticker": "KXBTC15M"}]}))
    got = await client.list_series(category="Crypto")
    await client.aclose()
    assert got == [{"ticker": "KXBTC15M"}]
    assert route.calls.last.request.url.params["category"] == "Crypto"
