import base64
from decimal import Decimal as D

import httpx
import respx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat

from moneymaker.config import Settings
from moneymaker.models import MarketStatus, Side
from moneymaker.orderbook import OrderBook
from moneymaker.venues.polymarket_us.auth import PolymarketUSSigner
from moneymaker.venues.polymarket_us.client import (
    GATEWAY_URL,
    PolymarketUSClient,
    apply_market_data,
    parse_market,
    read_market_data,
)

MARKET = {
    "id": "7974",
    "slug": "tec-mls-winner-2026-11-07-vwh",
    "question": "Major League Soccer Champion",
    "title": "Vancouver Whitecaps FC",
    "description": "Will Vancouver Whitecaps FC win the 2026 MLS Cup?",
    "endDate": "2027-01-01T21:20:09Z",
    "status": "MARKET_STATUS_OPEN",
    "orderPriceMinTickSize": 0.001,
    "feeCoefficient": 0.0695,
}

BOOK = {
    "marketData": {
        "marketSlug": "tec-mls-winner-2026-11-07-vwh",
        "bids": [
            {"px": {"value": "0.1810", "currency": "USD"}, "qty": "1.0000"},
            {"px": {"value": "0.1800", "currency": "USD"}, "qty": "12.0000"},
        ],
        "offers": [{"px": {"value": "0.1820", "currency": "USD"}, "qty": "2.0000"}],
        "transactTime": "2026-11-03T01:49:31.710827791Z",
    }
}


def test_parse_market():
    """When given a Polymarket US payload, it should normalize slug, title, status, and fee."""
    m = parse_market(MARKET)
    assert m.venue_market_id == MARKET["slug"]
    assert m.title == "Major League Soccer Champion: Vancouver Whitecaps FC"
    assert m.status is MarketStatus.OPEN
    assert m.tick_size == D("0.001")
    assert m.fee_coefficient == D("0.0695")
    assert m.close_time.year == 2027


def test_parse_market_uses_named_sides():
    """When marketSides name a player, it should use them as the YES and NO labels."""
    sports = {
        **MARKET,
        "question": "Who will win?",
        "title": "Taylor Fritz vs Carlos Alcaraz",
        "marketSides": [{"description": "Taylor Fritz", "long": True},
                        {"description": "Carlos Alcaraz", "long": False}],
    }
    m = parse_market(sports)
    assert (m.yes_label, m.no_label) == ("Taylor Fritz", "Carlos Alcaraz")
    generic = {**MARKET, "marketSides": [{"description": "Yes", "long": True},
                                         {"description": "No", "long": False}]}
    assert (parse_market(generic).yes_label, parse_market(generic).no_label) == (
        "Vancouver Whitecaps FC", None)


def test_apply_market_data_yes_perspective():
    """When given a book payload, it should map it to YES levels and price NO at 1 - bid."""
    book = OrderBook(parse_market(MARKET).venue, MARKET["slug"])
    apply_market_data(book, BOOK["marketData"])
    assert book.best_bid() == (D("0.1810"), D("1.0000"))
    assert book.best_ask() == (D("0.1820"), D("2.0000"))
    assert book.walk(Side.NO, D(1)).avg_price == D("0.8190")
    assert book.exchange_ts.microsecond == 710827


def test_signer_produces_verifiable_signature():
    """When signing a request, it should emit X-PM headers with a valid Ed25519 signature."""
    key = Ed25519PrivateKey.generate()
    seed = key.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption())
    signer = PolymarketUSSigner("kid", base64.b64encode(seed).decode())
    h = signer.headers("get", "/v1/ws/markets", timestamp_ms=1730000000000)
    assert h["X-PM-Access-Key"] == "kid"
    assert h["X-PM-Timestamp"] == "1730000000000"
    key.public_key().verify(
        base64.b64decode(h["X-PM-Signature"]), b"1730000000000GET/v1/ws/markets"
    )


@respx.mock
async def test_list_markets_paginates_and_get_orderbook():
    """When a page is full, it should request the next offset, and it should parse the REST book."""
    page1 = [{**MARKET, "slug": f"m{i}"} for i in range(100)]
    page2 = [{**MARKET, "slug": "last"}]
    respx.get(f"{GATEWAY_URL}/v1/markets", params={"offset": "0"}).mock(
        return_value=httpx.Response(200, json={"markets": page1})
    )
    respx.get(f"{GATEWAY_URL}/v1/markets", params={"offset": "100"}).mock(
        return_value=httpx.Response(200, json={"markets": page2})
    )
    respx.get(f"{GATEWAY_URL}/v1/markets/last/book").mock(
        return_value=httpx.Response(200, json=BOOK)
    )
    client = PolymarketUSClient(Settings(_env_file=None))
    markets = await client.list_markets()
    assert len(markets) == 101
    book = await client.get_orderbook("last")
    assert book.best_ask() == (D("0.1820"), D("2.0000"))
    await client.aclose()


async def test_snapshot_books_collects_one_book_per_market():
    """When the stream repeats markets, it should return one synced book per wanted market."""
    client = PolymarketUSClient(Settings(_env_file=None))
    client.signer = object()

    async def fake_stream(ids):
        """Yields books for a, a again, then b."""
        for slug in ["a", "a", "b"]:
            book = OrderBook(parse_market(MARKET).venue, slug)
            apply_market_data(book, BOOK["marketData"])
            yield book

    client._stream_ws = fake_stream
    books = await client.snapshot_books(["a", "b"], timeout_s=5)
    await client.aclose()
    assert sorted(books) == ["a", "b"]
    assert books["b"].best_ask() == (D("0.1820"), D("2.0000"))


async def test_stream_shards_markets_across_connections():
    """When more markets than one connection allows are streamed, it should merge shards."""
    client = PolymarketUSClient(Settings(_env_file=None))
    client.signer = object()
    shards = []

    async def fake_stream(ids):
        """Records the shard and yields one book for its first market."""
        shards.append(list(ids))
        book = OrderBook(parse_market(MARKET).venue, ids[0])
        apply_market_data(book, BOOK["marketData"])
        yield book

    client._stream_ws = fake_stream
    ids = [f"m{i:04d}" for i in range(1200)]
    books = await client.snapshot_books(ids, timeout_s=0.5)
    await client.aclose()
    assert [len(s) for s in shards] == [500, 500, 200]
    assert sorted(books) == ["m0000", "m0500", "m1000"]


def pm_signed_client() -> PolymarketUSClient:
    """Returns a client with a throwaway Ed25519 signer."""
    from moneymaker.venues.polymarket_us.client import PolymarketUSClient

    client = PolymarketUSClient(Settings(_env_file=None))
    seed = Ed25519PrivateKey.generate().private_bytes(
        Encoding.Raw, PrivateFormat.Raw, NoEncryption())
    client.signer = PolymarketUSSigner("kid", base64.b64encode(seed).decode())
    return client


API = "https://api.polymarket.us"
AMT = lambda v: {"value": v, "currency": "USD"}  # noqa: E731
BUY_NO_ORDER = {
    "id": "ORD1", "marketSlug": "m1", "side": "ORDER_SIDE_SELL", "type": "ORDER_TYPE_LIMIT",
    "price": AMT("0.555"), "quantity": 26.08, "cumQuantity": 0, "leavesQuantity": 26.08,
    "intent": "ORDER_INTENT_BUY_SHORT", "outcomeSide": "OUTCOME_SIDE_NO",
    "action": "ORDER_ACTION_BUY", "state": "ORDER_STATE_NEW",
    "commissionNotionalTotalCollected": AMT("0"), "createTime": "2026-11-29T19:34:01.0377Z",
}
TRADE = {
    "id": "T1", "marketSlug": "m1", "isAggressor": True, "price": AMT("0.6550"),
    "qtyDecimal": "26.0800", "createTime": "2026-11-29T19:34:01.037731868Z",
    "aggressorExecution": {"lastShares": "26.0800", "lastPx": AMT("0.6550"),
                           "commissionNotionalCollected": AMT("0.6500"),
                           "order": {**BUY_NO_ORDER, "state": "ORDER_STATE_FILLED"}},
    "passiveExecution": {"lastShares": "26.0800", "lastPx": AMT("0.6550"),
                         "commissionNotionalCollected": AMT("-0.0600"),
                         "order": {"id": "OTHER", "side": "ORDER_SIDE_BUY",
                                   "intent": "ORDER_INTENT_UNDEFINED",
                                   "outcomeSide": "OUTCOME_SIDE_UNSPECIFIED"}},
}
RESOLUTION = {
    "marketSlug": "m1", "side": "POSITION_RESOLUTION_SIDE_LONG", "tradeId": "",
    "updateTime": "2026-11-30T00:39:42.951418036Z",
    "beforePosition": {"netPositionDecimal": "-26.0800", "cost": AMT("9.6476"),
                       "baseCost": AMT("8.9976"), "fees": AMT("0.6500"),
                       "realized": AMT("0.0000")},
}


@respx.mock
async def test_pm_balance_uses_buying_power_and_signs_account_api():
    """When reading balances, it should take USD buying power and sign the account API call."""
    client = pm_signed_client()
    route = respx.get(f"{API}/v1/account/balances").mock(return_value=httpx.Response(200, json={
        "balances": [{"currency": "USD", "currentBalance": 10.5, "buyingPower": 7.25,
                      "assetNotional": 3, "openOrders": 3.25,
                      "lastUpdated": "2026-11-30T00:00:00Z"}]}))
    bal = await client.get_balance()
    assert (bal.spendable, bal.portfolio_value) == (D("7.25"), D("3"))
    assert route.calls[0].request.headers["X-PM-Access-Key"] == "kid"
    await client.aclose()


@respx.mock
async def test_pm_positions_follow_cursor_and_drop_flat_markets():
    """When positions span pages, it should follow nextCursor until eof and skip flat ones."""
    client = pm_signed_client()
    route = respx.get(f"{API}/v1/portfolio/positions")
    route.side_effect = [
        httpx.Response(200, json={"positions": {"m1": RESOLUTION["beforePosition"]},
                                  "nextCursor": "n", "eof": False}),
        httpx.Response(200, json={"positions": {"m2": {"netPositionDecimal": "0"}},
                                  "nextCursor": "", "eof": True}),
    ]
    [pos] = await client.list_positions()
    assert (pos.market_id, pos.contracts, pos.side) == ("m1", D("-26.08"), Side.NO)
    assert (pos.exposure, pos.fees_paid) == (D("8.9976"), D("0.65"))
    assert route.calls[1].request.url.params["cursor"] == "n"
    await client.aclose()


@respx.mock
async def test_pm_buy_no_order_is_a_buy_priced_in_yes_terms():
    """When an open order buys NO (a YES sell on PM), it should be a NO buy holding NO cash."""
    client = pm_signed_client()
    respx.get(f"{API}/v1/orders/open").mock(
        return_value=httpx.Response(200, json={"orders": [BUY_NO_ORDER]}))
    [o] = await client.list_orders()
    assert (o.side, o.buy, o.status) == (Side.NO, True, "resting")
    assert (o.yes_price, o.price, o.remaining) == (D("0.555"), D("0.445"), D("26.08"))
    assert o.reserved == D("26.08") * D("0.445")
    await client.aclose()


@respx.mock
async def test_pm_activities_give_own_execution_and_resolution_payout():
    """When reading activity, it should use the account's own execution and pay winners only."""
    client = pm_signed_client()
    route = respx.get(f"{API}/v1/portfolio/activities").mock(return_value=httpx.Response(
        200, json={"activities": [
            {"type": "ACTIVITY_TYPE_POSITION_RESOLUTION", "positionResolution": RESOLUTION},
            {"type": "ACTIVITY_TYPE_TRADE", "trade": TRADE},
        ], "nextCursor": "", "eof": True}))
    [f] = await client.list_fills()
    assert (f.order_id, f.side, f.is_taker) == ("ORD1", Side.NO, True)
    assert (f.contracts, f.yes_price, f.price, f.fee) == (D("26.08"), D("0.655"), D("0.345"),
                                                          D("0.65"))
    [st] = await client.list_settlements()
    assert (st.result, st.no_contracts, st.payout) == ("yes", D("26.08"), D("0"))
    sent = route.calls[0].request.url.params
    assert sent.get_list("types") == ["ACTIVITY_TYPE_TRADE", "ACTIVITY_TYPE_POSITION_RESOLUTION"]
    await client.aclose()


def test_pm_resolution_pays_the_winning_side():
    """When NO wins a resolution of a NO position, it should pay $1 per contract."""
    from moneymaker.venues.polymarket_us.client import parse_resolution

    st = parse_resolution({**RESOLUTION, "side": "POSITION_RESOLUTION_SIDE_SHORT"})
    assert (st.result, st.payout) == ("no", D("26.08"))


def test_pm_passive_trade_uses_passive_execution():
    """When the account was the maker, it should read its passive execution and rebate."""
    from moneymaker.venues.polymarket_us.client import parse_trade

    passive = {**TRADE, "isAggressor": False, "passiveExecution": {
        **TRADE["passiveExecution"], "order": {"id": "MINE", "outcomeSide": "OUTCOME_SIDE_YES"}}}
    f = parse_trade(passive)
    assert (f.order_id, f.side, f.fee, f.is_taker) == ("MINE", Side.YES, D("-0.06"), False)


async def test_pm_account_reads_need_keys_and_allowlist():
    """Without keys it should refuse; with keys it should refuse non-allowlisted paths."""
    import pytest

    from moneymaker.venues.allowlist import ForbiddenEndpoint
    from moneymaker.venues.polymarket_us.client import PolymarketUSClient

    bare = PolymarketUSClient(Settings(_env_file=None))
    bare.signer = None
    with pytest.raises(RuntimeError):
        await bare.get_balance()
    await bare.aclose()
    client = pm_signed_client()
    with pytest.raises(ForbiddenEndpoint):
        await client._signed_get("/v1/aeropay/deposits")
    await client.aclose()


def test_ns_keeps_nanosecond_order():
    """Two transactTimes in the same microsecond should still compare in order."""
    from moneymaker.venues.polymarket_us.client import _ns

    a, b = _ns("2026-12-18T14:00:01.123456789Z"), _ns("2026-12-18T14:00:01.123456790Z")
    assert a is not None and b is not None and b - a == 1
    assert _ns("2026-12-18T14:00:01Z") == _ns("2026-12-18T14:00:01.000000000Z")
    assert _ns(None) is None and _ns("garbage") is None


def scripted_client(stagger_s: float = 0.0, honor_skip: bool = True, connections: int = 2):
    """Returns a client whose _stream_ws reads books and up/down events from one queue per
    connection, and the dict of those queues. honor_skip False decodes every state, as the
    stream did before it skipped known ones; client.decoded counts the states decoded."""
    import asyncio

    client = PolymarketUSClient(Settings(_env_file=None, pm_ws_stagger_s=stagger_s,
                                         pm_ws_connections=connections))
    client.signer = object()
    feeds: dict[int, asyncio.Queue] = {}
    started: dict[int, float] = {}
    connects: dict[int, list[float]] = {}
    client.connects = connects

    async def fake_stream(ids, *, conn=0, on_state=None, skip=None, before_connect=None):
        """Yields one book per scripted (slug, transactTime, ask) and reports up/down; a
        "drop" reconnects as the real stream does, taking a connect slot first."""
        feed = feeds.setdefault(conn, asyncio.Queue())
        if before_connect is not None:
            await before_connect()
        started[conn] = asyncio.get_running_loop().time()
        connects.setdefault(conn, []).append(started[conn])
        books = {slug: OrderBook(parse_market(MARKET).venue, slug) for slug in ids}
        on_state(True)
        while True:
            item = await feed.get()
            if item == "down":
                for b in books.values():
                    b.invalidate()
                on_state(False)
                continue
            if item == "up":
                on_state(True)
                continue
            if item == "drop":
                on_state(False)
                if before_connect is not None:
                    await before_connect()
                connects[conn].append(asyncio.get_running_loop().time())
                on_state(True)
                continue
            slug, tt, ask = item
            md = {**BOOK["marketData"], "marketSlug": slug, "transactTime": tt,
                  "offers": [{"px": {"value": ask}, "qty": "5"}]}
            book = read_market_data(books, md, skip if honor_skip else None)
            if book is not None:
                client.decoded += 1
                yield book

    client.decoded = 0
    client._stream_ws = fake_stream
    return client, feeds, started


async def _stop(reader, stream):
    """Cancels the reading task, waits for it, then closes the stream."""
    import asyncio
    import contextlib

    reader.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await reader
    await stream.aclose()


async def _wait_for(cond, timeout=1.0):
    """Polls cond until it holds or the timeout passes."""
    import asyncio

    end = asyncio.get_running_loop().time() + timeout
    while not cond():
        assert asyncio.get_running_loop().time() < end, "timed out"
        await asyncio.sleep(0.001)


async def test_redundant_stream_yields_each_state_once_and_never_an_older_one():
    """With two connections, a state should be yielded once, from whichever connection had it
    first, and a late older state should never overwrite a newer one."""
    import asyncio

    client, feeds, _ = scripted_client()
    stream = client._stream_redundant(["a"], 2)
    got: list = []

    async def read():
        async for book in stream:
            got.append((book.exchange_ns, book.best_ask()[0]))
            seen.append(book)

    seen: list = []
    reader = asyncio.create_task(read())
    await _wait_for(lambda: len(feeds) == 2)
    t1, t2, t3 = ("2026-12-18T14:00:01.000000001Z", "2026-12-18T14:00:01.000000002Z",
                  "2026-12-18T14:00:01.000000003Z")
    feeds[0].put_nowait(("a", t1, "0.50"))
    await _wait_for(lambda: len(got) == 1)
    feeds[1].put_nowait(("a", t1, "0.50"))   # same state on B: duplicate
    feeds[1].put_nowait(("a", t2, "0.51"))   # B is first with t2
    await _wait_for(lambda: len(got) == 2)
    feeds[0].put_nowait(("a", t2, "0.51"))   # A late with t2: duplicate
    feeds[1].put_nowait(("a", t3, "0.52"))
    await _wait_for(lambda: len(got) == 3)
    feeds[0].put_nowait(("a", t2, "0.51"))   # an older state arriving last: dropped
    await asyncio.sleep(0.01)
    await _stop(reader, stream)
    assert [p for _, p in got] == [D("0.50"), D("0.51"), D("0.52")]
    assert len({id(b) for b in seen}) == 1, "the consumer should always get the shared book"
    assert seen[0].best_ask()[0] == D("0.52")
    assert client.ws_first == {0: 1, 1: 2}
    assert client.ws_dropped == 3


async def test_redundant_stream_invalidates_only_when_every_connection_is_down():
    """One connection dropping should leave the shared book synced; all dropping should
    invalidate it, and the next snapshot should restore it even with an unchanged stamp."""
    import asyncio

    client, feeds, _ = scripted_client()
    stream = client._stream_redundant(["a"], 2)
    seen: list = []

    async def read():
        async for book in stream:
            seen.append(book)

    reader = asyncio.create_task(read())
    await _wait_for(lambda: len(feeds) == 2)
    tt = "2026-12-18T14:00:01.000000001Z"
    feeds[0].put_nowait(("a", tt, "0.50"))
    await _wait_for(lambda: len(seen) == 1)
    book = seen[0]
    feeds[0].put_nowait("down")
    await asyncio.sleep(0.01)
    assert book.synced, "B is still up"
    feeds[1].put_nowait("down")
    await _wait_for(lambda: not book.synced)
    feeds[1].put_nowait("up")
    feeds[1].put_nowait(("a", tt, "0.50"))   # same stamp as before the outage
    await _wait_for(lambda: book.synced)
    await _stop(reader, stream)
    assert book.best_ask()[0] == D("0.50")


async def test_redundant_stream_staggers_connection_starts():
    """The second connection should open pm_ws_stagger_s after the first."""
    import asyncio

    client, _, started = scripted_client(stagger_s=0.05)
    stream = client._stream_redundant(["a"], 2)
    reader = asyncio.create_task(anext(stream))
    await _wait_for(lambda: len(started) == 2)
    await _stop(reader, stream)
    assert started[1] - started[0] >= 0.045


async def test_connections_dropped_together_reconnect_a_stagger_apart():
    """PM restarting a server drops several sockets in the same instant; the first reconnects
    at once and the others take later slots, pm_ws_stagger_s apart."""
    import asyncio

    client, feeds, started = scripted_client(stagger_s=0.05, connections=3)
    stream = client._stream_redundant(["a"], 3)
    reader = asyncio.create_task(anext(stream))
    await _wait_for(lambda: len(started) == 3)
    await asyncio.sleep(0.06)
    for q in feeds.values():
        q.put_nowait("drop")
    await _wait_for(lambda: all(len(c) == 2 for c in client.connects.values()))
    await _stop(reader, stream)
    again = sorted(c[1] for c in client.connects.values())
    assert again[1] - again[0] >= 0.045 and again[2] - again[1] >= 0.045
    first = sorted(c[0] for c in client.connects.values())
    assert first[1] - first[0] >= 0.045 and first[2] - first[1] >= 0.045


async def test_stream_orderbooks_uses_the_configured_connection_count():
    """stream_orderbooks should read every market over pm_ws_connections connections."""
    import asyncio

    client, feeds, _ = scripted_client(connections=3)
    stream = client.stream_orderbooks(["a", "b"])
    reader = asyncio.create_task(anext(stream))
    await _wait_for(lambda: len(feeds) == 3)
    feeds[1].put_nowait(("b", "2026-12-18T14:00:01Z", "0.40"))
    book = await asyncio.wait_for(reader, 1)
    await stream.aclose()
    await client.aclose()
    assert book.venue_market_id == "b" and client.ws_first == {1: 1}


def _random_script(seed):
    """Returns 600 scripted (conn, item) steps over two markets: states with duplicate,
    older, nanosecond-less and missing stamps, and connections going down and up."""
    import random

    stamps = [f"2026-12-18T14:00:01.00000000{i}Z" for i in range(1, 8)]
    stamps += ["2026-12-18T14:00:01.5", None]  # no nanoseconds; no stamp at all
    rng = random.Random(seed)
    script = []
    for _ in range(600):
        conn = rng.randrange(2)
        r = rng.random()
        if r < 0.03:
            script.append((conn, "down"))
        elif r < 0.06:
            script.append((conn, "up"))
        else:
            stamps_now = stamps[: 2 + len(script) * 7 // 600]  # time moves on, mostly
            script.append((conn, (rng.choice("ab"), rng.choice(stamps_now),
                                  f"0.{rng.randint(40, 60)}")))
    return script


async def _play(script, *, honor_skip=True):
    """Plays script through a two-connection stream and returns what the consumer saw
    (every level of every yielded book), the drop and first counts, and states decoded."""
    import asyncio

    client, feeds, _ = scripted_client(honor_skip=honor_skip)
    stream = client._stream_redundant(["a", "b"], 2)
    seen: list = []

    async def read():
        async for book in stream:
            seen.append((book.venue_market_id, book.exchange_ns, book.exchange_ts,
                         sorted(book.yes_bids.items()), sorted(book.yes_asks.items()),
                         book.best_ask(), book.synced))

    reader = asyncio.create_task(read())
    await _wait_for(lambda: len(feeds) == 2)
    for conn, item in script:
        feeds[conn].put_nowait(item)
        await _wait_for(feeds[conn].empty)
        for _ in range(5):
            await asyncio.sleep(0)
    await _stop(reader, stream)
    return seen, client.ws_dropped, dict(client.ws_first), client.decoded


async def test_skipping_known_states_changes_nothing_the_consumer_sees():
    """When states arrive on two connections in any order, with duplicates, older states,
    stamps without nanoseconds or none at all, and connections going down and up, skipping
    the known ones before decoding should yield exactly what decoding them all yielded."""
    script = _random_script(1218)
    want, got = await _play(script, honor_skip=False), await _play(script)
    assert got[:3] == want[:3]
    assert len(want[0]) > 50 and want[1] > 100, "the script should yield and drop plenty"
    assert got[3] < want[3], "known states should not have been decoded"


async def test_taking_levels_yields_what_copying_them_did(monkeypatch):
    """The shared book taking a connection's levels should yield exactly what copying them
    with replace yielded, through reconnects that clear the connection's book."""

    def copy(self, other):
        """The shared book's update as it was: a copy of the connection's levels."""
        self.replace(other.yes_bids.items(), other.yes_asks.items(),
                     exchange_ts=other.exchange_ts)

    yielded = 0
    for seed in (1, 2, 3):
        script = _random_script(seed)
        got = await _play(script)
        with monkeypatch.context() as m:
            m.setattr(OrderBook, "take", copy)
            want = await _play(script)
        assert got == want
        yielded += len(want[0])
    assert yielded > 100, "the scripts should yield plenty"


def test_read_market_data_skips_without_decoding():
    """A state skip names should come back None and leave the book as it was."""
    book = OrderBook(parse_market(MARKET).venue, "a")
    books = {"a": book}
    md = {**BOOK["marketData"], "marketSlug": "a", "transactTime": "2026-12-18T14:00:01Z"}
    assert read_market_data(books, md, lambda slug, tt: True) is None
    assert not book.synced
    assert read_market_data(books, {**md, "marketSlug": "zz"}) is None
    assert read_market_data(books, md, lambda slug, tt: False) is book and book.synced
