from __future__ import annotations

import asyncio
import itertools
import json
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

import httpx
import structlog
import websockets

from moneymaker.backoff import backoff_delay
from moneymaker.config import Settings, get_settings
from moneymaker.models import Market, MarketStatus, Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.portfolio import Balance, Fill, Order, Position, Settlement
from moneymaker.ratelimit import TokenBucket
from moneymaker.venues.allowlist import Allowlist, Endpoint
from moneymaker.venues.base import collect_books, merge_streams
from moneymaker.venues.polymarket_us.auth import PolymarketUSSigner

log = structlog.get_logger(__name__)

GATEWAY_URL = "https://gateway.polymarket.us"
API_URL = "https://api.polymarket.us"
WS_URL = "wss://api.polymarket.us/v1/ws/markets"
WS_PATH = "/v1/ws/markets"
PAGE_SIZE = 100
SUBSCRIBE_CHUNK = 50
MAX_MARKETS_PER_CONNECTION = 10 * SUBSCRIBE_CHUNK
HEARTBEAT_TIMEOUT_S = 30.0

ALLOWLIST = Allowlist("polymarket_us", [
    Endpoint("GET", "/v1/ws/markets"),
    Endpoint("GET", "/v1/account/balances"),
    Endpoint("GET", "/v1/portfolio/positions"),
    Endpoint("GET", "/v1/portfolio/activities"),
    Endpoint("GET", "/v1/orders/open"),
    Endpoint("GET", "/v1/order/{order_id}"),
])
ACTIVITY_TYPES = ("ACTIVITY_TYPE_TRADE", "ACTIVITY_TYPE_POSITION_RESOLUTION")
_ORDER_STATE = {
    "ORDER_STATE_NEW": "resting",
    "ORDER_STATE_PARTIALLY_FILLED": "resting",
    "ORDER_STATE_PENDING_NEW": "resting",
    "ORDER_STATE_PENDING_REPLACE": "resting",
    "ORDER_STATE_PENDING_CANCEL": "resting",
    "ORDER_STATE_PENDING_RISK": "resting",
    "ORDER_STATE_FILLED": "executed",
    "ORDER_STATE_REPLACED": "canceled",
    "ORDER_STATE_CANCELED": "canceled",
    "ORDER_STATE_EXPIRED": "canceled",
    "ORDER_STATE_REJECTED": "rejected",
}

_STATUS = {
    "MARKET_STATUS_OPEN": MarketStatus.OPEN,
    "MARKET_STATUS_CLOSED": MarketStatus.CLOSED,
    "MARKET_STATUS_HALTED": MarketStatus.CLOSED,
    "MARKET_STATUS_RESOLVING": MarketStatus.CLOSED,
    "MARKET_STATUS_RESOLVED": MarketStatus.SETTLED,
}


def _dec(v: Any) -> Decimal:
    """Converts a number, string, or {value: ...} amount to Decimal."""
    if isinstance(v, dict):
        v = v.get("value")
    return Decimal(str(v))


def _ts(v: str | None) -> datetime | None:
    """Parses an ISO-8601 timestamp, returning None for empty values."""
    if not v:
        return None
    # Trims nanosecond precision to microseconds for datetime.fromisoformat.
    if "." in v:
        head, frac = v.rstrip("Z").split(".", 1)
        v = f"{head}.{frac[:6]}+00:00"
    return datetime.fromisoformat(v.replace("Z", "+00:00"))


GENERIC_SIDES = {"yes", "no", "up", "down", "over", "under"}


def side_labels(m: dict[str, Any]) -> tuple[str | None, str | None]:
    """Returns the named (YES, NO) outcomes from marketSides, or (None, None) for Yes/No sides."""
    sides = m.get("marketSides") or []
    long = next((s.get("description") for s in sides if s.get("long")), None)
    short = next((s.get("description") for s in sides if s.get("long") is False), None)
    if not long or long.strip().lower() in GENERIC_SIDES:
        return None, None
    return long, short


def parse_market(m: dict[str, Any]) -> Market:
    """Converts a Polymarket US market payload to a normalized Market.

    The YES label is the named long side (e.g. a team or player) when marketSides names one,
    otherwise the market's title field (e.g. a price range).
    """
    rules = "\n\n".join(x for x in (m.get("description"), m.get("rulesDisclaimer")) if x)
    question, title = m.get("question") or "", m.get("title") or ""
    full_title = f"{question}: {title}" if question and title and question != title else (
        question or title
    )
    tick = m.get("orderPriceMinTickSize")
    fee = m.get("feeCoefficient")
    named_yes, named_no = side_labels(m)
    return Market(
        venue=Venue.POLYMARKET_US,
        venue_market_id=m["slug"],
        event_id=m.get("eventSlug") or m.get("seriesSlug"),
        title=full_title,
        yes_label=named_yes or title or None,
        no_label=named_no,
        rules=rules,
        close_time=_ts(m.get("endDate")),
        expiration_time=_ts(m.get("endDate")),
        status=_STATUS.get(m.get("status", ""), MarketStatus.UNKNOWN),
        tick_size=Decimal(str(tick)) if tick is not None else Decimal("0.01"),
        fee_coefficient=Decimal(str(fee)) if fee is not None else None,
        url=f"https://polymarket.us/market/{m['slug']}",
        raw=m,
    )


def apply_market_data(book: OrderBook, md: dict[str, Any]) -> None:
    """Replaces book contents with a marketData payload (REST /book or WS full snapshot)."""
    book.replace(
        yes_bids=[(_dec(lvl["px"]), _dec(lvl["qty"])) for lvl in md.get("bids") or []],
        yes_asks=[(_dec(lvl["px"]), _dec(lvl["qty"])) for lvl in md.get("offers") or []],
        exchange_ts=_ts(md.get("transactTime")),
    )


def _amount(v: Any) -> Decimal:
    """Converts an Amount, number or string to Decimal, treating missing values as 0."""
    if v is None or v == "":
        return Decimal(0)
    return _dec(v)


def parse_balance(data: dict[str, Any]) -> Balance:
    """Converts a /v1/account/balances payload to the USD Balance.

    Spendable is buyingPower (cash after open orders); portfolio value is assetNotional.
    """
    rows = data.get("balances") or []
    usd = next((b for b in rows if b.get("currency") == "USD"), rows[0] if rows else {})
    return Balance(
        venue=Venue.POLYMARKET_US,
        spendable=_amount(usd.get("buyingPower")),
        portfolio_value=_amount(usd.get("assetNotional")) if "assetNotional" in usd else None,
        updated_at=_ts(usd.get("lastUpdated")),
        raw=usd,
    )


def parse_position(slug: str, d: dict[str, Any]) -> Position:
    """Converts one UserPosition to a Position; a negative net position is NO.

    Exposure is baseCost (excluding fees) when present, otherwise cost.
    """
    return Position(
        venue=Venue.POLYMARKET_US,
        market_id=(d.get("marketMetadata") or {}).get("slug") or slug,
        contracts=_amount(d.get("netPositionDecimal", d.get("netPosition"))),
        exposure=_amount(d.get("baseCost") or d.get("cost")),
        realized_pnl=_amount(d.get("realized")),
        fees_paid=_amount(d.get("fees")),
        updated_at=_ts(d.get("updateTime")),
        raw=d,
    )


def parse_order(d: dict[str, Any]) -> Order:
    """Converts an Order payload; its price is taken as YES terms for both outcome sides.

    Buying NO is a YES sell on PM US (intent BUY_SHORT, side SELL, action BUY), so buy vs sell
    comes from action, falling back to intent.
    """
    intent = d.get("intent") or ""
    no = _order_side(d) is Side.NO
    action = d.get("action") or ""
    sell = action == "ORDER_ACTION_SELL" or (not action and intent.startswith("ORDER_INTENT_SELL"))
    return Order(
        venue=Venue.POLYMARKET_US,
        order_id=d["id"],
        client_order_id=None,
        market_id=d.get("marketSlug") or (d.get("marketMetadata") or {}).get("slug", ""),
        side=Side.NO if no else Side.YES,
        status=_ORDER_STATE.get(d.get("state", ""), d.get("state", "")),
        yes_price=_amount(d.get("price")),
        initial=_amount(d.get("quantity")),
        filled=_amount(d.get("cumQuantity")),
        remaining=_amount(d.get("leavesQuantity")),
        fees=_amount(d.get("commissionNotionalTotalCollected")),
        created_at=_ts(d.get("createTime")),
        buy=not sell,
        raw=d,
    )


def _order_side(o: dict[str, Any]) -> Side | None:
    """Returns the outcome side an order trades, or None when it does not say."""
    outcome, intent = o.get("outcomeSide") or "", o.get("intent") or ""
    if outcome == "OUTCOME_SIDE_NO" or intent.endswith("_SHORT"):
        return Side.NO
    if outcome == "OUTCOME_SIDE_YES" or intent.endswith("_LONG"):
        return Side.YES
    return None


def parse_trade(d: dict[str, Any]) -> Fill:
    """Converts a trade activity to a Fill from the account's own execution in it.

    The account's execution is aggressorExecution when isAggressor is true, otherwise
    passiveExecution; it carries the order id, side and commission (negative for rebates).
    Prices are in YES terms. Without an execution, order id, side and fee are None.
    """
    taker = bool(d.get("isAggressor"))
    ex = d.get("aggressorExecution" if taker else "passiveExecution") or {}
    order = ex.get("order") or {}
    fee = ex.get("commissionNotionalCollected")
    return Fill(
        venue=Venue.POLYMARKET_US,
        fill_id=d["id"],
        order_id=order.get("id"),
        market_id=d.get("marketSlug", ""),
        side=_order_side(order) if order else None,
        contracts=_amount(ex.get("lastShares") or d.get("qtyDecimal", d.get("qty"))),
        yes_price=_amount(ex.get("lastPx") or d.get("price")),
        is_taker=taker,
        fee=None if fee is None else _amount(fee),
        created_at=_ts(d.get("createTime")),
        raw=d,
    )


def parse_resolution(d: dict[str, Any]) -> Settlement:
    """Converts a position resolution to a Settlement.

    The payout is $1 per contract held on the winning side; LONG means YES won and SHORT means
    NO won, and a negative net position before resolution is NO contracts.
    """
    net = _amount((d.get("beforePosition") or {}).get("netPositionDecimal"))
    side = d.get("side", "")
    result = {"POSITION_RESOLUTION_SIDE_LONG": "yes",
              "POSITION_RESOLUTION_SIDE_SHORT": "no"}.get(side, "")
    yes, no = max(net, Decimal(0)), max(-net, Decimal(0))
    payout = yes if result == "yes" else no if result == "no" else Decimal(0)
    return Settlement(
        venue=Venue.POLYMARKET_US,
        market_id=d.get("marketSlug", ""),
        result=result,
        yes_contracts=yes,
        no_contracts=no,
        payout=payout,
        fees=Decimal(0),
        settled_at=_ts(d.get("updateTime")),
        raw=d,
    )


class PolymarketUSClient:
    venue = Venue.POLYMARKET_US

    def __init__(self, settings: Settings | None = None, *, rate_per_s: float = 5.0) -> None:
        """Creates the gateway HTTP client, rate limiter, and a signer when keys are set."""
        self.settings = settings or get_settings()
        self._http = httpx.AsyncClient(base_url=GATEWAY_URL, timeout=self.settings.http_timeout_s)
        self._api = httpx.AsyncClient(base_url=API_URL, timeout=self.settings.http_timeout_s)
        self._limiter = TokenBucket(rate=rate_per_s, capacity=rate_per_s)
        s = self.settings
        self.signer = None
        if s.polymarket_us_key_id and s.polymarket_us_secret_key:
            secret = s.polymarket_us_secret_key.get_secret_value()
            self.signer = PolymarketUSSigner(s.polymarket_us_key_id, secret)

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Sends a rate-limited GET to the public gateway and returns the JSON body.
        Retries 429 and 5xx responses with backoff, up to 5 times.
        """
        for attempt in itertools.count():
            await self._limiter.acquire()
            resp = await self._http.get(path, params=params)
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt >= 5:
                    resp.raise_for_status()
                await asyncio.sleep(max(1.0, backoff_delay(attempt)))
                continue
            resp.raise_for_status()
            return resp.json()
        raise AssertionError("unreachable")

    async def _signed_get(
        self, path: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Sends a rate-limited, signed GET to the account API and returns the JSON body.

        Raises RuntimeError without keys and ForbiddenEndpoint, before signing, when path is
        not allowlisted. Retries 429 and 5xx responses with backoff, up to 5 times.
        """
        if self.signer is None:
            raise RuntimeError(
                "Polymarket US account reads require POLYMARKET_US_KEY_ID and secret"
            )
        ALLOWLIST.check("GET", path)
        for attempt in itertools.count():
            await self._limiter.acquire()
            headers = self.signer.headers("GET", path)
            resp = await self._api.get(path, params=params, headers=headers)
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt >= 5:
                    resp.raise_for_status()
                await asyncio.sleep(max(1.0, backoff_delay(attempt)))
                continue
            resp.raise_for_status()
            return resp.json()
        raise AssertionError("unreachable")

    async def _cursor_pages(
        self, path: str, params: dict[str, Any] | None = None
    ) -> AsyncIterator[dict[str, Any]]:
        """Yields each page of a nextCursor / eof paginated endpoint."""
        cursor: str | None = None
        while True:
            page = {**(params or {}), "limit": PAGE_SIZE}
            if cursor:
                page["cursor"] = cursor
            data = await self._signed_get(path, page)
            yield data
            cursor = data.get("nextCursor")
            if data.get("eof", True) or not cursor:
                return

    async def get_balance(self) -> Balance:
        """Returns USD buying power and the value of held contracts."""
        return parse_balance(await self._signed_get("/v1/account/balances"))

    async def list_positions(self) -> list[Position]:
        """Returns positions with non-zero net contracts."""
        out: list[Position] = []
        async for data in self._cursor_pages("/v1/portfolio/positions"):
            for slug, d in (data.get("positions") or {}).items():
                pos = parse_position(slug, d)
                if pos.contracts:
                    out.append(pos)
        return out

    async def list_orders(self) -> list[Order]:
        """Returns open orders."""
        data = await self._signed_get("/v1/orders/open")
        return [parse_order(d) for d in data.get("orders") or []]

    async def get_order(self, order_id: str) -> Order:
        """Returns one order by its exchange id."""
        return parse_order((await self._signed_get(f"/v1/order/{order_id}"))["order"])

    async def _activities(self, since: datetime | None) -> list[dict[str, Any]]:
        """Returns trade and resolution activities, newest first, stopping at since."""
        out: list[dict[str, Any]] = []
        params = {"types": list(ACTIVITY_TYPES), "sortOrder": "SORT_ORDER_DESCENDING"}
        async for data in self._cursor_pages("/v1/portfolio/activities", params):
            for a in data.get("activities") or []:
                body = a.get("trade") or a.get("positionResolution") or {}
                when = _ts(body.get("createTime") or body.get("updateTime"))
                if since is not None and when is not None and when < since:
                    return out
                out.append(a)
        return out

    async def list_fills(self, *, since: datetime | None = None) -> list[Fill]:
        """Returns trades, newest first, optionally only those at or after since."""
        acts = await self._activities(since)
        return [parse_trade(a["trade"]) for a in acts if a.get("trade")]

    async def list_settlements(self, *, since: datetime | None = None) -> list[Settlement]:
        """Returns position resolutions, newest first, optionally only those at or after since."""
        acts = await self._activities(since)
        return [parse_resolution(a["positionResolution"])
                for a in acts if a.get("positionResolution")]

    async def list_markets(
        self, *, limit: int | None = None, categories: Sequence[str] | None = None
    ) -> list[Market]:
        """Returns active, unclosed markets, optionally only in categories, paging by offset.

        Stops at a short page or when limit is reached.
        """
        out: list[Market] = []
        offset = 0
        while True:
            params: dict[str, Any] = {
                "active": "true", "closed": "false", "limit": PAGE_SIZE, "offset": offset,
            }
            if categories:
                params["categories[]"] = list(categories)
            data = await self._get("/v1/markets", params)
            page = data.get("markets") or []
            out.extend(parse_market(m) for m in page if m.get("slug"))
            if len(page) < PAGE_SIZE or (limit is not None and len(out) >= limit):
                break
            offset += PAGE_SIZE
        return out[:limit] if limit is not None else out

    async def get_orderbook(self, venue_market_id: str) -> OrderBook:
        """Returns a REST snapshot of a market's book."""
        data = await self._get(f"/v1/markets/{venue_market_id}/book")
        book = OrderBook(self.venue, venue_market_id)
        apply_market_data(book, data.get("marketData") or {})
        return book

    def stream_orderbooks(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Returns the WebSocket book stream when keys are configured, otherwise REST polling."""
        if self.signer is None:
            log.warning("polymarket_us.no_keys_polling_rest")
            return self.poll_orderbooks(venue_market_ids)
        return self._stream_sharded(venue_market_ids)

    async def snapshot_books(
        self, venue_market_ids: Sequence[str], timeout_s: float = 45.0
    ) -> dict[str, OrderBook]:
        """Returns one book per market from the WebSocket stream.

        Markets with no snapshot before timeout_s are left out. Requires API keys.
        """
        if self.signer is None:
            raise RuntimeError("Polymarket US WebSocket requires POLYMARKET_US_KEY_ID and secret")
        ids = sorted(set(venue_market_ids))
        if not ids:
            return {}
        return await collect_books(self._stream_sharded(ids), ids, timeout_s, "polymarket_us")

    def _stream_sharded(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Returns one merged stream over connections of at most MAX_MARKETS_PER_CONNECTION."""
        ids = list(venue_market_ids)
        shards = [
            self._stream_ws(ids[i : i + MAX_MARKETS_PER_CONNECTION])
            for i in range(0, len(ids), MAX_MARKETS_PER_CONNECTION)
        ] or [self._stream_ws([])]
        return merge_streams(shards)

    async def poll_orderbooks(
        self, venue_market_ids: Sequence[str], interval_s: float = 2.0
    ) -> AsyncIterator[OrderBook]:
        """Yields REST snapshots for each market in a loop, sharing the REST rate limit."""
        while True:
            started = asyncio.get_running_loop().time()
            for slug in venue_market_ids:
                try:
                    yield await self.get_orderbook(slug)
                except httpx.HTTPError as exc:
                    log.warning("polymarket_us.poll_error", slug=slug, error=str(exc))
            elapsed = asyncio.get_running_loop().time() - started
            await asyncio.sleep(max(0.0, interval_s - elapsed))

    async def _stream_ws(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Subscribes to market data and yields each book on every full snapshot.
        Reconnects with backoff on disconnect or heartbeat timeout.
        """
        assert self.signer is not None
        books = {slug: OrderBook(self.venue, slug) for slug in venue_market_ids}
        slugs = list(venue_market_ids)
        attempt = 0
        while True:
            try:
                async with websockets.connect(
                    WS_URL,
                    additional_headers=self._ws_headers(),
                    ping_interval=self.settings.ws_ping_interval_s,
                    max_size=None,
                ) as ws:
                    for i in range(0, len(slugs), SUBSCRIBE_CHUNK):
                        await ws.send(json.dumps({"subscribe": {
                            "requestId": f"md-{i}",
                            "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA",
                            "marketSlugs": slugs[i : i + SUBSCRIBE_CHUNK],
                        }}))
                    log.info("polymarket_us.ws_subscribed", markets=len(slugs))
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_TIMEOUT_S)
                        attempt = 0
                        msg = json.loads(raw)
                        if "error" in msg:
                            log.error("polymarket_us.ws_error", msg=msg)
                            continue
                        md = msg.get("marketData")
                        if not md:
                            continue
                        book = books.get(md.get("marketSlug", ""))
                        if book is None:
                            continue
                        apply_market_data(book, md)
                        yield book
            except (OSError, TimeoutError, websockets.WebSocketException) as exc:
                delay = backoff_delay(attempt, cap=self.settings.reconnect_max_backoff_s)
                log.warning("polymarket_us.ws_reconnect", error=repr(exc), delay=round(delay, 2))
                for book in books.values():
                    book.invalidate()
                attempt += 1
                await asyncio.sleep(delay)

    def _ws_headers(self) -> dict[str, str]:
        """Returns signed headers for the market WebSocket, checking it is allowlisted."""
        assert self.signer is not None
        ALLOWLIST.check("GET", WS_PATH)
        return self.signer.headers("GET", WS_PATH)

    async def aclose(self) -> None:
        """Closes the underlying HTTP clients."""
        await self._http.aclose()
        await self._api.aclose()
