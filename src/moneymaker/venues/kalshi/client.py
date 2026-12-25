from __future__ import annotations

import asyncio
import contextlib
import itertools
import time
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse

import httpx
import orjson
import structlog

from moneymaker.backoff import backoff_delay
from moneymaker.config import Settings, get_settings
from moneymaker.models import Market, MarketStatus, Side, Venue
from moneymaker.orderbook import ONE, OrderBook
from moneymaker.orders import (
    Action,
    OrderAck,
    OrderNotSent,
    OrderRejected,
    OrderRequest,
    OrderUnknown,
    TimeInForce,
    ack_status,
    require_live,
)
from moneymaker.portfolio import Balance, Fill, Order, Position, Settlement
from moneymaker.ratelimit import TokenBucket
from moneymaker.venues.allowlist import Allowlist, Endpoint
from moneymaker.venues.base import collect_books
from moneymaker.venues.kalshi.auth import KalshiSigner
from moneymaker.venues.kalshi.feed import ClockBroken, KalshiFeedLost, book_frames
from moneymaker.venues.kalshi.reader import ReaderProcess
from moneymaker.venues.keepalive import ORDER_LIMITS, KeepAlive
from moneymaker.venues.tls import ws_ssl

log = structlog.get_logger(__name__)

PAGE_SIZE = 1000

ALLOWLIST = Allowlist("kalshi", [
    Endpoint("GET", "/series"),
    Endpoint("GET", "/markets"),
    Endpoint("GET", "/markets/{ticker}/orderbook"),
    Endpoint("GET", "/portfolio/balance"),
    Endpoint("GET", "/portfolio/positions"),
    Endpoint("GET", "/portfolio/orders"),
    Endpoint("GET", "/portfolio/orders/{order_id}"),
    Endpoint("GET", "/portfolio/fills"),
    Endpoint("GET", "/portfolio/settlements"),
    Endpoint("POST", "/portfolio/events/orders"),
    Endpoint("DELETE", "/portfolio/events/orders/{order_id}"),
])
_TIF = {
    TimeInForce.IOC: "immediate_or_cancel",
    TimeInForce.FOK: "fill_or_kill",
    TimeInForce.GTC: "good_till_canceled",
}
READER_TRIES = 3
READER_WINDOW_S = 60.0
KEEPALIVE_PATH = "/portfolio/orders"
KEEPALIVE_PARAMS = {"status": "resting", "limit": 1}

_STATUS = {
    "active": MarketStatus.OPEN,
    "initialized": MarketStatus.CLOSED,
    "inactive": MarketStatus.CLOSED,
    "closed": MarketStatus.CLOSED,
    "disputed": MarketStatus.CLOSED,
    "determined": MarketStatus.SETTLED,
    "amended": MarketStatus.SETTLED,
    "finalized": MarketStatus.SETTLED,
}


def _ts(v: str | None) -> datetime | None:
    """Parses an ISO-8601 timestamp, returning None for empty values."""
    return datetime.fromisoformat(v.replace("Z", "+00:00")) if v else None


def _levels(raw: list[list[str]] | None) -> list[tuple[Decimal, Decimal]]:
    """Converts Kalshi [price, quantity] string pairs to Decimal tuples."""
    return [(Decimal(p), Decimal(q)) for p, q in raw or []]


def parse_market(m: dict[str, Any]) -> Market:
    """Converts a Kalshi market payload to a normalized Market."""
    title = m.get("title") or ""
    yes_label = m.get("yes_sub_title") or None
    full_title = f"{title}: {yes_label}" if yes_label and yes_label not in title else title
    rules = "\n\n".join(x for x in (m.get("rules_primary"), m.get("rules_secondary")) if x)
    ranges = tuple((Decimal(r["start"]), Decimal(r["end"]), Decimal(r["step"]))
                   for r in m.get("price_ranges") or []
                   if r.get("step") and r.get("start") is not None and r.get("end") is not None)
    return Market(
        venue=Venue.KALSHI,
        venue_market_id=m["ticker"],
        event_id=m.get("event_ticker"),
        title=full_title,
        yes_label=yes_label,
        rules=rules,
        close_time=_ts(m.get("close_time")),
        expiration_time=_ts(m.get("latest_expiration_time") or m.get("expiration_time")),
        status=_STATUS.get(m.get("status", ""), MarketStatus.UNKNOWN),
        # The coarsest step is valid at every price; price_ranges give the finer ones.
        tick_size=max((st for _, _, st in ranges), default=Decimal("0.01")),
        price_ranges=ranges,
        exchange_index=m.get("exchange_index"),
        url=f"https://kalshi.com/markets/{m.get('event_ticker', m['ticker'])}",
        raw=m,
    )


def load_bids(book: OrderBook, yes: list | None, no: list | None, **kw: Any) -> None:
    """Loads Kalshi bid-only ladders into a YES-perspective book (NO bid p -> YES ask 1 - p)."""
    book.replace(
        yes_bids=_levels(yes),
        yes_asks=[(ONE - p, q) for p, q in _levels(no)],
        **kw,
    )


def apply_ws_delta(book: OrderBook, msg: dict[str, Any]) -> None:
    """Applies an orderbook_delta message to a YES-perspective book.
    NO-side deltas update the YES ask at 1 - price.
    """
    price, delta = Decimal(msg["price_dollars"]), Decimal(msg["delta_fp"])
    ts = datetime.fromtimestamp(msg["ts_ms"] / 1000, UTC) if msg.get("ts_ms") else None
    if msg["side"] == "yes":
        book.apply_delta("bid", price, delta, exchange_ts=ts)
    else:
        book.apply_delta("ask", ONE - price, delta, exchange_ts=ts)


def apply_frame(books: dict[str, OrderBook], frame: dict[str, Any]) -> OrderBook | None:
    """Applies a snapshot or delta frame to its market's book and returns the book, or None
    when the market is not one of books or a delta comes before any snapshot."""
    msg = frame["msg"]
    book = books.get(msg.get("market_ticker", ""))
    if book is None:
        return None
    if frame["type"] == "orderbook_snapshot":
        load_bids(book, msg.get("yes_dollars_fp"), msg.get("no_dollars_fp"))
    elif book.synced:
        apply_ws_delta(book, msg)
    else:
        return None
    return book


def invalidate_all(books: dict[str, OrderBook]) -> None:
    """Marks every book unsynced until its next snapshot."""
    for book in books.values():
        book.invalidate()


def _json_or_text(resp: httpx.Response) -> Any:
    """Returns a response's JSON body, or its text when it is not JSON."""
    try:
        return resp.json()
    except ValueError:
        return resp.text[:500]


def _dec(v: Any) -> Decimal:
    """Converts a fixed-point string or number to Decimal, treating missing values as 0."""
    return Decimal(str(v)) if v not in (None, "") else Decimal(0)


def _side(v: str | None) -> Side:
    """Converts a Kalshi outcome side to a Side."""
    return Side.YES if v == "yes" else Side.NO


def parse_balance(d: dict[str, Any]) -> Balance:
    """Converts a /portfolio/balance payload, whose amounts are cents, to dollars."""
    value = d.get("portfolio_value")
    updated = d.get("updated_ts")
    return Balance(
        venue=Venue.KALSHI,
        spendable=Decimal(d.get("balance") or 0) / 100,
        portfolio_value=None if value is None else Decimal(value) / 100,
        updated_at=datetime.fromtimestamp(updated, UTC) if updated else None,
        raw=d,
    )


def shard_balances(d: dict[str, Any]) -> dict[int, Decimal]:
    """Returns cash per exchange shard from a /portfolio/balance balance_breakdown."""
    return {int(b["exchange_index"]): _dec(b.get("balance"))
            for b in d.get("balance_breakdown") or [] if b.get("exchange_index") is not None}


def parse_position(d: dict[str, Any]) -> Position:
    """Converts a market_positions entry to a Position."""
    return Position(
        venue=Venue.KALSHI,
        market_id=d["ticker"],
        contracts=_dec(d.get("position_fp")),
        exposure=_dec(d.get("market_exposure_dollars")),
        realized_pnl=_dec(d.get("realized_pnl_dollars")),
        fees_paid=_dec(d.get("fees_paid_dollars")),
        updated_at=_ts(d.get("last_updated_ts")),
        raw=d,
    )


def parse_order(d: dict[str, Any]) -> Order:
    """Converts an orders entry to an Order."""
    return Order(
        venue=Venue.KALSHI,
        order_id=d["order_id"],
        client_order_id=d.get("client_order_id") or None,
        market_id=d["ticker"],
        side=_side(d.get("outcome_side") or d.get("side")),
        status=d.get("status", ""),
        yes_price=_dec(d.get("yes_price_dollars")),
        initial=_dec(d.get("initial_count_fp")),
        filled=_dec(d.get("fill_count_fp")),
        remaining=_dec(d.get("remaining_count_fp")),
        fees=_dec(d.get("taker_fees_dollars")) + _dec(d.get("maker_fees_dollars")),
        created_at=_ts(d.get("created_time")),
        buy=d.get("action", "buy") != "sell",
        raw=d,
    )


def parse_fill(d: dict[str, Any]) -> Fill:
    """Converts a fills entry to a Fill."""
    return Fill(
        venue=Venue.KALSHI,
        fill_id=d.get("fill_id") or d["trade_id"],
        order_id=d["order_id"],
        market_id=d.get("ticker") or d["market_ticker"],
        side=_side(d.get("outcome_side") or d.get("side")),
        contracts=_dec(d.get("count_fp")),
        yes_price=_dec(d.get("yes_price_dollars")),
        is_taker=bool(d.get("is_taker")),
        fee=_dec(d.get("fee_cost")),
        created_at=_ts(d.get("created_time")),
        raw=d,
    )


def parse_settlement(d: dict[str, Any]) -> Settlement:
    """Converts a settlements entry to a Settlement; revenue is in cents."""
    return Settlement(
        venue=Venue.KALSHI,
        market_id=d["ticker"],
        result=d.get("market_result", ""),
        yes_contracts=_dec(d.get("yes_count_fp")),
        no_contracts=_dec(d.get("no_count_fp")),
        payout=Decimal(d.get("revenue") or 0) / 100,
        fees=_dec(d.get("fee_cost")),
        settled_at=_ts(d.get("settled_time")),
        raw=d,
    )


def order_body(req: OrderRequest) -> dict[str, Any]:
    """Returns the Create Order V2 body for req, which Kalshi quotes entirely in YES terms.

    Buying YES or selling NO is a bid; buying NO or selling YES is an ask, both at the YES
    price. IOC sells are reduce-only so an unwind can never open the opposite position.
    """
    bid = (req.side is Side.YES) == (req.action is Action.BUY)
    body: dict[str, Any] = {
        "ticker": req.market_id,
        "side": "bid" if bid else "ask",
        "count": f"{req.contracts:.2f}",
        "price": f"{req.yes_price:.4f}",
        "time_in_force": _TIF[req.tif],
        "self_trade_prevention_type": "taker_at_cross",
        "client_order_id": req.client_order_id,
    }
    if req.action is Action.SELL and req.tif is TimeInForce.IOC:
        body["reduce_only"] = True
    return body


def parse_order_ack(req: OrderRequest, d: dict[str, Any]) -> OrderAck:
    """Converts a Create Order V2 response to an OrderAck with own-side prices and total fee."""
    filled = _dec(d.get("fill_count"))
    remaining = _dec(d.get("remaining_count"))
    avg_yes = d.get("average_fill_price")
    avg = None
    if avg_yes not in (None, ""):
        avg = _dec(avg_yes) if req.side is Side.YES else 1 - _dec(avg_yes)
    fee_each = d.get("average_fee_paid")
    ts = d.get("ts_ms")
    return OrderAck(
        venue=Venue.KALSHI,
        order_id=d["order_id"],
        client_order_id=d.get("client_order_id") or req.client_order_id,
        status=ack_status(req.tif, req.contracts, filled, remaining),
        filled=filled,
        remaining=remaining,
        avg_price=avg,
        fee=None if fee_each in (None, "") else _dec(fee_each) * filled,
        exchange_ts=datetime.fromtimestamp(ts / 1000, UTC) if ts else None,
        raw=d,
    )


class KalshiClient:
    venue = Venue.KALSHI

    def __init__(self, settings: Settings | None = None) -> None:
        """Creates the HTTP client and rate limiter, plus a signer when key settings are present.

        Reads and orders share one client whose idle connections never expire on our side; the
        keep-alive (start_keepalive) stops Kalshi closing them.
        """
        self.settings = settings or get_settings()
        ws_ssl()  # built once here, not on the trading loop at the first connect
        s = self.settings
        self.keepalive = KeepAlive("kalshi", self._keepalive_read, s.keepalive_s)
        self._http = httpx.AsyncClient(base_url=s.kalshi_rest_url, timeout=s.http_timeout_s,
                                       limits=ORDER_LIMITS, event_hooks=self.keepalive.hooks(),
                                       http2=s.http2)
        self._rest_path = urlparse(s.kalshi_rest_url).path
        self._limiter = TokenBucket(rate=15, capacity=30)
        self.signer = (
            KalshiSigner.from_pem_file(s.kalshi_key_id, s.kalshi_private_key_path)
            if s.kalshi_key_id and s.kalshi_private_key_path
            else None
        )
        self.reader: ReaderProcess | None = None
        self.reader_failures: list[float] = []
        self.reader_off = False

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Sends a rate-limited GET and returns the JSON body.
        Raises ForbiddenEndpoint before signing when path is not allowlisted. Retries 429 and
        5xx responses with backoff, up to 5 times.
        """
        ALLOWLIST.check("GET", path)
        headers = self.signer.headers("GET", self._rest_path + path) if self.signer else {}
        for attempt in itertools.count():
            await self._limiter.acquire()
            resp = await self._http.get(path, params=params, headers=headers)
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt >= 5:
                    resp.raise_for_status()
                await asyncio.sleep(max(1.0, backoff_delay(attempt)))
                if self.signer:
                    headers = self.signer.headers("GET", self._rest_path + path)
                continue
            resp.raise_for_status()
            return resp.json()
        raise AssertionError("unreachable")

    def start_keepalive(self) -> None:
        """Starts the background keep-alive read; it needs keys, so without them it does nothing."""
        if self.signer is not None:
            self.keepalive.start()

    async def health_check_ms(self) -> float:
        """Times one keep-alive read (a cheap signed GET on the host orders go to) and returns
        its round trip in ms; raises if it fails or no rate-limit token is free."""
        t0 = time.perf_counter()
        if not await self._keepalive_read():
            raise RuntimeError("no rate-limit token free for a health check")
        return (time.perf_counter() - t0) * 1000

    async def _keepalive_read(self) -> bool:
        """Sends one signed GET of at most one resting order, without retries.

        Returns False without sending when no rate-limit token is free at once, so it never
        waits in the limiter ahead of an order. Not the balance read: that has its own
        1-per-second bucket that the Treasury refresh uses.
        """
        assert self.signer is not None
        ALLOWLIST.check("GET", KEEPALIVE_PATH)
        if not self._limiter.try_acquire():
            return False
        headers = self.signer.headers("GET", self._rest_path + KEEPALIVE_PATH)
        resp = await self._http.get(KEEPALIVE_PATH, params=KEEPALIVE_PARAMS, headers=headers,
                                    timeout=self.settings.order_timeout_s)
        resp.raise_for_status()
        return True

    async def list_series(self, category: str | None = None) -> list[dict[str, Any]]:
        """Returns Kalshi series with their category and fee settings: all of them, or only
        those in category. The full list is about 24 MB (18,000 series); decoding it holds the
        event loop for about 200 ms, so callers on the loop should ask for their categories."""
        params = {"category": category} if category else {}
        return (await self._get("/series", params)).get("series") or []

    async def list_markets(
        self, *, limit: int | None = None, series_ticker: str | None = None
    ) -> list[Market]:
        """Returns open binary markets, optionally for one series, following the cursor.

        Stops when the cursor is exhausted or limit is reached.
        """
        out: list[Market] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {"status": "open", "limit": PAGE_SIZE, "mve_filter": "exclude"}
            if series_ticker:
                params["series_ticker"] = series_ticker
            if cursor:
                params["cursor"] = cursor
            data = await self._get("/markets", params)
            out.extend(
                parse_market(m)
                for m in data.get("markets") or []
                if m.get("market_type", "binary") == "binary"
            )
            cursor = data.get("cursor")
            if not cursor or (limit is not None and len(out) >= limit):
                break
        return out[:limit] if limit is not None else out

    def _require_signer(self) -> None:
        """Raises RuntimeError when no Kalshi keys are configured."""
        if self.signer is None:
            raise RuntimeError(
                "Kalshi portfolio requires KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH"
            )

    async def _paged(
        self, path: str, key: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """Returns every item under key from a cursor-paginated endpoint."""
        out: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            page = {**(params or {}), "limit": PAGE_SIZE}
            if cursor:
                page["cursor"] = cursor
            data = await self._get(path, page)
            out.extend(data.get(key) or [])
            cursor = data.get("cursor")
            if not cursor:
                return out

    async def _send(
        self, method: str, path: str, *, json_body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None, cancel: bool = False,
    ) -> dict[str, Any]:
        """Sends one signed order write with no retries and returns the JSON body.

        Raises OrderNotSent when trading is off (except for cancels), the path is not
        allowlisted or the connection never opened; OrderRejected on 4xx, including 429;
        OrderUnknown on timeouts, dropped connections and 5xx, where the venue may have acted.
        """
        if not cancel:
            require_live(self.settings.live_trading, self.venue)
        self._require_signer()
        assert self.signer is not None
        ALLOWLIST.check(method, path)
        headers = self.signer.headers(method, self._rest_path + path)
        await self._limiter.acquire()
        try:
            resp = await self._http.request(
                method, path, json=json_body, params=params, headers=headers,
                timeout=self.settings.order_timeout_s,
            )
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise OrderNotSent(f"kalshi: could not connect: {exc!r}") from exc
        except httpx.HTTPError as exc:
            raise OrderUnknown(f"kalshi: no response to {method} {path}: {exc!r}") from exc
        if resp.status_code >= 500:
            raise OrderUnknown(f"kalshi: {resp.status_code} on {method} {path}")
        if resp.status_code >= 400:
            body = _json_or_text(resp)
            raise OrderRejected(f"kalshi: {resp.status_code} {body}", status=resp.status_code,
                                body=body)
        # orjson parses the reply several times faster than the stdlib (resp.json()).
        return orjson.loads(resp.content) if resp.content else {}

    async def place_order(self, req: OrderRequest) -> OrderAck:
        """Places a limit order and returns the venue's immediate answer."""
        if req.venue is not Venue.KALSHI:
            raise ValueError("not a Kalshi order")
        data = await self._send("POST", "/portfolio/events/orders", json_body=order_body(req))
        return parse_order_ack(req, data)

    async def cancel_order(self, order_id: str, ticker: str) -> Decimal:
        """Cancels a resting order and returns how many contracts were canceled."""
        data = await self._send("DELETE", f"/portfolio/events/orders/{order_id}",
                                params={"market_ticker": ticker}, cancel=True)
        return _dec(data.get("reduced_by"))

    async def get_balance(self, exchange_index: int | None = None) -> Balance:
        """Returns available cash and portfolio value, on one exchange shard when given.

        Orders can only use cash on the shard where their market trades, so sizing must pass
        the market's exchange_index. Without it the balance covers every shard.
        """
        self._require_signer()
        params = {} if exchange_index is None else {"exchange_index": exchange_index}
        return parse_balance(await self._get("/portfolio/balance", params))

    async def get_market(self, ticker: str) -> Market | None:
        """Returns one market by ticker, including its exchange shard, or None."""
        data = await self._get("/markets", {"tickers": ticker})
        found = [m for m in data.get("markets") or [] if m.get("ticker") == ticker]
        return parse_market(found[0]) if found else None

    async def list_positions(self, *, settled: bool = False) -> list[Position]:
        """Returns market positions with non-zero contracts, unsettled unless settled is True."""
        self._require_signer()
        params = {"count_filter": "position",
                  "settlement_status": "settled" if settled else "unsettled"}
        return [parse_position(d)
                for d in await self._paged("/portfolio/positions", "market_positions", params)]

    async def list_orders(self, *, status: str | None = "resting",
                          ticker: str | None = None) -> list[Order]:
        """Returns orders, resting by default, optionally for one market."""
        self._require_signer()
        params = {k: v for k, v in (("status", status), ("ticker", ticker)) if v}
        return [parse_order(d) for d in await self._paged("/portfolio/orders", "orders", params)]

    async def get_order(self, order_id: str) -> Order:
        """Returns one order by its exchange id."""
        self._require_signer()
        return parse_order((await self._get(f"/portfolio/orders/{order_id}"))["order"])

    async def list_fills(self, *, since: datetime | None = None) -> list[Fill]:
        """Returns fills, newest first, optionally only those after since."""
        self._require_signer()
        params = {"min_ts": int(since.timestamp())} if since else {}
        return [parse_fill(d) for d in await self._paged("/portfolio/fills", "fills", params)]

    async def list_settlements(self, *, since: datetime | None = None) -> list[Settlement]:
        """Returns settlements, optionally only those after since."""
        self._require_signer()
        params = {"min_ts": int(since.timestamp())} if since else {}
        return [parse_settlement(d)
                for d in await self._paged("/portfolio/settlements", "settlements", params)]

    async def get_orderbook(self, venue_market_id: str) -> OrderBook:
        """Returns a full-depth REST snapshot of a market's book."""
        data = await self._get(f"/markets/{venue_market_id}/orderbook", {"depth": 0})
        ob = data.get("orderbook_fp") or {}
        book = OrderBook(self.venue, venue_market_id)
        load_bids(book, ob.get("yes_dollars"), ob.get("no_dollars"))
        return book

    def stream_orderbooks(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Returns the WebSocket book stream.
        Raises RuntimeError when no Kalshi keys are configured.
        """
        if self.signer is None:
            raise RuntimeError(
                "Kalshi WebSocket requires KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH"
            )
        if self.settings.kalshi_ws_connections > 1 and not self.reader_off:
            return self._stream_merged(venue_market_ids)
        return self._stream_ws(venue_market_ids)

    async def snapshot_books(
        self, venue_market_ids: Sequence[str], timeout_s: float = 30.0
    ) -> dict[str, OrderBook]:
        """Returns one book per market from a single WebSocket subscription.

        Markets with no snapshot before timeout_s are left out. Requires API keys.
        """
        if self.signer is None:
            raise RuntimeError(
                "Kalshi WebSocket requires KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH"
            )
        ids = sorted(set(venue_market_ids))
        if not ids:
            return {}
        return await collect_books(self._stream_ws(ids), ids, timeout_s, "kalshi")

    async def _stream_ws(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Subscribes to orderbook_delta over one connection and yields each book on change.
        Reconnects with backoff on disconnect or sequence gap.
        """
        assert self.signer is not None
        books = {t: OrderBook(self.venue, t) for t in venue_market_ids}

        def on_state(up: bool) -> None:
            """Invalidates every book when the connection goes down."""
            if not up:
                invalidate_all(books)

        s = self.settings
        frames = book_frames(
            s.kalshi_ws_url, self.signer.headers, list(books), silence_s=s.kalshi_ws_silence_s,
            ping_interval_s=s.ws_ping_interval_s, max_backoff_s=s.reconnect_max_backoff_s,
            on_state=on_state)
        async with contextlib.aclosing(frames) as stream:
            async for frame, _ in stream:
                book = apply_frame(books, frame)
                if book is not None:
                    yield book

    def _reader_config(self) -> dict[str, Any]:
        """Returns what the reader process needs to open this client's connections."""
        s = self.settings
        return {
            "url": s.kalshi_ws_url, "copies": s.kalshi_ws_connections,
            "stagger_s": s.kalshi_ws_stagger_s, "silence_s": s.kalshi_ws_silence_s,
            "ping_interval_s": s.ws_ping_interval_s, "max_backoff_s": s.reconnect_max_backoff_s,
            "key_id": s.kalshi_key_id,
            "key_path": str(s.kalshi_private_key_path) if s.kalshi_private_key_path else None,
        }

    async def _stream_merged(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Yields books from kalshi_ws_connections redundant connections, read and merged in a
        process of their own (reader.py), so the trading loop applies each change once.

        When the reader ends or cannot merge the connections, every book is invalidated and it
        starts over; after READER_TRIES failures within READER_WINDOW_S the client goes back to
        one connection on this loop until restarted.
        """
        books = {t: OrderBook(self.venue, t) for t in venue_market_ids}
        loop = asyncio.get_running_loop()
        if self.reader is None:
            self.reader = ReaderProcess(self._reader_config())
        reader = self.reader
        while not self.reader_off:
            gen = None
            try:
                gen = await reader.subscribe(list(books))
                while True:
                    await reader.wait(gen)
                    while reader.lines and gen == reader.gen:
                        kind, payload = reader.lines.popleft()
                        if kind == b"F":
                            book = apply_frame(books, orjson.loads(payload))
                            if book is not None:
                                yield book
                        elif kind == b"D":
                            invalidate_all(books)
                        else:
                            raise ClockBroken(payload.decode())
            except (OSError, KalshiFeedLost, ClockBroken) as exc:
                if gen is not None and gen != reader.gen:
                    return  # a newer stream of this client took the reader over
                invalidate_all(books)
                now = loop.time()
                self.reader_failures = [t for t in self.reader_failures
                                        if now - t < READER_WINDOW_S] + [now]
                self.reader_off = len(self.reader_failures) >= READER_TRIES
                log.error("kalshi.reader_failed", error=repr(exc),
                          one_connection=self.reader_off)
            finally:
                if gen is not None:
                    reader.unsubscribe(gen)
        await reader.aclose()
        async with contextlib.aclosing(self._stream_ws(venue_market_ids)) as stream:
            async for book in stream:
                yield book

    async def aclose(self) -> None:
        """Stops the keep-alive and the reader process, and closes the HTTP client."""
        await self.keepalive.stop()
        if self.reader is not None:
            await self.reader.aclose()
        await self._http.aclose()
