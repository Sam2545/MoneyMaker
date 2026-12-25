from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import time
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse

import httpx
import orjson
import structlog
import websockets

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
from moneymaker.venues.base import DEADLINE_RENEW_S, collect_books
from moneymaker.venues.kalshi.auth import KalshiSigner
from moneymaker.venues.keepalive import ORDER_LIMITS, KeepAlive
from moneymaker.venues.tls import ws_ssl, ws_ssl_for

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
WS_ALLOWLIST = Allowlist("kalshi-ws", [Endpoint("GET", "/trade-api/ws/v2")])
KALSHI_WS_CLOSE_TIMEOUT_S = 1.0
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


class KalshiSeqGap(Exception):
    pass


class KalshiFeedLost(Exception):
    """The WebSocket is open but its book feed has stopped: a subscription error or silence."""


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


PUMP_SLICE_S = 0.001
RELAY_CHECK_S = 0.5
RELAY_SILENCE_S = 3.0
"""A relay connection silent this long (the relay pings every second) is dropped."""
RELAY_RETRY_S = 2.0
"""How long one connection of the redundant book stream may read before yielding the loop."""


def read_frame(frame: dict[str, Any], books: dict[str, OrderBook],
               last_seq: dict[int, int]) -> tuple[OrderBook, int | None] | None:
    """Applies one decoded orderbook frame to books and returns (book, ts_ms): ts_ms is the
    delta's Kalshi stamp, None for a snapshot. Returns None for a frame that changed no book.
    Raises KalshiFeedLost on a subscription error and KalshiSeqGap on a missed sequence."""
    kind = frame.get("type")
    if kind == "error":
        log.error("kalshi.ws_error", frame=frame)
        if frame.get("sid") is not None:
            raise KalshiFeedLost(f"subscription error: {frame.get('msg')}")
        return None
    if kind not in ("orderbook_snapshot", "orderbook_delta"):
        return None
    sid, seq = frame.get("sid"), frame.get("seq")
    if sid is not None and seq is not None:
        prev = last_seq.get(sid)
        if prev is not None and seq != prev + 1:
            raise KalshiSeqGap(f"sid {sid}: expected {prev + 1}, got {seq}")
        last_seq[sid] = seq
    msg = frame["msg"]
    book = books.get(msg.get("market_ticker", ""))
    if book is None:
        return None
    if kind == "orderbook_snapshot":
        load_bids(book, msg.get("yes_dollars_fp"), msg.get("no_dollars_fp"))
        return book, None
    if not book.synced:
        return None
    apply_ws_delta(book, msg)
    return book, msg.get("ts_ms")


def next_mark(old: tuple[int, int] | None, ts: int | None) -> tuple[int, int]:
    """Returns a connection's mark for a market after a frame: (ts_ms of its last delta, how
    many deltas of that millisecond it applied). A snapshot marks (-1, 0), older than any
    stamped state. The count is 0 through the first millisecond after a snapshot, which may
    already hold some of that millisecond's deltas: such a mark is never ahead of a counted
    one of the same millisecond, and counts as unreliable (relay.py sends a whole book rather
    than a delta when following it)."""
    if ts is None:
        return (-1, 0)
    if old is None or old[0] == -1:
        return (ts, 0)
    if old[0] == ts:
        return (ts, old[1] + 1) if old[1] else old
    return (ts, 1)


class Follower:
    """Per market, follows whichever of several connections holds the newest book.

    Each connection keeps its own complete books (its snapshot plus its own deltas). A
    connection's state is marked by next_mark(): Kalshi's ts_ms of its last delta, then how
    many deltas of that millisecond it has applied; a snapshot marks it synced but older than
    any stamped state. saw() hands out a book only when its connection is the one followed
    or has just moved ahead of it; lost() moves the markets a dropped connection led to the
    freshest other synced book at once, handing it out, and leaves a market with none
    unled.
    """

    def __init__(self, venue: Venue, ids: Sequence[str], copies: int,
                 out: Callable[[OrderBook], None]) -> None:
        """Creates each connection's books; out receives every book handed out."""
        self.books = [{t: OrderBook(venue, t) for t in ids} for _ in range(copies)]
        self.fresh: list[dict[str, tuple[int, int]]] = [{} for _ in range(copies)]
        self.lead: dict[str, int] = {}
        self.first = [0] * copies  # books each connection handed out
        self.out = out

    def saw(self, conn: int, book: OrderBook, ts: int | None, raw: Any = None) -> None:
        """Records that conn applied a frame to book (ts: the delta's ts_ms, None for a
        snapshot; raw: the frame's bytes, for the relay) and hands the book out when conn
        now holds the newest state."""
        t = book.venue_market_id
        mine = self.fresh[conn]
        mine[t] = mark = next_mark(mine.get(t), ts)
        at = self.lead.get(t)
        if at == conn or at is None or not self.books[at][t].synced or mark > self.fresh[at].get(
                t, (-1, 0)):
            self.lead[t] = conn
            self.first[conn] += 1
            self.out(book)

    def lost(self, conn: int) -> None:
        """Moves each market conn led to the freshest other synced book, handing it out."""
        self.fresh[conn].clear()
        for t, at in list(self.lead.items()):
            if at != conn:
                continue
            others = [i for i in range(len(self.books))
                      if i != conn and self.books[i][t].synced]
            if not others:
                del self.lead[t]
                continue
            best = max(others, key=lambda i: self.fresh[i].get(t, (-1, 0)))
            self.lead[t] = best
            self.out(self.books[best][t])


async def _drain(queue: asyncio.Queue, tasks: list[asyncio.Task]) -> AsyncIterator[Any]:
    """Yields the queue's items until one is an exception, which it raises; cancels tasks
    when the consumer stops."""
    try:
        while True:
            item = await queue.get()
            if isinstance(item, Exception):
                raise item
            yield item
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task


class KalshiClient:
    venue = Venue.KALSHI

    def __init__(self, settings: Settings | None = None) -> None:
        """Creates the HTTP client and rate limiter, plus a signer when key settings are present.

        Reads and orders share one client whose idle connections never expire on our side; the
        keep-alive (start_keepalive) stops Kalshi closing them.
        """
        self.settings = settings or get_settings()
        # Per connection of the redundant book stream, how many books it delivered first.
        self.ws_first: list[int] = []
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
        copies = max(1, self.settings.kalshi_ws_connections)
        if self.settings.kalshi_ws_client == "relay":
            return self._stream_relay(venue_market_ids)
        if self.settings.kalshi_ws_client == "picows":
            return self._stream_picows(venue_market_ids, copies)
        if copies > 1:
            return self._stream_redundant(venue_market_ids, copies)
        return self._stream_ws(venue_market_ids)

    async def snapshot_books(
        self, venue_market_ids: Sequence[str], timeout_s: float = 30.0
    ) -> dict[str, OrderBook]:
        """Returns one book per market from a single WebSocket subscription.

        Markets with no snapshot before timeout_s are left out. Requires API keys.
        """
        ids = sorted(set(venue_market_ids))
        if not ids:
            return {}
        if self.signer is None:
            raise RuntimeError(
                "Kalshi WebSocket requires KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH"
            )
        # One connection: a one-off snapshot gains nothing from the redundant stream.
        return await collect_books(self._stream_ws(ids), ids, timeout_s, "kalshi")

    async def _stream_ws(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Subscribes to orderbook_delta over one connection and yields each book on change.
        Reconnects with backoff on disconnect or sequence gap.
        """
        async for book, _ in self._conn_ws(venue_market_ids):
            yield book

    async def _stream_redundant(
        self, venue_market_ids: Sequence[str], copies: int
    ) -> AsyncIterator[OrderBook]:
        """Reads the same markets over several connections and yields each market's freshest
        book.

        Kalshi sends changes, not whole books, so each connection keeps its own complete book
        per market (its snapshot plus its own deltas, checked by its own sequence numbers).
        Per market, the stream follows the connection whose book holds the newest state:
        Kalshi's ts_ms of its last delta, then how many deltas of that millisecond it has
        applied. A delta that leaves its connection behind the one followed is applied to that
        connection's book but not yielded, so the consumer sees a book only when it moved
        forward. Kalshi delivers to connections at different times: in a 9-minute test of 6
        (2026-12-25), when one connection was over 150 ms late, the first of the six had the
        same delta a median 105 ms after Kalshi stamped it, against 247 ms. When the followed
        connection drops, the stream switches to the freshest other synced book at once; the
        consumer's book goes unsynced only while every connection is down. Connection i
        first connects i * kalshi_ws_stagger_s after the first.
        """
        queue: asyncio.Queue[Any] = asyncio.Queue()
        follow = Follower(self.venue, venue_market_ids, copies, queue.put_nowait)
        self.ws_first = follow.first
        stagger = self.settings.kalshi_ws_stagger_s

        async def pump(conn: int) -> None:
            """Applies one connection's frames to its books and queues each market's book when
            this connection holds its newest state."""
            try:
                if conn and stagger > 0:
                    await asyncio.sleep(conn * stagger)
                source = self._conn_ws(venue_market_ids, books=follow.books[conn],
                                       on_lost=lambda: follow.lost(conn), conn=conn)
                started = time.perf_counter()
                async with contextlib.aclosing(source) as stream:
                    async for book, ts in stream:
                        # A connection reading a buffered burst never waits on its socket, so
                        # it lets the loop run every PUMP_SLICE_S: six of them draining at
                        # once otherwise held the loop 10-34 ms (2026-12-25).
                        if time.perf_counter() - started >= PUMP_SLICE_S:
                            await asyncio.sleep(0)
                            started = time.perf_counter()
                        follow.saw(conn, book, ts)
            except Exception as exc:
                queue.put_nowait(exc)

        tasks = [asyncio.create_task(pump(i)) for i in range(copies)]
        async for item in _drain(queue, tasks):
            yield item

    async def _stream_picows(
        self, venue_market_ids: Sequence[str], copies: int
    ) -> AsyncIterator[OrderBook]:
        """The redundant book stream (as _stream_redundant) over picows connections.

        picows parses frames in C and calls on_ws_frame for each one inside the socket's read
        callback, so a frame is decoded and applied there with no task switch, future or
        async generator step per message; only a book that moved forward reaches the queue.
        One connection behaves as the plain stream. Each connection reconnects on its own with
        backoff after a disconnect, a sequence gap, a subscription error or kalshi_ws_silence_s
        without a frame; picows pings when idle and answers pings itself.
        """
        queue: asyncio.Queue[Any] = asyncio.Queue()
        follow = Follower(self.venue, venue_market_ids, copies, queue.put_nowait)
        self.ws_first = follow.first
        tasks = self.picows_connections(venue_market_ids, follow)
        async for item in _drain(queue, tasks):
            yield item

    async def _stream_relay(self, venue_market_ids: Sequence[str]) -> AsyncIterator[OrderBook]:
        """Reads the books from the Kalshi relay (venues/kalshi/relay.py), falling back to one
        direct connection while the relay is unreachable or silent.

        Messages are decoded and applied in the socket's read callback; each changed book is
        queued for the consumer. The relay pings every second: RELAY_SILENCE_S without a
        message ends the connection. While the relay is down the direct connection's books
        are yielded; once the relay has every market synced again, the direct connection is
        stopped, its books invalidated and the relay's books yielded at once, so the consumer
        never holds a book nothing updates.
        """
        from moneymaker.venues.kalshi.relay import Frames, apply_message, encode

        ids = list(venue_market_ids)
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        books = {t: OrderBook(self.venue, t) for t in ids}
        direct_books = {t: OrderBook(self.venue, t) for t in ids}
        direct: asyncio.Task | None = None
        path = self.settings.kalshi_relay_socket

        async def run_direct() -> None:
            """Feeds the direct connection's books to the queue."""
            try:
                async for book, _ in self._conn_ws(ids, books=direct_books, conn=-1):
                    queue.put_nowait(book)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                queue.put_nowait(exc)

        def start_direct() -> None:
            """Starts the direct connection if it is not running."""
            nonlocal direct
            if direct is None:
                log.warning("kalshi.relay_fallback", path=path)
                direct = asyncio.create_task(run_direct())

        def stop_direct() -> None:
            """Stops the direct connection and hands out the relay's books instead."""
            nonlocal direct
            if direct is None:
                return
            direct.cancel()
            direct = None
            for book in direct_books.values():
                book.invalidate()
            for book in books.values():
                queue.put_nowait(book)
            log.info("kalshi.relay_resumed", path=path)

        class Reader(asyncio.Protocol):
            """Applies the relay's messages to the books."""

            def __init__(self) -> None:
                """Starts with nothing read."""
                self.frames = Frames()
                self.seen = loop.time()
                self.closed = loop.create_future()

            def connection_made(self, transport: asyncio.BaseTransport) -> None:
                """Subscribes to the markets."""
                transport.write(encode(orjson.dumps({"subscribe": ids})))  # type: ignore[attr-defined]

            def data_received(self, data: bytes) -> None:
                """Applies each complete message."""
                self.seen = loop.time()
                for payload in self.frames.feed(data):
                    book = apply_message(books, payload)
                    if book is None:
                        continue
                    if direct is not None:
                        # On the direct connection still: switch once the relay has every
                        # market synced again.
                        if all(b.synced for b in books.values()):
                            stop_direct()
                        continue
                    queue.put_nowait(book)

            def connection_lost(self, exc: Exception | None) -> None:
                """Marks the connection closed."""
                if not self.closed.done():
                    self.closed.set_result(exc)

        async def run_relay() -> None:
            """Keeps the relay connection open, falling back to the direct one meanwhile."""
            while True:
                transport = None
                try:
                    transport, reader = await loop.create_unix_connection(Reader, path)
                    while not reader.closed.done():
                        await asyncio.sleep(RELAY_CHECK_S)
                        if loop.time() - reader.seen > RELAY_SILENCE_S:
                            log.warning("kalshi.relay_silent", path=path)
                            transport.close()
                            break
                except (OSError, ConnectionError) as exc:
                    log.warning("kalshi.relay_unreachable", path=path, error=repr(exc)[:200])
                finally:
                    if transport is not None:
                        transport.close()
                for book in books.values():
                    book.invalidate()
                start_direct()
                await asyncio.sleep(RELAY_RETRY_S)

        tasks = [asyncio.create_task(run_relay())]
        try:
            async for item in _drain(queue, tasks):
                yield item
        finally:
            if direct is not None:
                direct.cancel()

    def picows_connections(self, venue_market_ids: Sequence[str],
                           follow: Follower) -> list[asyncio.Task]:
        """Starts one task per connection of follow, each keeping a picows connection
        subscribed to the markets and handing every frame it applies to follow.saw."""
        from picows import WSListener, WSMsgType, ws_connect

        assert self.signer is not None
        settings = self.settings
        copies = len(follow.books)
        ws_url = settings.kalshi_ws_url
        ws_path = urlparse(ws_url).path
        WS_ALLOWLIST.check("GET", ws_path)
        subscribe = orjson.dumps({"id": 1, "cmd": "subscribe", "params": {
            "channels": ["orderbook_delta"], "market_tickers": list(venue_market_ids)}})
        loop = asyncio.get_running_loop()

        class Listener(WSListener):  # type: ignore[misc]
            """Applies one connection's frames to its books."""

            def __init__(self, conn: int) -> None:
                """Starts with no frames read."""
                self.conn, self.books = conn, follow.books[conn]
                self.last_seq: dict[int, int] = {}
                self.seen = loop.time()
                self.frames = 0
                self.error: BaseException | None = None
                self.parts: list[bytes] = []

            def on_ws_frame(self, transport: Any, frame: Any) -> None:
                """Decodes and applies a text frame; ends the connection on a feed problem."""
                self.seen = loop.time()
                kind = frame.msg_type
                if kind == WSMsgType.TEXT or kind == WSMsgType.CONTINUATION:
                    if not frame.fin or self.parts:
                        self.parts.append(frame.get_payload_as_bytes())
                        if not frame.fin:
                            return
                        data: Any = b"".join(self.parts)
                        self.parts = []
                    else:
                        data = frame.get_payload_as_memoryview()
                    try:
                        got = read_frame(orjson.loads(data), self.books, self.last_seq)
                    except Exception as exc:
                        self.error = exc
                        transport.disconnect()
                        return
                    self.frames += 1
                    if got is not None:
                        follow.saw(self.conn, got[0], got[1], data)
                elif kind == WSMsgType.CLOSE:
                    self.error = KalshiFeedLost(f"closed by Kalshi: {frame.get_close_code()}")
                    transport.disconnect()

        async def run(conn: int) -> None:
            """Keeps one connection subscribed, reconnecting with backoff."""
            attempt = 0
            if conn and settings.kalshi_ws_stagger_s > 0:
                await asyncio.sleep(conn * settings.kalshi_ws_stagger_s)
            while True:
                transport = listener = None
                try:
                    transport, listener = await ws_connect(
                        lambda: Listener(conn), ws_url, ssl_context=ws_ssl_for(ws_url),
                        extra_headers=self.signer.headers("GET", ws_path),
                        enable_auto_ping=True,
                        auto_ping_idle_timeout=settings.ws_ping_interval_s,
                        auto_ping_reply_timeout=settings.ws_ping_interval_s,
                        websocket_handshake_timeout=10)
                    transport.send(WSMsgType.TEXT, subscribe)
                    while not transport.is_disconnected:
                        await asyncio.sleep(1.0)
                        if listener.frames:
                            attempt = 0
                        if loop.time() - listener.seen > settings.kalshi_ws_silence_s:
                            listener.error = KalshiFeedLost(
                                f"no frame for {settings.kalshi_ws_silence_s:g} s")
                            transport.disconnect()
                    raise listener.error or KalshiFeedLost("disconnected")
                except asyncio.CancelledError:
                    if transport is not None:
                        transport.disconnect()
                    raise
                except Exception as exc:
                    delay = backoff_delay(attempt, cap=settings.reconnect_max_backoff_s)
                    log.warning("kalshi.ws_reconnect", error=repr(exc)[:200],
                                delay=round(delay, 2), conn=conn, client="picows")
                    for book in follow.books[conn].values():
                        book.invalidate()
                    follow.lost(conn)
                    attempt += 1
                    await asyncio.sleep(delay)

        return [asyncio.create_task(run(i)) for i in range(copies)]

    async def _conn_ws(
        self, venue_market_ids: Sequence[str], *, books: dict[str, OrderBook] | None = None,
        on_lost: Callable[[], None] | None = None, conn: int = 0,
    ) -> AsyncIterator[tuple[OrderBook, int | None]]:
        """Subscribes to orderbook_delta over one connection and yields (book, ts_ms) on each
        change: ts_ms is the delta's Kalshi stamp, None for a snapshot. Reconnects with
        backoff on disconnect or sequence gap, invalidating the books and calling on_lost.
        """
        assert self.signer is not None
        if books is None:
            books = {t: OrderBook(self.venue, t) for t in venue_market_ids}
        silence_s = self.settings.kalshi_ws_silence_s
        ws_url = self.settings.kalshi_ws_url
        ws_path = urlparse(ws_url).path
        WS_ALLOWLIST.check("GET", ws_path)
        attempt = 0
        loop = asyncio.get_running_loop()
        while True:
            last_seq: dict[int, int] = {}
            try:
                async with websockets.connect(
                    ws_url,
                    ssl=ws_ssl_for(ws_url),
                    additional_headers=self.signer.headers("GET", ws_path),
                    ping_interval=self.settings.ws_ping_interval_s,
                    max_size=None,
                    # Kalshi sometimes never answers the close handshake; the default 10 s
                    # wait only delays freeing the old socket.
                    close_timeout=KALSHI_WS_CLOSE_TIMEOUT_S,
                    # Messages are small and frequent: inflating each one cost more CPU than
                    # the bandwidth it saved.
                    compression=None,
                ) as ws:
                    await ws.send(json.dumps({
                        "id": 1,
                        "cmd": "subscribe",
                        "params": {"channels": ["orderbook_delta"], "market_tickers": list(books)},
                    }))
                    renew_s = min(DEADLINE_RENEW_S, silence_s / 4)
                    try:
                        # One deadline for the connection, pushed forward at most every
                        # renew_s, instead of a timer created and cancelled per message.
                        async with asyncio.timeout(silence_s) as deadline:
                            renewed = loop.time()
                            while True:
                                raw = await ws.recv()
                                now = loop.time()
                                if now - renewed >= renew_s:
                                    deadline.reschedule(now + silence_s)
                                    renewed = now
                                frame = orjson.loads(raw)
                                kind = frame.get("type")
                                if kind == "error":
                                    log.error("kalshi.ws_error", frame=frame)
                                    if frame.get("sid") is not None:
                                        # A subscription-level error (such as code 25, buffer
                                        # overflow) ends that subscription's deltas while the
                                        # socket stays open.
                                        raise KalshiFeedLost(
                                            f"subscription error: {frame.get('msg')}")
                                    continue
                                if kind not in ("orderbook_snapshot", "orderbook_delta"):
                                    continue
                                sid, seq = frame.get("sid"), frame.get("seq")
                                if sid is not None and seq is not None:
                                    prev = last_seq.get(sid)
                                    if prev is not None and seq != prev + 1:
                                        raise KalshiSeqGap(
                                            f"sid {sid}: expected {prev + 1}, got {seq}")
                                    last_seq[sid] = seq
                                msg = frame["msg"]
                                book = books.get(msg.get("market_ticker", ""))
                                if book is None:
                                    continue
                                if kind == "orderbook_snapshot":
                                    load_bids(book, msg.get("yes_dollars_fp"),
                                              msg.get("no_dollars_fp"))
                                    ts_ms = None
                                elif book.synced:
                                    apply_ws_delta(book, msg)
                                    ts_ms = msg.get("ts_ms")
                                else:
                                    continue
                                attempt = 0
                                yield book, ts_ms
                    except TimeoutError:
                        raise KalshiFeedLost(f"no frame for {silence_s:g} s") from None
            except (OSError, TimeoutError, websockets.WebSocketException, KalshiSeqGap,
                    KalshiFeedLost) as exc:
                delay = backoff_delay(attempt, cap=self.settings.reconnect_max_backoff_s)
                log.warning("kalshi.ws_reconnect", error=repr(exc), delay=round(delay, 2),
                            conn=conn)
                for book in books.values():
                    book.invalidate()
                if on_lost is not None:
                    on_lost()
                attempt += 1
                await asyncio.sleep(delay)

    async def aclose(self) -> None:
        """Stops the keep-alive and closes the underlying HTTP client."""
        await self.keepalive.stop()
        await self._http.aclose()
