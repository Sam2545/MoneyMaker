from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import time
from collections import Counter, deque
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import orjson
import structlog
import websockets

from moneymaker.backoff import backoff_delay
from moneymaker.config import Settings, get_settings
from moneymaker.models import Market, MarketStatus, Side, Venue
from moneymaker.orderbook import OrderBook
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
from moneymaker.venues.base import DEADLINE_RENEW_S, collect_books, merge_streams
from moneymaker.venues.keepalive import ORDER_LIMITS, KeepAlive
from moneymaker.venues.polymarket_us.auth import PolymarketUSSigner
from moneymaker.venues.tls import ws_ssl, ws_ssl_for

log = structlog.get_logger(__name__)

GATEWAY_URL = "https://gateway.polymarket.us"
# Rate-limit tokens reads leave for orders: a first leg and its unwind.
ORDER_RESERVE = 2.0
API_URL = "https://api.polymarket.us"
WS_URL = "wss://api.polymarket.us/v1/ws/markets"
WS_PATH = "/v1/ws/markets"
PAGE_SIZE = 100
SUBSCRIBE_CHUNK = 50
MAX_MARKETS_PER_CONNECTION = 10 * SUBSCRIBE_CHUNK
HEARTBEAT_TIMEOUT_S = 30.0
KEEPALIVE_PATH = "/v1/account/balances"

ALLOWLIST = Allowlist("polymarket_us", [
    Endpoint("GET", "/v1/ws/markets"),
    Endpoint("GET", "/v1/ws/private"),
    Endpoint("GET", "/v1/account/balances"),
    Endpoint("GET", "/v1/portfolio/positions"),
    Endpoint("GET", "/v1/portfolio/activities"),
    Endpoint("GET", "/v1/orders/open"),
    Endpoint("GET", "/v1/order/{order_id}"),
    Endpoint("POST", "/v1/orders"),
    Endpoint("POST", "/v2/orders"),
    Endpoint("POST", "/v1/order/{order_id}/cancel"),
])
MAX_BLOCK_S = 4
_TIF = {
    TimeInForce.IOC: "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
    TimeInForce.FOK: "TIME_IN_FORCE_FILL_OR_KILL",
    TimeInForce.GTC: "TIME_IN_FORCE_GOOD_TILL_CANCEL",
}
_INTENT = {
    (Side.YES, Action.BUY): "ORDER_INTENT_BUY_LONG",
    (Side.YES, Action.SELL): "ORDER_INTENT_SELL_LONG",
    (Side.NO, Action.BUY): "ORDER_INTENT_BUY_SHORT",
    (Side.NO, Action.SELL): "ORDER_INTENT_SELL_SHORT",
}
FILL_TYPES = ("EXECUTION_TYPE_FILL", "EXECUTION_TYPE_PARTIAL_FILL")
TERMINAL_TYPES = (*FILL_TYPES, "EXECUTION_TYPE_CANCELED", "EXECUTION_TYPE_REJECTED",
                  "EXECUTION_TYPE_EXPIRED")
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


def _ns(v: str | None) -> int | None:
    """Returns a UTC ISO-8601 'Z' timestamp as integer nanoseconds since the epoch, or None.

    transactTime carries nanoseconds that datetime drops; two states of a market a few
    hundred nanoseconds apart must still compare in order.
    """
    if not v or not v.endswith("Z"):
        return None
    head, _, frac = v[:-1].partition(".")
    try:
        secs = int(datetime.fromisoformat(head + "+00:00").timestamp())
    except ValueError:
        return None
    return secs * 1_000_000_000 + int((frac + "000000000")[:9] or 0)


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
    book.exchange_ns = _ns(md.get("transactTime"))


def read_market_data(
    books: dict[str, OrderBook], md: dict[str, Any],
    skip: Callable[[str, str | None], bool] | None = None,
) -> OrderBook | None:
    """Applies a marketData payload to its market's book and returns the book, or None for a
    market not in books or a state skip(slug, transactTime) says is already known.

    Every payload is a full snapshot, so a skipped one leaves nothing behind: the next one
    replaces the whole book. Skipping before the levels are decoded saves that work for
    the states another connection already delivered.
    """
    slug = md.get("marketSlug", "")
    book = books.get(slug)
    if book is None:
        return None
    if skip is not None and skip(slug, md.get("transactTime")):
        return None
    apply_market_data(book, md)
    return book


def is_stale(current: OrderBook, incoming: OrderBook) -> bool:
    """Returns True when incoming holds no state newer than current: the same transactTime
    (PM resends a state unchanged on every socket) or an older one.

    An unsynced current book takes anything, so the first snapshot after every connection
    was down always lands. A state without a stamp is never called stale.
    """
    if not current.synced:
        return False
    if current.exchange_ns is not None and incoming.exchange_ns is not None:
        return incoming.exchange_ns <= current.exchange_ns
    if current.exchange_ts is not None and incoming.exchange_ts is not None:
        return incoming.exchange_ts <= current.exchange_ts
    return False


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


def order_body(req: OrderRequest, *, price_value: Decimal | None = None) -> dict[str, Any]:
    """Returns the POST /v1/orders body for req with the price sent in YES terms.

    price_value overrides the sent price, for probing how PM US reads short-intent prices.
    IOC and FOK orders block for up to MAX_BLOCK_S seconds for their executions, under PM's
    5-second stopgap.
    """
    sent = req.yes_price if price_value is None else price_value
    body: dict[str, Any] = {
        "marketSlug": req.market_id,
        "type": "ORDER_TYPE_LIMIT",
        "price": {"value": f"{sent:.4f}", "currency": "USD"},
        "quantity": float(req.contracts),
        "tif": _TIF[req.tif],
        "intent": _INTENT[(req.side, req.action)],
        "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC",
    }
    if req.tif is not TimeInForce.GTC:
        body["synchronousExecution"] = True
        body["maxBlockTime"] = str(MAX_BLOCK_S)
    return body


def _plain(x: Decimal) -> str:
    """Returns x as a plain decimal string without trailing zeros (0.4900 -> 0.49, 10 -> 10)."""
    s = f"{x.normalize():f}"
    return s


def order_body_v2(req: OrderRequest, *, price_value: Decimal | None = None) -> dict[str, Any]:
    """Returns the POST /v2/orders body for req.

    v2 quotes the YES book: buying YES or selling NO is a BID, selling YES or buying NO an ASK,
    each at the YES price (1 minus a NO price), so a NO buy becomes a YES ask. Positions net,
    so an ASK beyond the YES held opens a short (that is, buys NO). The request waits up to 5
    seconds for an IOC or FOK order's outcome; it has no synchronousExecution setting.
    """
    sent = req.yes_price if price_value is None else price_value
    bid = (req.side is Side.YES) == (req.action is Action.BUY)
    return {
        "marketSlug": req.market_id,
        "side": "BID" if bid else "ASK",
        "price": {"value": _plain(sent), "currency": "USD"},
        "quantity": _plain(req.contracts),
        "time_in_force": _TIF[req.tif],
    }


def _exec_ts(e: dict[str, Any]) -> datetime | None:
    """Returns an execution's time: v1's transactTime or v2's transact_time_ms."""
    if e.get("transactTime"):
        return _ts(e["transactTime"])
    ms = e.get("transact_time_ms")
    if ms is None:
        return None
    try:
        return datetime.fromtimestamp(int(ms) / 1000, UTC)
    except (TypeError, ValueError):
        return None


def parse_order_ack(req: OrderRequest, d: dict[str, Any]) -> OrderAck:
    """Converts a create-order response to an OrderAck from its execution reports.

    Raises OrderRejected when an execution reports a rejection, and OrderUnknown when an IOC
    or FOK order returned no terminal execution (v2's pending replies included). A GTC order
    with only a NEW execution (v2 replies with one; v1 with none) is resting.
    """
    order_id = d.get("id") or ""
    execs = d.get("executions") or []
    for e in execs:
        if e.get("type") == "EXECUTION_TYPE_REJECTED":
            raise OrderRejected(f"polymarket_us: rejected {e.get('orderRejectReason')}: "
                                f"{e.get('text', '')}", body=d)
    if req.tif is TimeInForce.GTC and not execs:
        return OrderAck(Venue.POLYMARKET_US, order_id, None, "accepted", None, None, None,
                        None, None, raw=d)
    if req.tif is not TimeInForce.GTC and not any(e.get("type") in TERMINAL_TYPES for e in execs):
        raise OrderUnknown("polymarket_us: no terminal execution within the block time",
                           order_id=order_id or None)
    fills = [e for e in execs if e.get("type") in FILL_TYPES]
    filled = sum((_amount(e.get("lastShares")) for e in fills), Decimal(0))
    notional = sum((_amount(e.get("lastShares")) * _amount(e.get("lastPx")) for e in fills),
                   Decimal(0))
    avg_yes = notional / filled if filled else None
    avg = None if avg_yes is None else avg_yes if req.side is Side.YES else 1 - avg_yes
    fee = sum((_amount(e.get("commissionNotionalCollected")) for e in fills), Decimal(0))
    last = execs[-1]
    resting = req.tif is TimeInForce.GTC and last.get("type") not in TERMINAL_TYPES[2:]
    remaining = max(req.contracts - filled, Decimal(0)) if resting else Decimal(0)
    return OrderAck(
        venue=Venue.POLYMARKET_US,
        order_id=order_id,
        client_order_id=None,
        status=ack_status(req.tif, req.contracts, filled, remaining),
        filled=filled,
        remaining=remaining,
        avg_price=avg,
        fee=fee if fills else None,
        exchange_ts=_exec_ts(last),
        raw=d,
    )


class PolymarketUSClient:
    venue = Venue.POLYMARKET_US

    def __init__(self, settings: Settings | None = None, *, rate_per_s: float = 5.0) -> None:
        """Creates the gateway and account HTTP clients, rate limiter, and a signer when keys
        are set.

        Orders go through the account client (_api), whose idle connections never expire on our
        side; the keep-alive (start_keepalive) tracks and reads on that client only.
        """
        self.settings = settings or get_settings()
        ws_ssl()  # built once here, not on the trading loop at the first connect
        # (order id, slug, send ns, reply ns) of recent orders, for private_ws.py.
        self.order_times: deque[tuple[str, str, int, int]] = deque(maxlen=200)
        timeout = self.settings.http_timeout_s
        self.keepalive = KeepAlive("polymarket_us", self._keepalive_read,
                                   self.settings.keepalive_s)
        http2 = self.settings.http2
        self._http = httpx.AsyncClient(base_url=GATEWAY_URL, timeout=timeout, limits=ORDER_LIMITS,
                                       http2=http2)
        self._api = httpx.AsyncClient(base_url=API_URL, timeout=timeout, limits=ORDER_LIMITS,
                                      event_hooks=self.keepalive.hooks(), http2=http2)
        # Orders and reads share PM's request limit. Reads leave ORDER_RESERVE tokens in the
        # bucket and orders go ahead of waiting reads, so a position check (3 reads) or a
        # market listing never makes an order wait.
        self._limiter = TokenBucket(rate=rate_per_s, capacity=rate_per_s)
        s = self.settings
        self.signer = None
        self.ws_first: Counter[int] = Counter()
        """States each connection delivered first, by connection index (redundant streams)."""
        self.ws_dropped = 0
        """States dropped as duplicates or older than one already applied."""
        if s.polymarket_us_key_id and s.polymarket_us_secret_key:
            secret = s.polymarket_us_secret_key.get_secret_value()
            self.signer = PolymarketUSSigner(s.polymarket_us_key_id, secret)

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
        """Sends one signed balance GET to the order host, without retries.

        Returns False without sending when no rate-limit token is free at once, so it never
        waits in the limiter ahead of an order.
        """
        assert self.signer is not None
        ALLOWLIST.check("GET", KEEPALIVE_PATH)
        if not self._limiter.try_acquire(reserve=ORDER_RESERVE):
            return False
        headers = self.signer.headers("GET", KEEPALIVE_PATH)
        resp = await self._api.get(KEEPALIVE_PATH, headers=headers,
                                   timeout=self.settings.order_timeout_s)
        resp.raise_for_status()
        return True

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Sends a rate-limited GET to the public gateway and returns the JSON body.
        Retries 429 and 5xx responses with backoff, up to 5 times.
        """
        for attempt in itertools.count():
            await self._limiter.acquire(reserve=ORDER_RESERVE)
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
            await self._limiter.acquire(reserve=ORDER_RESERVE)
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

    async def _send(self, path: str, body: dict[str, Any], *, cancel: bool = False
                    ) -> dict[str, Any]:
        """Sends one signed order write with no retries and returns the JSON body.

        Raises OrderNotSent when trading is off (except for cancels), keys are missing, the path
        is not allowlisted or the connection never opened; OrderRejected on 4xx; OrderUnknown on
        timeouts, dropped connections and 5xx.
        """
        if not cancel:
            require_live(self.settings.live_trading, self.venue)
        if self.signer is None:
            raise OrderNotSent("polymarket_us: order writes require API keys")
        ALLOWLIST.check("POST", path)
        await self._limiter.acquire_first()
        headers = self.signer.headers("POST", path)
        try:
            resp = await self._api.post(path, json=body, headers=headers,
                                        timeout=self.settings.order_timeout_s + MAX_BLOCK_S)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise OrderNotSent(f"polymarket_us: could not connect: {exc!r}") from exc
        except httpx.HTTPError as exc:
            raise OrderUnknown(f"polymarket_us: no response to POST {path}: {exc!r}") from exc
        if resp.status_code >= 500:
            raise OrderUnknown(f"polymarket_us: {resp.status_code} on POST {path}")
        if resp.status_code >= 400:
            try:
                err: Any = resp.json()
            except ValueError:
                err = resp.text[:500]
            raise OrderRejected(f"polymarket_us: {resp.status_code} {err}",
                                status=resp.status_code, body=err)
        # orjson parses the reply several times faster than the stdlib (resp.json()).
        return orjson.loads(resp.content) if resp.content else {}

    async def place_order(
        self, req: OrderRequest, *, price_value: Decimal | None = None
    ) -> OrderAck:
        """Places a limit order and returns the venue's answer.

        NO-side orders are refused until PM_SHORT_PRICE_VERIFIED is set, unless price_value
        is given by the price probe. The endpoint follows PM_ORDER_API (order_request).
        """
        if req.venue is not Venue.POLYMARKET_US:
            raise ValueError("not a Polymarket US order")
        verified = self.settings.pm_short_price_verified
        if req.side is Side.NO and price_value is None and not verified:
            raise OrderNotSent("polymarket_us: NO-side orders need PM_SHORT_PRICE_VERIFIED=true; "
                               "run `moneymaker probe-pm-short` first")
        path, body = self.order_request(req, price_value=price_value)
        sent = time.time_ns()
        data = await self._send(path, body)
        # Two clock reads and an append, for the private websocket's measuring thread
        # (private_ws.py), which compares its order updates with this reply off this loop.
        self.order_times.append((data.get("id") or "", req.market_id, sent, time.time_ns()))
        return parse_order_ack(req, data)

    def order_request(self, req: OrderRequest, *, price_value: Decimal | None = None
                      ) -> tuple[str, dict[str, Any]]:
        """Returns the create-order path and body for req under PM_ORDER_API.

        A price_value (the NO-price probe, which tests how v1 reads short-intent prices) always
        goes to v1.
        """
        if self.settings.pm_order_api == "v2" and price_value is None:
            return "/v2/orders", order_body_v2(req)
        return "/v1/orders", order_body(req, price_value=price_value)

    async def cancel_order(self, order_id: str, slug: str) -> None:
        """Cancels a resting order."""
        await self._send(f"/v1/order/{order_id}/cancel", {"marketSlug": slug}, cancel=True)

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

    async def get_market(self, slug: str) -> Market | None:
        """Returns one market by slug from the public gateway, or None."""
        data = await self._get("/v1/markets", {"slug": slug})
        found = [m for m in data.get("markets") or [] if m.get("slug") == slug]
        return parse_market(found[0]) if found else None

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
        return self._stream_sharded(venue_market_ids,
                                    copies=max(1, self.settings.pm_ws_connections))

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

    def _stream_sharded(
        self, venue_market_ids: Sequence[str], copies: int = 1
    ) -> AsyncIterator[OrderBook]:
        """Returns one merged stream over shards of at most MAX_MARKETS_PER_CONNECTION markets,
        each shard read over copies redundant connections."""
        ids = list(venue_market_ids)
        chunks = [ids[i : i + MAX_MARKETS_PER_CONNECTION]
                  for i in range(0, len(ids), MAX_MARKETS_PER_CONNECTION)] or [[]]
        if copies <= 1:
            return merge_streams([self._stream_ws(c) for c in chunks])
        return merge_streams([self._stream_redundant(c, copies) for c in chunks])

    async def _stream_redundant(
        self, venue_market_ids: Sequence[str], copies: int
    ) -> AsyncIterator[OrderBook]:
        """Reads the same markets over several connections and yields only news.

        Each connection keeps its own books; this stream yields one shared book per market,
        which takes a connection's state only when its transactTime is newer than the state
        already applied. A duplicate or a late, older state from the slower connection is
        dropped, so the consumer sees each state once, from whichever connection had it first.
        One connection reconnecting leaves the shared books alone; they are invalidated only
        while every connection is down. Every connect, the first and each reconnect, takes the
        next free slot at least pm_ws_stagger_s after the one before: connection i first
        connects i * pm_ws_stagger_s after the first, and when PM drops several at once (its
        servers restart with code 1001, often taking two sockets in the same second) the first
        back reconnects after its backoff and the rest follow pm_ws_stagger_s apart, so their
        handshakes, and the drops that follow them, never line up.
        """
        shared = {slug: OrderBook(self.venue, slug) for slug in venue_market_ids}
        up = [False] * copies
        queue: asyncio.Queue[Any] = asyncio.Queue()
        stagger = self.settings.pm_ws_stagger_s
        loop = asyncio.get_running_loop()
        next_slot = loop.time()

        async def take_slot() -> None:
            """Waits for the next connect slot, then holds the one after for the others."""
            nonlocal next_slot
            now = loop.time()
            at = max(now, next_slot)
            next_slot = at + stagger
            if at > now:
                await asyncio.sleep(at - now)

        def on_state(conn: int, is_up: bool) -> None:
            """Records a connection going up or down; invalidates when none is left."""
            up[conn] = is_up
            if not any(up):
                for book in shared.values():
                    book.invalidate()

        def known(slug: str, transact: str | None) -> bool:
            """Returns True, and counts a drop, when the shared book already holds the state
            stamped transact or a newer one: what is_stale would say after decoding it."""
            out = shared.get(slug)
            if out is None or not out.synced or out.exchange_ns is None:
                return False
            ns = _ns(transact)
            if ns is None or ns > out.exchange_ns:
                return False
            self.ws_dropped += 1
            return True

        async def pump(conn: int) -> None:
            """Applies one connection's newer states to the shared books and queues them."""
            try:
                source = self._stream_ws(venue_market_ids, conn=conn,
                                         on_state=lambda u: on_state(conn, u), skip=known,
                                         before_connect=take_slot)
                async with contextlib.aclosing(source) as stream:
                    async for book in stream:
                        out = shared.get(book.venue_market_id)
                        if out is None:
                            continue
                        if is_stale(out, book):
                            self.ws_dropped += 1
                            continue
                        # The connection's book is refilled whole by its next snapshot,
                        # so the shared book can take its levels instead of copying them.
                        out.take(book)
                        out.exchange_ns = book.exchange_ns
                        self.ws_first[conn] += 1
                        queue.put_nowait(out)
            except Exception as exc:
                queue.put_nowait(exc)

        tasks = [asyncio.create_task(pump(i)) for i in range(copies)]
        try:
            while True:
                item = await queue.get()
                if isinstance(item, Exception):
                    raise item
                yield item
        finally:
            for t in tasks:
                t.cancel()
            for t in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t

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

    async def _stream_ws(
        self, venue_market_ids: Sequence[str], *, conn: int = 0,
        on_state: Callable[[bool], None] | None = None,
        skip: Callable[[str, str | None], bool] | None = None,
        before_connect: Callable[[], Awaitable[None]] | None = None,
    ) -> AsyncIterator[OrderBook]:
        """Subscribes to market data and yields each book on every full snapshot.
        Reconnects with backoff on disconnect or heartbeat timeout. on_state hears True once
        subscribed and False on each disconnect; conn only labels the log lines. before_connect,
        when given, is awaited before every connect (the redundant stream's connect slots). A
        snapshot skip(slug, transactTime) returns True for is passed over without being decoded.
        """
        assert self.signer is not None
        books = {slug: OrderBook(self.venue, slug) for slug in venue_market_ids}
        slugs = list(venue_market_ids)
        attempt = 0
        loop = asyncio.get_running_loop()
        while True:
            try:
                if before_connect is not None:
                    await before_connect()
                async with websockets.connect(
                    WS_URL,
                    ssl=ws_ssl_for(WS_URL),
                    additional_headers=self._ws_headers(),
                    ping_interval=self.settings.ws_ping_interval_s,
                    max_size=None,
                    # Messages are small and frequent: inflating each one cost more CPU than
                    # the bandwidth it saved.
                    compression=None,
                ) as ws:
                    for i in range(0, len(slugs), SUBSCRIBE_CHUNK):
                        await ws.send(json.dumps({"subscribe": {
                            "requestId": f"md-{i}",
                            "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA",
                            "marketSlugs": slugs[i : i + SUBSCRIBE_CHUNK],
                        }}))
                    log.info("polymarket_us.ws_subscribed", markets=len(slugs), conn=conn)
                    if on_state is not None:
                        on_state(True)
                    # One deadline for the connection, pushed forward at most every
                    # DEADLINE_RENEW_S, instead of a timer created and cancelled per message.
                    async with asyncio.timeout(HEARTBEAT_TIMEOUT_S) as deadline:
                        renewed = loop.time()
                        while True:
                            raw = await ws.recv()
                            now = loop.time()
                            if now - renewed >= DEADLINE_RENEW_S:
                                deadline.reschedule(now + HEARTBEAT_TIMEOUT_S)
                                renewed = now
                            attempt = 0
                            msg = orjson.loads(raw)
                            if "error" in msg:
                                log.error("polymarket_us.ws_error", msg=msg)
                                continue
                            md = msg.get("marketData")
                            if not md:
                                continue
                            book = read_market_data(books, md, skip)
                            if book is not None:
                                yield book
            except (OSError, TimeoutError, websockets.WebSocketException) as exc:
                delay = backoff_delay(attempt, cap=self.settings.reconnect_max_backoff_s)
                log.warning("polymarket_us.ws_reconnect", error=repr(exc), delay=round(delay, 2),
                            conn=conn)
                for book in books.values():
                    book.invalidate()
                if on_state is not None:
                    on_state(False)
                attempt += 1
                await asyncio.sleep(delay)

    def _ws_headers(self) -> dict[str, str]:
        """Returns signed headers for the market WebSocket, checking it is allowlisted."""
        assert self.signer is not None
        ALLOWLIST.check("GET", WS_PATH)
        return self.signer.headers("GET", WS_PATH)

    async def aclose(self) -> None:
        """Stops the keep-alive and closes the underlying HTTP clients."""
        await self.keepalive.stop()
        await self._http.aclose()
        await self._api.aclose()
