from __future__ import annotations

import argparse
import asyncio
import logging
from collections.abc import Sequence
from pathlib import Path

import structlog

from moneymaker.models import Side, Venue
from moneymaker.orderbook import OrderBook
from moneymaker.orders import OrderNotSent, OrderRejected, OrderUnknown
from moneymaker.venues.base import VenueClient
from moneymaker.venues.kalshi.client import KalshiClient
from moneymaker.venues.polymarket_us.client import PolymarketUSClient


def make_client(venue: Venue) -> VenueClient:
    """Returns the market data client for the given venue."""
    return KalshiClient() if venue is Venue.KALSHI else PolymarketUSClient()


def fmt_top(book: OrderBook) -> str:
    """Formats a book's best YES bid, best YES ask, and implied NO ask as one line."""
    bid, ask = book.best_bid(), book.best_ask()
    no_ask = book.walk(Side.NO, book.yes_bids[bid[0]]).avg_price if bid else None
    b = f"{bid[0]:.4f} x {bid[1]:>8}" if bid else "    -    x        -"
    a = f"{ask[0]:.4f} x {ask[1]:>8}" if ask else "    -    x        -"
    n = f"{no_ask:.4f}" if no_ask is not None else "  -   "
    return f"{book.venue_market_id:<48} YES bid {b} | YES ask {a} | NO ask {n}"


async def cmd_markets(venue: Venue, limit: int) -> None:
    """Prints open markets for a venue with their close date and title."""
    client = make_client(venue)
    try:
        for m in await client.list_markets(limit=limit):
            close = m.close_time.date().isoformat() if m.close_time else "?"
            print(f"{m.venue_market_id:<48} {close}  {m.title[:90]}")
    finally:
        await client.aclose()


async def cmd_book(venue: Venue, market_id: str, depth: int) -> None:
    """Prints a REST order book snapshot as side-by-side YES bid and ask ladders."""
    client = make_client(venue)
    try:
        snap = (await client.get_orderbook(market_id)).snapshot(depth)
        print(f"{'YES bids':>24}   {'YES asks':<24}")
        for i in range(max(len(snap.yes_bids), len(snap.yes_asks))):
            b = snap.yes_bids[i] if i < len(snap.yes_bids) else None
            a = snap.yes_asks[i] if i < len(snap.yes_asks) else None
            left = f"{b.size:>10} @ {b.price:.4f}" if b else ""
            right = f"{a.price:.4f} @ {a.size:<10}" if a else ""
            print(f"{left:>24}   {right:<24}")
    finally:
        await client.aclose()


async def cmd_stream(venue: Venue, market_ids: Sequence[str]) -> None:
    """Prints top-of-book for each market every time its live book updates."""
    client = make_client(venue)
    try:
        async for book in client.stream_orderbooks(market_ids):
            print(fmt_top(book), flush=True)
    finally:
        await client.aclose()


async def cmd_portfolio(venue: Venue, days: float) -> None:
    """Prints balance, open positions, resting orders, and recent fills and settlements."""
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal

    client = KalshiClient() if venue is Venue.KALSHI else PolymarketUSClient()
    since = datetime.now(UTC) - timedelta(days=days)
    try:
        bal = await client.get_balance()
        positions = await client.list_positions()
        orders = await client.list_orders()
        fills = await client.list_fills(since=since)
        settlements = await client.list_settlements(since=since)
    finally:
        await client.aclose()
    reserved = sum((o.reserved for o in orders), start=Decimal(0))
    value = "-" if bal.portfolio_value is None else f"${bal.portfolio_value:,.2f}"
    print(f"{venue.value}: spendable ${bal.spendable:,.2f} · portfolio value {value} · "
          f"resting orders hold ${reserved:,.2f}")
    if venue is Venue.KALSHI:
        from moneymaker.venues.kalshi.client import shard_balances

        shards = shard_balances(bal.raw)
        if shards:
            print("  by exchange shard: " + " · ".join(
                f"{i}: ${v:,.2f}" for i, v in sorted(shards.items()))
                  + "  (crypto trades on shard 2; orders use only their market's shard)")
    print(f"\npositions ({len(positions)})")
    for x in positions:
        side = x.side.value if x.side else "-"
        print(f"  {x.market_id:<40} {side:>3} {abs(x.contracts):>10,.2f}  "
              f"cost ${x.exposure:,.2f}  fees ${x.fees_paid:,.2f}")
    print(f"\nresting orders ({len(orders)})")
    for o in orders:
        print(f"  {o.market_id:<40} {o.side.value:>3} {o.remaining:>8,.2f} @ {o.price:.4f}"
              f"  holds ${o.reserved:,.2f}  id {o.order_id}")
    print(f"\nfills, last {days:g} days ({len(fills)})")
    for f in fills[:20]:
        when = f.created_at.strftime("%m-%d %H:%M:%S") if f.created_at else "-"
        side = f.side.value if f.side else "-"
        fee = "-" if f.fee is None else f"${f.fee:,.4f}"
        print(f"  {when}  {f.market_id:<40} {side:>3} {f.contracts:>8,.2f} @ "
              f"{f.price:.4f}  fee {fee}  {'taker' if f.is_taker else 'maker'}")
    print(f"\nsettlements, last {days:g} days ({len(settlements)})")
    for st in settlements[:20]:
        when = st.settled_at.strftime("%m-%d %H:%M:%S") if st.settled_at else "-"
        print(f"  {when}  {st.market_id:<40} {st.result:>6}  paid ${st.payout:,.2f}  "
              f"fees ${st.fees:,.2f}")


def confirm(prompt: str, token: str, assume_yes: bool) -> None:
    """Exits unless assume_yes is set or the user types token."""
    if assume_yes:
        return
    answer = input(f"{prompt}\nType {token!r} to send it: ").strip()
    if answer != token:
        raise SystemExit("not sent")


def fmt_ack(ack) -> str:
    """Formats an OrderAck as one line."""
    price = "-" if ack.avg_price is None else f"{ack.avg_price:.4f}"
    fee = "-" if ack.fee is None else f"${ack.fee:,.4f}"
    return (f"order {ack.order_id}: {ack.status}, filled {ack.filled} @ {price}, fee {fee}, "
            f"remaining {ack.remaining}")


async def require_kalshi_shard_cash(client, ticker: str, cost) -> None:
    """Exits before ordering when the market's Kalshi shard holds less than cost."""
    from moneymaker.venue_checks import settle

    market = await client.get_market(ticker)
    if market is None or market.exchange_index is None:
        raise SystemExit(f"cannot find {ticker} or its exchange shard on Kalshi")
    await settle(1.2)
    cash = (await client.get_balance(exchange_index=market.exchange_index)).spendable
    if cash < cost:
        raise SystemExit(
            f"Kalshi shard {market.exchange_index} (where {ticker} trades) holds ${cash:.2f}, "
            f"less than ${cost:.2f}. Move cash to it at kalshi.com/account/exchange-indexes; "
            f"no order was sent.")


async def kalshi_probe_ids(client, db, last: str | None) -> list[str]:
    """Returns the Kalshi markets the latency probe may use: those on a shard holding at
    least $0.01, read from one balance call. Raises RuntimeError when no shard does."""
    from datetime import UTC, datetime
    from decimal import Decimal

    from moneymaker.latency_probe import kalshi_candidates
    from moneymaker.venues.kalshi.client import shard_balances

    cash = shard_balances((await client.get_balance()).raw)
    shards = {i for i, v in cash.items() if v >= Decimal("0.01")}
    if not shards:
        raise RuntimeError("no Kalshi shard holds $0.01 or more; no order was sent")
    ids = kalshi_candidates(db, datetime.now(UTC), shards, last)
    if not ids:
        raise RuntimeError(f"no stored Kalshi market closing in more than a day trades on "
                           f"shard {', '.join(map(str, sorted(shards)))}, where the cash is")
    return ids


async def cmd_test_order(venue: Venue, market_id: str, side: Side, price: str, mode: str,
                         wait_s: float, repeat: int, assume_yes: bool) -> None:
    """Places 1-contract buys to check a venue and times every request.

    rest places repeat resting orders one at a time and cancels each; take sends one IOC that
    may fill. Before ordering it times a first (cold) and a second (warm) balance read, 1.2 s
    apart because Kalshi allows one balance read per second.
    """
    from decimal import Decimal

    from moneymaker.orders import TimeInForce
    from moneymaker.venue_checks import (
        implied_fee_rate,
        is_marketable,
        latency_report,
        one_contract,
        settle,
        timed,
    )

    if mode == "take":
        repeat = 1
    repeat = max(1, min(repeat, 10))
    client = KalshiClient() if venue is Venue.KALSHI else PolymarketUSClient()
    samples = []
    try:
        _, cold = await timed("read cold", client.get_balance)
        await settle(1.2)
        _, warm = await timed("read warm", client.get_balance)
        samples += [cold, warm]
        book = await client.get_orderbook(market_id)
        limit = Decimal(price)
        if venue is Venue.KALSHI:
            await require_kalshi_shard_cash(client, market_id, limit)
        if mode == "rest" and is_marketable(book, side, limit):
            raise SystemExit(f"{side.value} at {limit} would trade now; pick a lower price")
        tif = TimeInForce.GTC if mode == "rest" else TimeInForce.IOC
        what = f"{repeat} resting orders, one at a time" if mode == "rest" else "an IOC"
        confirm(f"{venue.value}: buy 1 {side.value} of {market_id} at {limit} as {what} "
                f"(max ${limit:.2f} plus fee each)", market_id, assume_yes)
        for i in range(repeat):
            req = one_contract(venue, market_id, side, limit, tif)
            ack, sample = await timed("order", lambda r=req: client.place_order(r),
                                      lambda a: a.exchange_ts)
            samples.append(sample)
            print(f"[{i + 1}/{repeat}] {fmt_ack(ack)}")
            if mode == "take":
                rate = implied_fee_rate(ack)
                if rate is not None:
                    print(f"implied fee coefficient: {rate:.4f} "
                          f"(model: Kalshi 0.07 x multiplier, PM feeCoefficient)")
                break
            try:
                await settle(wait_s)
                print("  resting:", (await client.get_order(ack.order_id)).status)
            finally:
                try:
                    _, c = await timed("cancel", lambda o=ack.order_id: client.cancel_order(
                        o, market_id))
                    samples.append(c)
                    await settle(1)
                    print("  after cancel:", (await client.get_order(ack.order_id)).status)
                except Exception as exc:
                    print(f"WARNING: could not cancel order {ack.order_id} on {market_id}: "
                          f"{exc!r}; cancel it in the app")
                    raise
    finally:
        await client.aclose()
        if samples:
            print("latency (this machine to the venue API):")
            for line in latency_report(samples):
                print(line)


def print_fee_comparison(title, venue, ack, **kw) -> dict:
    """Prints each documented fee rule's prediction for a fill next to the fee charged."""
    from moneymaker.venue_checks import fee_candidates, matching_rules

    if not ack.filled or ack.avg_price is None or ack.fee is None:
        print(f"{title}: nothing filled, no fee to compare")
        return {}
    cands = fee_candidates(venue, ack.avg_price, ack.filled, **kw)
    print(f"{title}: {ack.filled} @ {ack.avg_price:.4f}, charged ${ack.fee:.4f}")
    for name, fee in cands.items():
        mark = "  <- matches" if fee == ack.fee else ""
        print(f"    {name:<36} predicts ${fee:.4f}{mark}")
    found = matching_rules(cands, ack.fee)
    if not found:
        print("    no documented rule matches; send this output before trading")
    return {"filled": str(ack.filled), "price": str(ack.avg_price), "fee": str(ack.fee),
            "predicted": {k: str(v) for k, v in cands.items()}, "matches": found}


async def cmd_fee_check(venue: Venue, market_id: str, side: Side, price: str, contracts: str,
                        round_trip: bool, assume_yes: bool) -> None:
    """Buys up to 10 contracts with an IOC, optionally sells them straight back, and compares
    each fee charged with every documented fee rule."""
    import json
    from datetime import UTC, datetime
    from decimal import Decimal

    from moneymaker.config import get_settings
    from moneymaker.execution.executor import floor_tick, own_bid
    from moneymaker.fees import series_ticker
    from moneymaker.matching.store import MatchStore
    from moneymaker.orders import Action, OrderRequest, TimeInForce
    from moneymaker.venue_checks import MAX_FEE_CHECK_CONTRACTS

    n, limit = Decimal(contracts), Decimal(price)
    if not 0 < n <= MAX_FEE_CHECK_CONTRACTS or n * limit > Decimal(10):
        raise SystemExit("fee-check is capped at 10 contracts and $10 per order")
    client = KalshiClient() if venue is Venue.KALSHI else PolymarketUSClient()
    record: dict = {"at": datetime.now(UTC).isoformat(), "venue": venue.value,
                    "market": market_id, "side": side.value}
    try:
        kw: dict = {}
        tick = Decimal("0.01")
        stored = None
        if venue is Venue.KALSHI:
            stored = await client.get_market(market_id)
            await require_kalshi_shard_cash(client, market_id, n * limit)
            series = series_ticker(market_id)
            mult = next((Decimal(str(x["fee_multiplier"])) for x in await client.list_series()
                         if x.get("ticker") == series and x.get("fee_multiplier") is not None),
                        Decimal(1))
            kw["kalshi_multiplier"] = mult
        else:
            stored = MatchStore(get_settings().match_db_path).get_market(venue.value, market_id)
            if stored is not None:
                kw["pm_market_theta"] = stored.fee_coefficient
                tick = stored.tick_size or tick
        then = " then sell them straight back" if round_trip else " and hold them to settlement"
        confirm(f"{venue.value}: buy up to {n} {side.value} of {market_id} at <= {limit} (IOC)"
                f"{then}. Worst case before fees ${n * limit:.2f}.", market_id, assume_yes)
        buy = await client.place_order(OrderRequest(venue, market_id, side, Action.BUY, n,
                                                    limit, TimeInForce.IOC))
        record["buy"] = print_fee_comparison("buy", venue, buy, **kw)
        if round_trip and buy.filled:
            book = await client.get_orderbook(market_id)
            bid = own_bid(book, side)
            if bid is None:
                print(f"WARNING: no bid to sell into; you hold {buy.filled} {side.value}")
            else:
                low = bid - Decimal("0.02")
                sell_px = (max(stored.floor_price(low, side), stored.min_tick())
                           if stored is not None else max(floor_tick(low, tick), tick))
                sell = await client.place_order(OrderRequest(
                    venue, market_id, side, Action.SELL, buy.filled, sell_px, TimeInForce.IOC))
                record["sell"] = print_fee_comparison("sell", venue, sell, **kw)
                left = buy.filled - (sell.filled or 0)
                if left > 0:
                    print(f"WARNING: {left} {side.value} still held; sell them in the app or "
                          f"check `moneymaker portfolio {venue.value}`")
                if sell.filled and sell.avg_price is not None:
                    net = (sell.filled * sell.avg_price - (sell.fee or 0)) - (
                        buy.filled * buy.avg_price + (buy.fee or 0))
                    print(f"round trip cost ${-net:.4f} (spread + both fees)")
    finally:
        await client.aclose()
        log_dir = Path("data/logs")
        log_dir.mkdir(parents=True, exist_ok=True)
        with (log_dir / "fee-checks.jsonl").open("a") as f:
            f.write(json.dumps(record) + "\n")


async def cmd_probe_pm_short(slug: str, wait_s: float, assume_yes: bool) -> None:
    """Rests a 1-contract PM buy-NO at a price safe under either reading, then cancels it."""
    from moneymaker.orders import OrderUnknown, TimeInForce
    from moneymaker.venue_checks import one_contract, probe_price, probe_verdict, settle

    client = PolymarketUSClient()
    order_id = None
    try:
        before = await client.get_orderbook(slug)
        bid = before.best_bid()
        sent = probe_price(bid[0] if bid else None)
        if sent is None:
            raise SystemExit("this market's YES bid is too high to probe safely; pick one whose "
                             "best YES bid is below about 0.40")
        req = one_contract(Venue.POLYMARKET_US, slug, Side.NO, 1 - sent, TimeInForce.GTC)
        confirm(f"polymarket_us: BUY_SHORT 1 of {slug} with price {sent} (rests unfilled under "
                f"either reading; canceled after {wait_s:g} s)", slug, assume_yes)
        try:
            ack = await client.place_order(req, price_value=sent)
        except OrderUnknown as exc:
            order_id = exc.order_id
            raise
        order_id = ack.order_id
        await settle(wait_s)
        after = await client.get_orderbook(slug)
        state = (await client.get_order(order_id)).raw.get("state")
        result = probe_verdict(before, after, sent)
        print(f"sent {sent}: YES asks grew {result.grew_at_yes_terms} at {result.yes_terms_level}"
              f" and {result.grew_at_no_terms} at {result.no_terms_level}; order state {state}")
        print(f"verdict: {result.verdict}")
        if result.verdict == "yes_terms":
            print("matches the client; set PM_SHORT_PRICE_VERIFIED=true in .env")
        elif result.verdict == "no_terms":
            print("does NOT match the client: leave PM_SHORT_PRICE_VERIFIED unset and report it")
    finally:
        if order_id is not None:
            try:
                await client.cancel_order(order_id, slug)
                await settle(1)
                print("canceled; final state:",
                      (await client.get_order(order_id)).raw.get("state"))
            except Exception as exc:
                print(f"WARNING: could not cancel order {order_id} on {slug}: {exc!r}; "
                      "cancel it in the app")
        await client.aclose()


async def cmd_trade_pair(kalshi_id: str, pm_id: str, contracts: str, assume_yes: bool) -> None:
    """Trades one stored pair once if its edge holds, under the pilot risk limits."""
    from decimal import Decimal

    from moneymaker.config import get_settings
    from moneymaker.execution.manual import trade_pair
    from moneymaker.execution.risk import RiskLimits
    from moneymaker.matching.store import MatchStore

    def ask(summary: str) -> bool:
        if assume_yes:
            return True
        print(summary)
        return input(f"Type {kalshi_id!r} to send both legs: ").strip() == kalshi_id

    if not get_settings().fees_verified:
        raise SystemExit("trade-pair needs FEES_VERIFIED=true: run `moneymaker fee-check` on "
                         "both venues and set PM_FEE_THETA / KALSHI_FEE_QUANTUM to what it "
                         "shows first")
    kalshi, pm = KalshiClient(), PolymarketUSClient()
    store = MatchStore(get_settings().match_db_path)
    try:
        out = await trade_pair(kalshi, pm, store, kalshi_id, pm_id,
                               max_contracts=Decimal(contracts), limits=RiskLimits(),
                               confirm=ask)
    finally:
        await kalshi.aclose()
        await pm.aclose()
    if isinstance(out, str):
        print(out)
        return
    s = out.summary()
    print(f"{s['status']}: {s['reason'] or 'ok'}")
    print(f"  leg 1 ({s['first']}): {out.leg1.contracts} for ${out.leg1.cost:.4f} "
          f"+ ${out.leg1.fees:.4f} fees")
    print(f"  leg 2: {out.leg2.contracts} for ${out.leg2.cost:.4f} + ${out.leg2.fees:.4f} fees")
    if out.unwound.contracts:
        print(f"  unwound {out.unwound.contracts} for ${out.unwound.cost:.4f}")
    print(f"  locked net ${out.locked_net:.4f} · realized loss ${out.realized_loss:.4f} · "
          f"unhedged {out.unhedged} · timings ms {out.timings}")


async def cmd_kalshi_transfer(amount: str, source: int, destination: int,
                              assume_yes: bool) -> None:
    """Moves cash between the account's own Kalshi shards and shows balances before and after."""
    from decimal import Decimal, InvalidOperation

    from moneymaker.venue_checks import settle
    from moneymaker.venues.kalshi.transfer import ShardTransfers, TransferError, to_centicents

    try:
        dollars = Decimal(amount)
        to_centicents(dollars)
    except (InvalidOperation, ValueError) as exc:
        raise SystemExit(f"invalid amount {amount!r}: {exc}") from None
    reader = KalshiClient()
    try:
        before = await reader.get_balance()
        shards = shard_balances_of(before)
        have = shards.get(source, Decimal(0))
        print(f"before: shard {source} ${have:,.2f} · shard {destination} "
              f"${shards.get(destination, Decimal(0)):,.2f}")
        if dollars > have:
            raise SystemExit(f"shard {source} holds ${have:,.2f}, less than ${dollars:,.2f}; "
                             "nothing was moved")
        confirm(f"Move ${dollars:,.2f} from Kalshi shard {source} to shard {destination}, "
                "inside your own account?", f"{dollars:.2f}", assume_yes)
        mover = ShardTransfers()
        try:
            transfer_id = await mover.transfer(dollars, source, destination)
            print(f"transfer {transfer_id} accepted")
            state = "pending"
            for _ in range(10):
                state = (await mover.status(transfer_id))["status"]
                if state != "pending":
                    break
                await settle(1)
            print(f"status: {state}")
        except TransferError as exc:
            raise SystemExit(f"error: {exc}") from None
        finally:
            await mover.aclose()
        await settle(1.2)
        after = shard_balances_of(await reader.get_balance())
        print(f"after:  shard {source} ${after.get(source, Decimal(0)):,.2f} · shard "
              f"{destination} ${after.get(destination, Decimal(0)):,.2f}")
    finally:
        await reader.aclose()


def shard_balances_of(balance):
    """Returns a Kalshi balance's cash per shard."""
    from moneymaker.venues.kalshi.client import shard_balances

    return shard_balances(balance.raw)


def cmd_survival(days: float) -> None:
    """Prints the latest survival fit per group and how predictions matched outcomes."""
    from datetime import UTC, datetime, timedelta

    from moneymaker.config import get_settings
    from moneymaker.matching.store import MatchStore
    from moneymaker.opportunities import iso
    from moneymaker.survival.engine import EngineConfig
    from moneymaker.survival.report import calibration_lines, fit_lines, latest_fit

    settings = get_settings()
    config = EngineConfig(pm_latency_s=settings.survival_pm_latency_ms / 1000,
                          kalshi_latency_s=settings.survival_kalshi_latency_ms / 1000)
    store = MatchStore(settings.match_db_path)
    try:
        fit_at, rows = latest_fit(store.db)
        print("\n".join(fit_lines(fit_at, rows, config.horizons, settings.survival_min_at_risk)))
        start = datetime.now(UTC) - timedelta(days=days)
        if settings.episodes_valid_since is not None:
            start = max(start, settings.episodes_valid_since)
        since = iso(start)
        for horizon in config.horizons:
            print()
            print("\n".join(calibration_lines(store.db, since, horizon)))
    finally:
        store.close()


def cmd_survival_bench(hours: float) -> None:
    """Prints monitor cost per minute with survival recording on and off."""
    from datetime import UTC, datetime, timedelta

    from moneymaker.config import get_settings
    from moneymaker.matching.store import MatchStore
    from moneymaker.opportunities import iso
    from moneymaker.survival.measure import bench_summary, render_bench

    store = MatchStore(get_settings().match_db_path)
    try:
        since = iso(datetime.now(UTC) - timedelta(hours=hours))
        print(render_bench(bench_summary(store.db, since)))
    finally:
        store.close()


def cmd_survival_storage(days: float) -> None:
    """Prints rows and bytes of the survival recording tables and a projection."""
    from moneymaker.config import get_settings
    from moneymaker.matching.store import MatchStore
    from moneymaker.survival.measure import render_storage, storage_summary

    store = MatchStore(get_settings().match_db_path)
    try:
        print(render_storage(storage_summary(store.db, days)))
    finally:
        store.close()


def research_pull_once(check_only: bool = False) -> bool:
    """Runs one research pull or check, prints the outcome, and sends an urgent ntfy after the
    second failed pull in a row. Returns True on success."""
    import asyncio

    from moneymaker.config import get_settings
    from moneymaker.research.pull import (
        PullError,
        failures_in_a_row,
        open_db,
        pull,
        ssh_transport,
        summary_lines,
    )

    s = get_settings()
    db = open_db(s.research_db)
    try:
        transport = ssh_transport(s.research_ssh_host, s.research_server_db,
                                  s.research_server_user)
        try:
            result = pull(db, transport, check_only=check_only)
        except PullError as exc:
            error = str(exc)
            print(f"research pull failed: {error}")
            failed = failures_in_a_row(db)
            if not check_only and failed >= 2 and s.ntfy_topic is not None:
                from moneymaker.notify import Notifier

                async def alert() -> None:
                    n = Notifier(s.ntfy_server, s.ntfy_topic.get_secret_value())
                    try:
                        await n.send("research pull failing",
                                     f"{failed} pulls in a row failed. Last error: {error[:300]}",
                                     tags="warning", urgent=True)
                    finally:
                        await n.aclose()

                asyncio.run(alert())
            return False
        if check_only:
            print("copy matches the server for every append table")
        else:
            print("\n".join(summary_lines(db, result)))
        return True
    finally:
        db.close()


def cmd_replay(args) -> None:
    """Replays recorded episodes under one strategy, prints the summary and stores the run."""
    import math
    import sqlite3
    from datetime import UTC, datetime, timedelta

    from moneymaker.config import get_settings
    from moneymaker.research.latency import LatencyModel
    from moneymaker.research.replay import ExecParams
    from moneymaker.research.runs import replay_window, save, summary_lines
    from moneymaker.research.strategies import build

    def utc(text: str | None, default: datetime) -> str:
        t = datetime.fromisoformat(text) if text else default
        t = t if t.tzinfo else t.replace(tzinfo=UTC)
        return t.astimezone(UTC).isoformat(timespec="milliseconds")

    now = datetime.now(UTC)
    until = utc(args.until, now)
    since = utc(args.since, datetime.fromisoformat(until) - timedelta(days=args.days))
    exec_params = ExecParams(
        max_contracts=args.max_contracts, min_edge=args.min_edge_cents / 100,
        leg1_limit=args.leg1, leg1_extra=args.leg1_extra_cents / 100,
        hedge_extra=args.hedge_extra_cents / 100, retry_allow=args.retry_allow_cents / 100,
        hedge_delay=args.hedge_delay_ms / 1000, depth_fraction=args.depth_fraction)
    strategy = build(args.strategy, age=args.age, min_cents=args.min_cents,
                     exec_params=exec_params, late_age=args.late_age, late_s=args.late_s,
                     wait_cents=args.wait_cents)
    # A waiting entry keeps looking for the whole episode, as live does, unless --max-age.
    max_age = args.max_age if args.max_age is not None else (
        math.inf if args.wait_cents > 0 else 1.0)
    db = sqlite3.connect(get_settings().research_db, timeout=60)
    try:
        from moneymaker.research.calibrate import resolve_delay

        rr = replay_window(db, strategy, since=since, until=until,
                           latency=LatencyModel.parse(args.latency), fill_model=args.fill_model,
                           lag_q=int(args.fill_lag[1:]) / 100, max_age=max_age,
                           seed=args.seed, check=not args.no_check,
                           feed_gate=not args.no_feed_gate,
                           max_pm_book_ms=args.max_pm_book_ms,
                           pm_fill_delay_ms=resolve_delay(db, args.pm_fill_delay))
        print("\n".join(summary_lines(rr, strategy)))
        if not args.no_save:
            print(f"stored as replay run {save(db, rr, strategy)}")
    finally:
        db.close()


def research_window(days: float | None, since: str | None = None, until: str | None = None
                    ) -> tuple[str, str]:
    """Returns (since, until) as stored-time UTC text: the given bounds, or the last days
    (RESEARCH_WINDOW_DAYS by default) ending now."""
    from datetime import UTC, datetime, timedelta

    from moneymaker.config import get_settings

    def utc(text: str | None, default: datetime) -> str:
        t = datetime.fromisoformat(text) if text else default
        t = t if t.tzinfo else t.replace(tzinfo=UTC)
        return t.astimezone(UTC).isoformat(timespec="milliseconds")

    end = utc(until, datetime.now(UTC))
    span = days if days is not None else get_settings().research_window_days
    return utc(since, datetime.fromisoformat(end) - timedelta(days=span)), end


def cmd_research_survival(days: float | None) -> None:
    """Fits and prints the survival curves of the window's 15-minute episodes, and stores them."""
    import sqlite3

    from moneymaker.config import get_settings
    from moneymaker.research import survival

    since, until = research_window(days)
    db = sqlite3.connect(get_settings().research_db, timeout=60)
    try:
        f = survival.fit(db, since, until)
        print("\n".join(survival.summary_lines(f)))
        print(f"stored as survival run {survival.save(db, f)}")
    finally:
        db.close()


def cmd_research_calibrate(days: float | None, save: bool = True) -> None:
    """Calibrates the PM fill delay on the window's live attempts, prints and stores it."""
    import sqlite3

    from moneymaker.config import get_settings
    from moneymaker.research import calibrate

    since, until = research_window(days)
    db = sqlite3.connect(get_settings().research_db, timeout=60)
    try:
        c = calibrate.calibrate(db, since, until)
        print("\n".join(calibrate.summary_lines(c)))
        if save:
            print(f"stored as calibration run {calibrate.save(db, c)}")
    finally:
        db.close()


def cmd_research_search(args) -> None:
    """Runs the entry-age grid search, prints it and stores it."""
    import sqlite3

    from moneymaker.config import get_settings
    from moneymaker.research import search
    from moneymaker.research.calibrate import resolve_delay

    s = get_settings()
    since, until = research_window(args.days)
    smooth = args.smooth if args.smooth is not None else s.research_smooth_s
    db = sqlite3.connect(s.research_db, timeout=60)
    try:
        cfg = search.SearchConfig(smooth_s=smooth,
                                  bootstrap=args.bootstrap or s.research_bootstrap,
                                  include_late=args.include_late, latency=args.latency,
                                  feed_gate=not args.no_feed_gate,
                                  pm_fill_delay_ms=resolve_delay(
                                      db, getattr(args, "pm_fill_delay", None)),
                                  wait_cents=getattr(args, "wait_cents", None))
        r = search.search(db, since, until, cfg, current=args.current)
        print("\n".join(search.summary_lines(r)))
        print(f"stored as search run {search.save(db, r)}")
    finally:
        db.close()


def cmd_research_stress(days: float | None, age: float | None, late_age: float | None = None,
                        late_s: float = 300.0, pm_fill_delay: str | None = None) -> None:
    """Runs the stress scenarios for the current age and a* (or --age), prints and stores them.
    With late_age, the other entry is a schedule: --age (or a*), then late_age in the last
    late_s seconds before close."""
    import sqlite3

    from moneymaker.config import get_settings
    from moneymaker.research import search, stress
    from moneymaker.research.strategies import AgeSchedule, entry_wait, with_wait

    since, until = research_window(days)
    db = sqlite3.connect(get_settings().research_db, timeout=60)
    try:
        current = search.current_entry(db)
        # The other entry waits for the edge the current one does, so they differ only in age.
        wait = entry_wait(current)
        ages = {"current": current}
        other = age if age is not None else search.latest_a_star(db)
        if late_age is not None:
            if other is None:
                raise SystemExit("give --age: no a* is stored yet")
            ages["schedule"] = AgeSchedule(other, late_age, late_s, min_cents=wait)
        elif other is not None and (isinstance(current, AgeSchedule)
                                    or abs(other - current) > 1e-9):
            ages["a*" if age is None else "requested"] = with_wait(other, wait)
        from moneymaker.research.calibrate import resolve_delay

        r = stress.stress(db, since, until, ages,
                          pm_fill_delay_ms=resolve_delay(db, pm_fill_delay))
        print("\n".join(stress.summary_lines(r)))
        print(f"stored as stress run {stress.save(db, r)}")
    finally:
        db.close()


def cmd_research_report(notify: bool) -> None:
    """Writes the HTML report from the newest stored runs; with notify, sends its headline."""
    import asyncio
    import sqlite3

    from moneymaker.config import get_settings
    from moneymaker.research import report

    s = get_settings()
    db = sqlite3.connect(s.research_db, timeout=60)
    try:
        r = report.build(db, s.research_reports_dir, days=s.research_window_days)
    finally:
        db.close()
    print("\n".join(r.lines))
    print(f"report written to {r.path.resolve()}")
    if notify and s.ntfy_topic is not None:
        from moneymaker.notify import Notifier

        async def send() -> bool:
            n = Notifier(s.ntfy_server, s.ntfy_topic.get_secret_value())
            try:
                return await n.send(r.title, "\n".join(r.lines), tags="bar_chart")
            finally:
                await n.aclose()

        print("headline sent" if asyncio.run(send()) else "headline not sent")


def cmd_research_nightly() -> None:
    """Runs the nightly research steps in order: pull, PM fill calibration on live attempts,
    survival, entry-age search, stress, and the report, whose headline goes to the phone. The
    search and stress use the calibration's PM fill delay.

    Later steps still run on the data already held when the pull fails. Exits 1 if any step
    failed.
    """
    import traceback
    from types import SimpleNamespace

    ok = research_pull_once()
    steps = (
        ("calibrate", lambda: cmd_research_calibrate(None)),
        ("survival", lambda: cmd_research_survival(None)),
        ("search", lambda: cmd_research_search(SimpleNamespace(
            days=None, smooth=None, bootstrap=None, include_late=False, latency="probe",
            no_feed_gate=False,
            current=None))),
        ("stress", lambda: cmd_research_stress(None, None)),
        ("report", lambda: cmd_research_report(True)),
    )
    for name, step in steps:
        print(f"--- {name}")
        try:
            step()
        except Exception:
            ok = False
            print(f"research {name} failed:")
            traceback.print_exc()
    if not ok:
        raise SystemExit(1)


def cmd_trades(paper: bool, hours: float, shadow: bool = False, dry: bool = False,
               twins: bool = False) -> None:
    """Prints trade counts, money and fill quality from the live, dry-run or paper journal,
    and with twins each live or dry-run trade beside its paper twin."""
    from datetime import UTC, datetime, timedelta

    from moneymaker.config import get_settings
    from moneymaker.execution.journal import summarize_trades
    from moneymaker.matching.store import MatchStore

    table = ("paper_trades_shadow" if shadow else "paper_trades" if paper
             else "dry_trades" if dry else "trades")
    store = MatchStore(get_settings().match_db_path)
    s = summarize_trades(store.db, table, datetime.now(UTC) - timedelta(hours=hours))
    print(f"{table}, last {hours:g} h: {s['trades']} trades · "
          + " · ".join(f"{k} {v}" for k, v in sorted(s["by_status"].items())))
    print(f"  net ${s['net']:,.4f} = locked ${s['locked_net']:,.4f} - unwind losses "
          f"${s['realized_loss']:,.4f}   (expected at signal ${s['expected_net']:,.4f})")
    comp = "-" if s["completion"] is None else f"{s['completion'] * 100:.1f}%"
    print(f"  second-leg completion {comp} (go-live bar: 90%) · median ack ms "
          f"{s['median_ack_ms']}")
    if s["by_horizon"]:
        print("  by class:  traded   net $   refused   refused expected $")
        for name, h in s["by_horizon"].items():
            print(f"    {name:<8} {h['traded']:>6.0f}  {h['net']:>6.2f}   {h['refused']:>7.0f}"
                  f"   {h['refused_expected']:>9.2f}")
    if twins and table in ("trades", "dry_trades"):
        print_twins(store.db, table, datetime.now(UTC) - timedelta(hours=hours))


def print_twins(db, table: str, start) -> None:
    """Prints each live or dry-run trade beside its paper twin, then the totals of both."""
    from moneymaker.execution.entry_rules import pt
    from moneymaker.execution.journal import twin_rows

    rows = twin_rows(db, table, start)
    if not rows:
        print("  no trades to compare")
        return
    print(f"\n  {'time PT':<14} {'pair':<26} {'this':<16} {'net':>7}   {'paper':<16} {'net':>7}"
          f"   fees this/paper")
    tot = [0.0, 0.0, 0]
    for r in rows:
        p = r["paper"]
        mine = f"{r['status']} {r['filled'][0]:g}/{r['filled'][1]:g}"
        theirs = "-" if p is None else f"{p['status']} {p['filled'][0]:g}/{p['filled'][1]:g}"
        p_net = "" if p is None else f"{p['net']:7.2f}"
        p_fees = "-" if p is None else f"{p['fees']:.4f}"
        print(f"  {pt(r['started_at']):<14} {r['kalshi_id'][:26]:<26} {mine:<16} "
              f"{r['net']:7.2f}   {theirs:<16} {p_net:>7}   {r['fees']:.4f}/{p_fees}")
        if p is not None and r["status"] != "refused":
            tot[0] += r["net"]
            tot[1] += p["net"]
            tot[2] += 1
    if tot[2]:
        ratio = f"{tot[0] / tot[1] * 100:.0f}%" if tot[1] > 0 else "-"
        print(f"  {tot[2]} traded with a paper twin: this ${tot[0]:,.2f} vs paper "
              f"${tot[1]:,.2f} ({ratio} of paper)")


async def cmd_notify_test() -> None:
    """Sends one test notification to NTFY_TOPIC."""
    from moneymaker.config import get_settings
    from moneymaker.notify import Notifier

    s = get_settings()
    if s.ntfy_topic is None:
        raise SystemExit("set NTFY_TOPIC in .env first")
    n = Notifier(s.ntfy_server, s.ntfy_topic.get_secret_value())
    try:
        ok = await n.send("MoneyMaker test", "Phone updates are working.", tags="white_check_mark")
    finally:
        await n.aclose()
    print("sent" if ok else "ntfy did not accept the message; check NTFY_TOPIC and the network")


async def cmd_daily_report(send: bool) -> None:
    """Prints the 24-hour paper summary and, with send, pushes it to NTFY_TOPIC quietly.

    It runs as its own process from the launchd daily job, apart from the monitor, and opens
    the database read-only.
    """
    from datetime import UTC, datetime

    from moneymaker.config import get_settings
    from moneymaker.daily_report import build, open_read_only
    from moneymaker.notify import Notifier

    s = get_settings()
    db = open_read_only(s.match_db_path)
    try:
        title, body = build(db, datetime.now(UTC))
    finally:
        db.close()
    print(title)
    print(body)
    if not send:
        return
    if s.ntfy_topic is None:
        raise SystemExit("set NTFY_TOPIC in .env first")
    n = Notifier(s.ntfy_server, s.ntfy_topic.get_secret_value())
    try:
        ok = await n.send(title, body, tags="bar_chart")
    finally:
        await n.aclose()
    if not ok:
        raise SystemExit("ntfy did not accept the daily report")


async def cmd_paper_settle() -> None:
    """Settles closed paper trades against real market results and prints the totals."""
    from datetime import UTC, datetime

    from moneymaker.config import get_settings
    from moneymaker.execution.settlement import settle_paper, settled_totals
    from moneymaker.matching.store import MatchStore

    store = MatchStore(get_settings().match_db_path)
    kalshi, pm = KalshiClient(), PolymarketUSClient()
    try:
        total = 0
        while done := await settle_paper(store.db, kalshi, pm, datetime.now(UTC)):
            total += len(done)
            if len(done) < 60:
                break
        t = settled_totals(store.db)
        print(f"settled {total} new; all settled: {t['settled']} trades, actual "
              f"${t['settled_net']:,.2f} vs reported ${t['reported_net']:,.2f}, "
              f"{t['broken_hedges']} hedges paid nothing")
    finally:
        await kalshi.aclose()
        await pm.aclose()
        store.close()


async def cmd_latency_probe(orders: int) -> None:
    """Times resting $0.01 buys on each venue and stores each venue's median round trip.

    Each venue is probed on its own, so one failing does not skip the other; a failed venue keeps
    its previous delay and the run exits non-zero. Only an order that could not be cancelled
    sends a phone alert (urgent) and stops the run.

    Then each probed venue places one more order after IDLE_S seconds with no orders, with the
    keep-alive running, both venues waiting at once; it is stored with the venue's row but not
    in its median.
    """
    import statistics
    import time
    from datetime import UTC, datetime
    from decimal import Decimal

    from moneymaker.config import get_settings
    from moneymaker.latency_probe import (
        IDLE_S,
        CancelFailed,
        burst_orders,
        candidate_ids,
        candidate_pairs,
        idle_order,
        last_markets,
        pick_market,
        probe_venue,
        save,
        save_burst,
        save_idle,
    )
    from moneymaker.latency_probe import log as probe_log
    from moneymaker.matching.store import MatchStore
    from moneymaker.notify import Notifier

    settings = get_settings()
    store = MatchStore(settings.match_db_path)
    clients = {Venue.KALSHI: KalshiClient(), Venue.POLYMARKET_US: PolymarketUSClient()}
    for client in clients.values():
        client.start_keepalive()
    failed: list[str] = []
    idle_jobs: dict[Venue, tuple[int, str, Side, float]] = {}
    try:
        pairs = candidate_pairs(store.db, datetime.now(UTC))
        last = last_markets(store.db)
        chosen: str | None = None
        for venue, client in clients.items():
            try:
                if venue is Venue.KALSHI:
                    ids = await kalshi_probe_ids(client, store.db, last.get(venue))
                else:
                    ids = candidate_ids(venue, pairs, last.get(venue), chosen)
                market_id, side = await pick_market(client, venue, ids)
                chosen = market_id
                if venue is Venue.KALSHI:
                    await require_kalshi_shard_cash(client, market_id, Decimal("0.01"))
                summary = await probe_venue(client, venue, market_id, side, orders)
            except CancelFailed:
                raise
            except (Exception, SystemExit) as exc:
                failed.append(f"{venue.value}: {exc}")
                print(f"error: {venue.value}: {exc}")
                continue
            row_id = save(store.db, summary, datetime.now(UTC))
            print(f"{venue.value} {market_id} {side.value}: {len(summary.rtts_ms)} orders, median "
                  f"{summary.median_ms:.1f} ms, mean {summary.mean_ms:.1f} ms, max "
                  f"{max(summary.rtts_ms):.1f} ms -> paper {summary.paper_ms} ms"
                  + (f"; cancel median {statistics.median(summary.cancels_ms):.1f} ms, max "
                     f"{max(summary.cancels_ms):.1f} ms" if summary.cancels_ms else ""))
            try:
                burst = await burst_orders(client, venue, market_id, side)
            except CancelFailed:
                raise
            except Exception as exc:
                failed.append(f"{venue.value} same-moment orders: {exc}")
                print(f"error: {venue.value} same-moment orders: {exc}")
            else:
                save_burst(store.db, row_id, burst)
                print(f"{venue.value} {len(burst.rtts_ms)} orders at once: "
                      + ", ".join(f"{x:.1f}" for x in sorted(burst.rtts_ms))
                      + f" ms, {burst.new_connections} new connection(s) (not in median)")
            idle_jobs[venue] = (row_id, market_id, side, time.monotonic())
        if idle_jobs:
            print(f"waiting {IDLE_S:.0f} s idle (keep-alive on) for one more order per venue")
        results = await asyncio.gather(
            *(idle_order(clients[v], v, m, side, since, IDLE_S)
              for v, (_, m, side, since) in idle_jobs.items()),
            return_exceptions=True)
        stuck: list[str] = []
        for (venue, (row_id, _, _, _)), res in zip(idle_jobs.items(), results, strict=True):
            if isinstance(res, CancelFailed):
                stuck.append(str(res))
            elif isinstance(res, BaseException):
                failed.append(f"{venue.value} idle order: {res}")
                print(f"error: {venue.value} idle order: {res}")
            else:
                save_idle(store.db, row_id, res)
                probe_log.info("latency_probe.idle", venue=venue.value, idle_s=IDLE_S,
                         rtt_ms=round(res.rtt_ms, 1), new_connection=res.new_connection)
                print(f"{venue.value} after {IDLE_S:.0f} s idle: {res.rtt_ms:.1f} ms, "
                      f"{'new' if res.new_connection else 'reused'} connection (not in median)")
        if stuck:
            raise CancelFailed("; ".join(stuck))
    except CancelFailed as exc:
        if settings.ntfy_topic is not None:
            n = Notifier(settings.ntfy_server, settings.ntfy_topic.get_secret_value())
            try:
                await n.send("MoneyMaker latency probe failed", str(exc)[:500],
                             tags="warning", urgent=True)
            finally:
                await n.aclose()
        raise
    finally:
        for client in clients.values():
            await client.aclose()
        store.close()
    if failed:
        raise SystemExit("latency probe failed for " + "; ".join(failed))


async def cmd_halt(reason: str) -> None:
    """Writes the HALT file and cancels every resting order on both venues."""
    from moneymaker.execution.manual import halt_all
    from moneymaker.execution.risk import RiskManager

    kalshi, pm = KalshiClient(), PolymarketUSClient()
    try:
        for line in await halt_all(kalshi, pm, RiskManager(), reason):
            print(line)
    finally:
        await kalshi.aclose()
        await pm.aclose()
    print("halted: no new trades until `moneymaker resume`")


def print_match_summary(run) -> None:
    """Prints counts, the best-priced pairs, and the report path for a match run."""
    st = run.stats
    print(f"\nscope {run.scope}: {st.kalshi_markets} Kalshi x {st.pm_markets} PM US markets")
    print(f"candidates: {st.proposed} proposed → {st.kept} kept", end="")
    if st.rejected:
        print(" (dropped: " + ", ".join(f"{n} {why}" for why, n in st.rejected.most_common()) + ")")
    else:
        print()
    print(
        f"embeddings ({run.embedding_model}) computed: {run.embedded} · "
        f"Jev calls: {run.jev_calls} · "
        f"cached: {run.jev_cached}"
    )
    print("statuses: " + ", ".join(f"{k} {v}" for k, v in run.status_counts().most_common()))
    priced = [r for r in run.results if r.edge is not None and r.edge.top_marginal is not None]
    priced.sort(key=lambda r: (r.edge.net, r.edge.top_marginal), reverse=True)
    if priced:
        print(f"\n{'status':<20}{'net':>9}{'¢/ct':>8}{'size':>8}{'%/yr':>7}  {'top¢':>6}  pair")
        for r in priced[:15]:
            e = r.edge
            ann = f"{float(e.annualized) * 100:6.1f}" if e.annualized is not None else "     -"
            print(
                f"{r.status:<20}{float(e.net):>9.2f}{float(e.net_per_contract) * 100:>8.2f}"
                f"{float(e.contracts):>8.0f}{ann:>7}  {float(e.top_marginal) * 100:>6.2f}  "
                f"{r.candidate.kalshi.venue_market_id} ↔ {r.candidate.pm.venue_market_id}"
            )
    print(f"\nreport: {run.report_path}")
    print("review with: uv run moneymaker review")


PM_FILL_DELAY_HELP = "PM fill delay: calibrated (newest research-calibrate result, else 0) or ms"


def main(argv: Sequence[str] | None = None) -> None:
    """Parses CLI arguments, configures logging, and runs the selected command."""
    parser = argparse.ArgumentParser(prog="moneymaker")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("markets", help="list open markets")
    p.add_argument("venue", type=Venue)
    p.add_argument("--limit", type=int, default=50)

    p = sub.add_parser("book", help="print a REST order book snapshot")
    p.add_argument("venue", type=Venue)
    p.add_argument("market_id")
    p.add_argument("--depth", type=int, default=10)

    p = sub.add_parser("stream", help="stream live top-of-book")
    p.add_argument("venue", type=Venue)
    p.add_argument("market_ids", nargs="+")

    p = sub.add_parser("test-order", help="place one 1-contract buy to check a venue")
    p.add_argument("venue", type=Venue)
    p.add_argument("market_id")
    p.add_argument("side", type=Side)
    p.add_argument("price", help="limit price per contract on that side")
    p.add_argument("--mode", choices=("rest", "take"), default="rest",
                   help="rest: resting order then cancel; take: IOC that may fill")
    p.add_argument("--wait", type=float, default=5.0, help="seconds to leave a resting order")
    p.add_argument("--repeat", type=int, default=1,
                   help="rest mode: place and cancel this many orders for timing (max 10)")
    p.add_argument("--yes", action="store_true", help="skip the typed confirmation")

    p = sub.add_parser("fee-check", help="buy (and optionally sell back) to compare real fees")
    p.add_argument("venue", type=Venue)
    p.add_argument("market_id")
    p.add_argument("side", type=Side)
    p.add_argument("price", help="highest price per contract to pay")
    p.add_argument("--contracts", default="1", help="1 to 10")
    p.add_argument("--round-trip", action="store_true",
                   help="sell the contracts straight back after buying")
    p.add_argument("--yes", action="store_true", help="skip the typed confirmation")

    p = sub.add_parser("probe-pm-short", help="check how PM US prices short-intent orders")
    p.add_argument("slug")
    p.add_argument("--wait", type=float, default=3.0)
    p.add_argument("--yes", action="store_true", help="skip the typed confirmation")

    p = sub.add_parser("trade-pair", help="trade one stored pair once if its edge holds")
    p.add_argument("kalshi_id")
    p.add_argument("pm_id")
    p.add_argument("--contracts", default="5", help="at most this many (pilot cap 5)")
    p.add_argument("--yes", action="store_true", help="skip the typed confirmation")

    p = sub.add_parser("kalshi-transfer",
                       help="move cash between your own Kalshi exchange shards")
    p.add_argument("amount", help="dollars to move, e.g. 9.93")
    p.add_argument("--from", dest="source", type=int, default=0,
                   help="source shard (default 0, the catch-all)")
    p.add_argument("--to", dest="destination", type=int, default=2,
                   help="destination shard (default 2, crypto)")
    p.add_argument("--yes", action="store_true", help="skip the typed confirmation")

    p = sub.add_parser("halt", help="stop all trading and cancel resting orders")
    p.add_argument("--reason", default="manual halt")

    sub.add_parser("resume", help="remove the HALT file so trading can start again")

    sub.add_parser("notify-test", help="send a test push notification to NTFY_TOPIC")

    sub.add_parser("paper-settle", help="settle closed paper trades against real results")
    p = sub.add_parser("daily-report", help="print the 24-hour paper summary")
    p.add_argument("--send", action="store_true", help="also push it to NTFY_TOPIC")

    p = sub.add_parser("latency-probe",
                       help="time resting $0.01 orders on each venue and store the medians")
    p.add_argument("--orders", type=int, default=10, help="orders per venue (1-20)")

    p = sub.add_parser("kalshi-feed-test",
                       help="compare 1-N Kalshi book connections; places no orders")
    p.add_argument("--connections", type=int, default=6, help="redundant connections (2-8)")
    p.add_argument("--seconds", type=float, help="length (live 60; --local 3 for each case)")
    p.add_argument("--local", action="store_true",
                   help="measure CPU and stalls against a fake Kalshi; needs no keys")

    p = sub.add_parser("trades", help="summarize live or paper trades")
    p.add_argument("--paper", action="store_true", help="read the paper_trades table")
    p.add_argument("--shadow", action="store_true",
                   help="read the shadow paper trader's table (paper_trades_shadow)")
    p.add_argument("--dry", action="store_true", help="read the dry-run trader's table")
    p.add_argument("--twins", action="store_true",
                   help="list each live or dry-run trade beside its paper twin")
    p.add_argument("--hours", type=float, default=24)

    p = sub.add_parser("portfolio", help="print balance, positions, orders, fills and settlements")
    p.add_argument("venue", type=Venue)
    p.add_argument("--days", type=float, default=7, help="fill and settlement lookback")

    from moneymaker.matching.pipeline import SCOPES

    p = sub.add_parser("match", help="find, classify and price cross-venue market pairs")
    p.add_argument("--scope", choices=sorted(SCOPES), required=True)
    p.add_argument("--no-jev", action="store_true", help="skip Jev classification")
    p.add_argument("--jev-limit", type=int, help="maximum new Jev calls this run")
    p.add_argument("--window-days", type=float, default=30.0)
    p.add_argument("--top-k", type=int, default=5)
    p.add_argument("--match", dest="include", help="only markets whose id or title matches REGEX")

    p = sub.add_parser(
        "match-templates", help="approve and price pairs of approved templates without AI calls"
    )
    p.add_argument("--scope", choices=sorted(SCOPES), required=True)
    p.add_argument("--match", dest="include", help="only markets whose id or title matches REGEX")
    p.add_argument("--full", action="store_true", help="fetch every Kalshi series in scope")

    p = sub.add_parser("monitor", help="stream approved pairs and record opportunity episodes")
    p.add_argument("--scope", choices=sorted(SCOPES), required=True)
    p.add_argument("--match", dest="include", help="only markets whose id or title matches REGEX")
    p.add_argument("--refresh-min", type=float, default=5.0,
                   help="minutes between refreshes (settlement, summary, status)")
    p.add_argument("--match-min", type=float, default=15.0,
                   help="minutes between template-matcher runs outside rollovers")
    p.add_argument("--duration-s", type=float, help="stop after this many seconds")
    p.add_argument("--log-dir", type=Path, default=Path("data/logs"),
                   help="directory for the daily opportunity summaries")

    p = sub.add_parser("live-trader",
                       help="run the live (or dry-run) trader in a process of its own")
    p.add_argument("--scope", choices=sorted(SCOPES), required=True)
    p.add_argument("--match", dest="include", help="only markets whose id or title matches REGEX")
    p.add_argument("--mode", choices=("dry-run", "live"),
                   help="default: AUTO_TRADING, when LIVE_PROCESS is on (otherwise it exits)")
    p.add_argument("--trade-cap", type=int, help="replaces LIVE_TRADE_CAP (0: no cap)")
    p.add_argument("--no-position-check", action="store_true",
                   help="dry-run only: read balances but never compare positions (a dry run "
                        "beside the live trader, whose positions are real)")
    p.add_argument("--no-match", action="store_true",
                   help="only read the pairs the monitor's matcher stores")
    p.add_argument("--duration-s", type=float, help="stop after this many seconds")

    p = sub.add_parser("live-desk",
                       help="run the monitor's live desk alone (testing the live process "
                            "beside a monitor that still trades)")
    p.add_argument("--scope", choices=sorted(SCOPES), required=True)
    p.add_argument("--match", dest="include", help="only markets whose id or title matches REGEX")
    p.add_argument("--mode", choices=("dry-run", "live"), required=True)
    p.add_argument("--quiet", action="store_true", help="no phone alerts and no phone buttons")
    p.add_argument("--duration-s", type=float, help="stop after this many seconds")

    p = sub.add_parser("survival", help="latest survival fit and prediction calibration")
    p.add_argument("--days", type=float, default=7.0, help="days of predictions to score")

    p = sub.add_parser("survival-bench",
                       help="compare monitor cost with survival recording on and off")
    p.add_argument("--hours", type=float, default=24.0)

    p = sub.add_parser("survival-storage", help="size of the survival recording tables")
    p.add_argument("--days", type=float, default=30.0, help="days to project growth over")

    p = sub.add_parser("research-pull",
                       help="copy the server's new research rows into RESEARCH_DB and check it")
    p.add_argument("--check", action="store_true",
                   help="only compare the local copy with the server's row counts")

    sub.add_parser("research-nightly",
                   help="the research box's nightly steps: pull, calibrate, survival, search, "
                        "stress, report")

    p = sub.add_parser("research-report", help="write the HTML research report")
    p.add_argument("--notify", action="store_true", help="also send the headline by ntfy")

    p = sub.add_parser("research-survival", help="survival curves of 15-minute episodes")
    p.add_argument("--days", type=float, help="window length (default RESEARCH_WINDOW_DAYS)")

    p = sub.add_parser("research-calibrate",
                       help="fit the replay's and paper's PM fill delay on live attempts")
    p.add_argument("--days", type=float, help="window length (default RESEARCH_WINDOW_DAYS)")
    p.add_argument("--no-save", action="store_true", help="print only; do not store the run")

    p = sub.add_parser("research-search", help="entry-age search 0-1 s with intervals")
    p.add_argument("--pm-fill-delay", default="calibrated", help=PM_FILL_DELAY_HELP)
    p.add_argument("--days", type=float, help="window length (default RESEARCH_WINDOW_DAYS)")
    p.add_argument("--smooth", type=float, help="neighbourhood half-width, s (RESEARCH_SMOOTH_S)")
    p.add_argument("--bootstrap", type=int, help="repetitions (RESEARCH_BOOTSTRAP)")
    p.add_argument("--no-feed-gate", action="store_true",
                   help="enter even while the live trader would count a feed as behind")
    p.add_argument("--include-late", action="store_true",
                   help="count trades entered under 3 minutes before close")
    p.add_argument("--latency", default="probe", help="probe, p50/p90/p99, idle or PM_MS,K_MS")
    p.add_argument("--current", type=float,
                   help="the age to compare against (default: the paper trader's)")
    p.add_argument("--wait-cents", type=float,
                   help="every age waits for this net edge (default: as the paper trader "
                        "does, 1 with PAPER_WAIT_MIN_EDGE; 0 enters at the age)")

    p = sub.add_parser("research-stress", help="stress scenarios for the current age and a*")
    p.add_argument("--pm-fill-delay", default="calibrated", help=PM_FILL_DELAY_HELP)
    p.add_argument("--days", type=float, help="window length (default RESEARCH_WINDOW_DAYS)")
    p.add_argument("--age", type=float, help="age to test beside the current one (default a*)")
    p.add_argument("--late-age", type=float,
                   help="test a schedule instead: --age, then this age in the last --late-s")
    p.add_argument("--late-s", type=float, default=300.0,
                   help="seconds before close where --late-age applies")

    p = sub.add_parser("replay", help="replay recorded 15-minute episodes under a strategy")
    p.add_argument("--strategy", choices=["fixed_age", "age_edge", "age_schedule"],
                   default="fixed_age")
    p.add_argument("--age", type=float, default=0.15,
                   help="entry age in seconds (age_schedule: before the last --late-s)")
    p.add_argument("--late-age", type=float,
                   help="age_schedule: entry age in the last --late-s seconds before close")
    p.add_argument("--late-s", type=float, default=300.0,
                   help="age_schedule: seconds before close where --late-age applies")
    p.add_argument("--min-cents", type=float, help="age_edge: minimum net edge, cents/contract")
    p.add_argument("--days", type=float, default=7.0, help="window length ending at --until")
    p.add_argument("--since", help="window start (ISO, UTC unless given)")
    p.add_argument("--until", help="window end (ISO, UTC unless given; default now)")
    p.add_argument("--latency", default="probe",
                   help="probe (draw from the probes), p50/p90/p99, idle (cold), or PM_MS,K_MS")
    p.add_argument("--fill-model", choices=["exchange", "lagged", "paper"], default="exchange",
                   help="exchange (default): fill the PM leg against PM's book on PM's clock")
    p.add_argument("--max-pm-book-ms", type=float,
                   help="refuse entries while the PM book is older than this on PM's clock")
    p.add_argument("--pm-fill-delay", default="calibrated", help=PM_FILL_DELAY_HELP)
    p.add_argument("--fill-lag", default="p50", help="feed-lag quantile for lagged fills")
    p.add_argument("--max-age", type=float,
                   help="stop looking after this age (default 1 s; with --wait-cents, never)")
    p.add_argument("--wait-cents", type=float, default=0.0,
                   help="fixed_age/age_schedule: past the age, wait for this net edge (the "
                        "live PAPER_WAIT_MIN_EDGE is 1)")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--max-contracts", type=float, default=10)
    p.add_argument("--min-edge-cents", type=float, default=1.0,
                   help="refuse entries whose planned edge is below this, cents/contract")
    p.add_argument("--leg1", choices=["edge", "planned"], default="edge",
                   help="PM limit: highest price keeping the minimum edge, or the planned price")
    p.add_argument("--leg1-extra-cents", type=float, default=0.0)
    p.add_argument("--hedge-extra-cents", type=float, default=0.0,
                   help="added to the first Kalshi attempt's break-even limit")
    p.add_argument("--retry-allow-cents", type=float, default=3.0)
    p.add_argument("--hedge-delay-ms", type=float, default=0.0)
    p.add_argument("--depth-fraction", type=float, default=0.5)
    p.add_argument("--no-check", action="store_true", help="skip the paper-trade check")
    p.add_argument("--no-feed-gate", action="store_true",
                   help="enter even while the live trader would count a feed as behind")
    p.add_argument("--no-save", action="store_true", help="print only; do not store the run")

    p = sub.add_parser("opportunities", help="summarize recorded opportunity episodes")
    p.add_argument("--hours", type=float, default=24.0)
    p.add_argument("--merge-gap", type=float, default=120.0,
                   help="merge same-pair, same-direction episodes split by at most this many s")
    p.add_argument("--min-seconds", type=float, default=2.0,
                   help="hide merged episodes shorter than this many seconds")
    p.add_argument("--all", dest="show_all", action="store_true",
                   help="show every merged episode regardless of duration")

    p = sub.add_parser("review", help="review matched pairs and record decisions")
    p.add_argument(
        "--status", action="append",
        help="statuses to review (repeatable); default pending_review, suspended, unclassified",
    )
    p.add_argument("--limit", type=int)
    p.add_argument("--sample", type=int, metavar="N", help="review the top N pairs per template")
    p.add_argument("--match", help="only pairs whose Kalshi or PM id matches REGEX")

    args = parser.parse_args(argv)
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.DEBUG if args.verbose else logging.INFO
        )
    )
    try:
        if args.cmd == "markets":
            asyncio.run(cmd_markets(args.venue, args.limit))
        elif args.cmd == "book":
            asyncio.run(cmd_book(args.venue, args.market_id, args.depth))
        elif args.cmd == "stream":
            asyncio.run(cmd_stream(args.venue, args.market_ids))
        elif args.cmd == "test-order":
            asyncio.run(cmd_test_order(args.venue, args.market_id, args.side, args.price,
                                       args.mode, args.wait, args.repeat, args.yes))
        elif args.cmd == "fee-check":
            asyncio.run(cmd_fee_check(args.venue, args.market_id, args.side, args.price,
                                      args.contracts, args.round_trip, args.yes))
        elif args.cmd == "probe-pm-short":
            asyncio.run(cmd_probe_pm_short(args.slug, args.wait, args.yes))
        elif args.cmd == "trade-pair":
            asyncio.run(cmd_trade_pair(args.kalshi_id, args.pm_id, args.contracts, args.yes))
        elif args.cmd == "kalshi-transfer":
            asyncio.run(cmd_kalshi_transfer(args.amount, args.source, args.destination,
                                            args.yes))
        elif args.cmd == "paper-settle":
            asyncio.run(cmd_paper_settle())
        elif args.cmd == "daily-report":
            asyncio.run(cmd_daily_report(args.send))
        elif args.cmd == "latency-probe":
            asyncio.run(cmd_latency_probe(max(1, min(args.orders, 20))))
        elif args.cmd == "kalshi-feed-test":
            from moneymaker.research.kalshi_feed import run_live, run_local

            copies = max(2, min(args.connections, 8))
            if args.local:
                lines = run_local(copies, args.seconds or 3.0)
            else:
                import uvloop

                lines = uvloop.run(run_live(copies, args.seconds or 60.0))
            print("\n".join(lines))
        elif args.cmd == "notify-test":
            asyncio.run(cmd_notify_test())
        elif args.cmd == "trades":
            cmd_trades(args.paper, args.hours, args.shadow, args.dry, args.twins)
        elif args.cmd == "halt":
            asyncio.run(cmd_halt(args.reason))
        elif args.cmd == "resume":
            from moneymaker.execution.risk import HALT_PATH

            HALT_PATH.unlink(missing_ok=True)
            print("HALT removed; trading may start again")
        elif args.cmd == "portfolio":
            asyncio.run(cmd_portfolio(args.venue, args.days))
        elif args.cmd == "match":
            from moneymaker.matching.pipeline import run_match

            run = asyncio.run(run_match(
                args.scope, use_jev=not args.no_jev, jev_limit=args.jev_limit,
                window_days=args.window_days, top_k=args.top_k, include=args.include,
            ))
            print_match_summary(run)
        elif args.cmd == "match-templates":
            from moneymaker.matching.templates import run_match_templates, summary_lines

            tpl_run = asyncio.run(run_match_templates(
                args.scope, include=args.include, force_full=args.full,
            ))
            print("\n".join(summary_lines(tpl_run)))
        elif args.cmd == "monitor":
            import uvloop

            from moneymaker.monitor import run_monitor

            uvloop.run(run_monitor(
                args.scope, include=args.include, refresh_min=args.refresh_min,
                match_min=args.match_min, duration_s=args.duration_s, log_dir=args.log_dir,
            ))
        elif args.cmd == "live-trader":
            import uvloop

            from moneymaker.live_process import run_live_process

            uvloop.run(run_live_process(
                args.scope, include=args.include, mode=args.mode, trade_cap=args.trade_cap,
                duration_s=args.duration_s, position_check=not args.no_position_check,
                match=not args.no_match,
            ))
        elif args.cmd == "live-desk":
            import uvloop

            from moneymaker.live_process import run_live_desk

            uvloop.run(run_live_desk(
                args.scope, include=args.include, mode=args.mode, quiet=args.quiet,
                duration_s=args.duration_s,
            ))
        elif args.cmd == "survival":
            cmd_survival(args.days)
        elif args.cmd == "survival-bench":
            cmd_survival_bench(args.hours)
        elif args.cmd == "survival-storage":
            cmd_survival_storage(args.days)
        elif args.cmd == "research-pull":
            if not research_pull_once(check_only=args.check):
                raise SystemExit(1)
        elif args.cmd == "replay":
            cmd_replay(args)
        elif args.cmd == "research-report":
            cmd_research_report(args.notify)
        elif args.cmd == "research-survival":
            cmd_research_survival(args.days)
        elif args.cmd == "research-search":
            cmd_research_search(args)
        elif args.cmd == "research-calibrate":
            cmd_research_calibrate(args.days, save=not args.no_save)
        elif args.cmd == "research-stress":
            cmd_research_stress(args.days, args.age, args.late_age, args.late_s,
                                args.pm_fill_delay)
        elif args.cmd == "research-nightly":
            cmd_research_nightly()
        elif args.cmd == "opportunities":
            from moneymaker.config import get_settings
            from moneymaker.matching.store import MatchStore
            from moneymaker.monitor import opportunities_report

            settings = get_settings()
            store = MatchStore(settings.match_db_path)
            try:
                print(opportunities_report(
                    store, args.hours, merge_gap_s=args.merge_gap, min_seconds=args.min_seconds,
                    show_all=args.show_all, valid_since=settings.episodes_valid_since,
                ), end="")
            finally:
                store.close()
        else:
            from moneymaker.config import get_settings
            from moneymaker.matching.review import DEFAULT_STATUSES, review
            from moneymaker.matching.store import MatchStore

            store = MatchStore(get_settings().match_db_path)
            try:
                counts = review(
                    store, args.status or DEFAULT_STATUSES, limit=args.limit, sample=args.sample,
                    match=args.match,
                )
            finally:
                store.close()
            print("\n" + ", ".join(f"{k} {v}" for k, v in counts.items() if v))
    except KeyboardInterrupt:
        pass
    except (RuntimeError, OrderNotSent, OrderRejected) as exc:
        raise SystemExit(f"error: {exc}") from None
    except OrderUnknown as exc:
        raise SystemExit(f"UNKNOWN ORDER STATE: {exc}; check open orders and positions with "
                         f"`moneymaker portfolio` before doing anything else") from None


if __name__ == "__main__":
    main()
