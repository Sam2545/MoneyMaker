from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from moneymaker.edge import Edge
from moneymaker.execution.executor import Executor, LegPlan, PairPlan, TradeResult
from moneymaker.execution.journal import TradeJournal
from moneymaker.execution.risk import HALT_PATH, RiskLimits, RiskManager
from moneymaker.fees import FeeModel
from moneymaker.fees import fee_model as make_fee_model
from moneymaker.matching.store import MatchStore, Routed
from moneymaker.matching.templates import price_edge
from moneymaker.models import Market, Side, Venue
from moneymaker.opportunities import local_day_bounds
from moneymaker.treasury import Treasury, leg_costs

ZERO = Decimal(0)
CONFIRM_WAIT_S = 2.0


@dataclass(frozen=True)
class PairContext:
    """A stored pair with its routing and the market snapshots needed to price it."""

    kalshi: Market
    pm: Market
    status: str
    routed: Routed


def sides_from_label(label: str) -> tuple[Side, Side]:
    """Returns the (Kalshi, PM) sides bought by a direction label like "K-YES + PM-NO"."""
    k, p = (part.split("-")[-1] for part in label.split(" + "))
    return Side(k.lower()), Side(p.lower())


def take(fills: tuple[tuple[Decimal, Decimal], ...], n: Decimal) -> list[tuple[Decimal, Decimal]]:
    """Returns the first n contracts of a ladder walk as (price, contracts) pieces."""
    out, left = [], n
    for price, c in fills:
        if left <= 0:
            break
        piece = min(c, left)
        out.append((price, piece))
        left -= piece
    return out


def trimmed_plan(
    ctx: PairContext, edge: Edge, contracts: Decimal, fees: FeeModel, age_s: float,
    now: datetime, horizon: str = "",
) -> PairPlan:
    """Returns a plan for the first contracts of edge, priced at each leg's worst level."""
    k_side, p_side = sides_from_label(edge.label)
    ka, pb = take(edge.fills_a, contracts), take(edge.fills_b, contracts)
    cost = sum((p * c for p, c in ka + pb), ZERO)
    fee = fees.order_fee(ctx.kalshi, ka) + fees.order_fee(ctx.pm, pb)
    return PairPlan(
        LegPlan(ctx.kalshi, k_side, max(p for p, _ in ka)),
        LegPlan(ctx.pm, p_side, max(p for p, _ in pb)),
        edge.label, contracts, contracts - cost - fee, ctx.status, age_s, now, horizon,
    )


def load_pair(store: MatchStore, kalshi_id: str, pm_id: str) -> PairContext:
    """Returns the stored pair and market snapshots; raises ValueError when either is missing."""
    row = store.db.execute("SELECT * FROM matches WHERE kalshi_id = ? AND pm_id = ?",
                           (kalshi_id, pm_id)).fetchone()
    if row is None:
        raise ValueError(f"no stored pair {kalshi_id} / {pm_id}")
    k = store.get_market(Venue.KALSHI.value, kalshi_id)
    p = store.get_market(Venue.POLYMARKET_US.value, pm_id)
    if k is None or p is None:
        raise ValueError("market snapshot missing; let the monitor refresh first")
    return PairContext(k, p, row["status"],
                       Routed(row["status"], row["relation"], row["polarity"], row["direction"]))


async def fee_model(kalshi) -> FeeModel:
    """Returns a fee model with Kalshi's per-series multipliers."""
    series = await kalshi.list_series()
    return make_fee_model({s["ticker"]: Decimal(str(s["fee_multiplier"]))
                     for s in series if s.get("fee_multiplier") is not None})


async def kalshi_shard(kalshi, market: Market) -> int:
    """Returns the exchange shard a Kalshi market trades on, asking Kalshi when not stored."""
    if market.exchange_index is not None:
        return market.exchange_index
    live = await kalshi.get_market(market.venue_market_id)
    if live is None or live.exchange_index is None:
        raise ValueError(f"cannot find the exchange shard of {market.venue_market_id}")
    return live.exchange_index


async def funded_treasury(kalshi, pm, limits: RiskLimits, shard: int) -> Treasury:
    """Returns a treasury loaded with both venues' current balances and positions.

    The Kalshi balance is the cash on shard, the only cash an order on that shard can use.
    """
    from moneymaker.treasury import TreasuryConfig

    t = Treasury(TreasuryConfig(max_pair_notional=limits.max_pair_notional,
                                max_venue_notional=limits.max_venue_notional))
    for client in (kalshi, pm):
        started = datetime.now(UTC)
        bal = (await client.get_balance(exchange_index=shard) if client is kalshi
               else await client.get_balance())
        positions = await client.list_positions()
        exposure = sum((x.exposure for x in positions), ZERO)
        t.snapshot(client.venue, spendable=bal.spendable, positions_value=exposure,
                   exposure=exposure, started_at=started)
    return t


async def price_now(kalshi, pm, ctx: PairContext, fees: FeeModel,
                    min_edge: Decimal) -> Edge | None:
    """Fetches both books and prices the pair as the monitor does."""
    kb, pb = await asyncio.gather(kalshi.get_orderbook(ctx.kalshi.venue_market_id),
                                  pm.get_orderbook(ctx.pm.venue_market_id))
    return price_edge(ctx.status, ctx.routed, ctx.kalshi, ctx.pm, kb, pb, fees, min_edge)


async def trade_pair(
    kalshi, pm, store: MatchStore, kalshi_id: str, pm_id: str, *, max_contracts: Decimal,
    limits: RiskLimits, confirm: Callable[[str], bool], halt_path: Path = HALT_PATH,
) -> TradeResult | str:
    """Prices a stored pair twice CONFIRM_WAIT_S apart and, if still profitable, trades it.

    The size is the smallest of the edge's depth, max_contracts, the risk limits and both
    venues' free cash. Returns the trade result, or a message when nothing was sent.
    """
    ctx = load_pair(store, kalshi_id, pm_id)
    fees = await fee_model(kalshi)
    first = await price_now(kalshi, pm, ctx, fees, limits.min_edge_per_contract)
    if first is None or first.contracts < 1:
        return "no profitable edge right now"
    await asyncio.sleep(CONFIRM_WAIT_S)
    edge = await price_now(kalshi, pm, ctx, fees, limits.min_edge_per_contract)
    if edge is None or edge.contracts < 1 or edge.label != first.label:
        return f"edge did not last {CONFIRM_WAIT_S:g} s"
    shard = await kalshi_shard(kalshi, ctx.kalshi)
    treasury = await funded_treasury(kalshi, pm, limits, shard)
    sizing = treasury.size(edge.contracts, leg_costs(edge, fees, ctx.kalshi, ctx.pm))
    contracts = min(sizing.contracts, max_contracts, limits.max_contracts)
    if contracts < 1:
        hint = (f"; move cash to Kalshi shard {shard} at kalshi.com/account/exchange-indexes"
                if sizing.binding == "cash_kalshi" else "")
        return f"sized to 0 contracts (bound by {sizing.binding}){hint}"
    now = datetime.now(UTC)
    plan = trimmed_plan(ctx, edge, contracts, fees, CONFIRM_WAIT_S, now)
    if not confirm(
        f"{plan.label}: {contracts} contracts, Kalshi {plan.kalshi.side.value} <= "
        f"{plan.kalshi.price}, PM {plan.pm.side.value} <= {plan.pm.price}, expected net "
        f"${plan.expected_net:.2f} (size bound by {sizing.binding})"
    ):
        return "not sent"
    journal = TradeJournal(store.db)
    risk = RiskManager(limits, halt_path=halt_path)
    start, _ = local_day_bounds(now)
    risk.record_loss(journal.loss_since(start), now)
    ex = Executor({Venue.KALSHI: kalshi, Venue.POLYMARKET_US: pm}, fees, treasury, risk,
                  journal=journal.record)
    return await ex.execute(plan)


async def halt_all(kalshi, pm, risk: RiskManager, reason: str) -> list[str]:
    """Writes the HALT file and cancels every resting order on both venues.

    Returns one line per canceled order or failure.
    """
    risk.halt(reason)
    out = []
    for client in (kalshi, pm):
        try:
            orders = await client.list_orders()
        except Exception as exc:
            out.append(f"{client.venue.value}: could not list orders: {exc!r}")
            continue
        for o in orders:
            try:
                await client.cancel_order(o.order_id, o.market_id)
                out.append(f"{client.venue.value}: canceled {o.order_id} on {o.market_id}")
            except Exception as exc:
                out.append(f"{client.venue.value}: FAILED to cancel {o.order_id}: {exc!r}")
    return out
