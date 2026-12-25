"""Replays recorded 15-minute episodes through the executor's rules under any entry strategy.

For each episode the strategy is shown every live taped state, in order, from its min_age until
it enters or max_age passes; it enters at most once. An entry is simulated as executor.py and
paper.py trade (docs/RESEARCH.md 3.1-3.2): PM IOC first, the Kalshi leg sized to the PM fill at
break-even with retries, then any unhedged PM contracts sold back. Orders fill against the taped
books, at most depth_fraction of each level, with fees from the pair's recorded fee parameters.

Fill timing: `paper` fills each order against our view of the book when its ack returns, as the
paper simulator does. `lagged` fills it against the book the order met at the exchange: our
view at send + half the round trip + that venue's feed lag. `exchange` (the default) fills the
PM leg against PM's book as it stood on PM's own clock when the order arrived (send + half the
round trip), read from the exchange times on the tape, so a move PM made before our order but
published late still counts; the Kalshi legs fill as `lagged`.

Our orders never take liquidity off the tape, and only the recorded levels can fill.
"""
from __future__ import annotations

import math
import random
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, replace
from decimal import ROUND_CEILING, ROUND_HALF_EVEN, Decimal
from typing import Protocol

from moneymaker.research.tape import Episode, Levels, State, Tape
from moneymaker.speed import speed_metrics

EPS = 1e-9
# The fill model the nightly search and stress runs use (and `moneymaker replay` by default).
DEFAULT_FILL_MODEL = "exchange"
CENT = Decimal("0.01")
DETECT_MIN_EDGE = 0.002
TOP_LEVELS = 5

LEGS = {
    "same": (("K-YES + PM-NO", "yes", "no"), ("K-NO + PM-YES", "no", "yes")),
    "inverted": (("K-YES + PM-YES", "yes", "yes"), ("K-NO + PM-NO", "no", "no")),
}


# --- prices and fees ----------------------------------------------------------------------

def dec(x: float) -> Decimal:
    """Returns x as a Decimal of its shortest decimal form (taped prices and sizes are exact)."""
    return Decimal(repr(round(x, 9)))


def exact_fee(pieces: Iterable[tuple[float, float]], rate: float) -> Decimal:
    """Returns rate x C x p x (1 - p) summed over (price, contracts) pieces, unrounded."""
    r = dec(rate)
    return sum((r * dec(c) * dec(p) * (1 - dec(p)) for p, c in pieces), Decimal(0))


def kalshi_fee(pieces: list[tuple[float, float]], rate: float, quantum: float) -> float:
    """Returns one Kalshi order's fee, rounded up to quantum (FeeModel.order_fee)."""
    if not pieces:
        return 0.0
    return float(exact_fee(pieces, rate).quantize(dec(quantum), rounding=ROUND_CEILING))


def pm_fee(pieces: list[tuple[float, float]], rate: float) -> float:
    """Returns one PM order's fee, banker's-rounded to the cent (FeeModel.order_fee)."""
    if not pieces:
        return 0.0
    return float(exact_fee(pieces, rate).quantize(CENT, rounding=ROUND_HALF_EVEN))


def buy_levels(bids: Levels, asks: Levels, side: str) -> Levels:
    """Returns the levels a buyer of side can take, best (cheapest) first."""
    if side == "yes":
        return sorted(asks)
    return sorted((1 - p, s) for p, s in bids)


def sell_levels(bids: Levels, asks: Levels, side: str) -> Levels:
    """Returns the levels a holder of side can sell into, best (dearest) first."""
    if side == "yes":
        return sorted(bids, reverse=True)
    return sorted(((1 - p, s) for p, s in asks), reverse=True)


def floor_tick(price: float, tick: float) -> float:
    """Rounds price down to the tick."""
    return round(math.floor(price / tick + 1e-7) * tick, 6)


def max_buy_price(tick: float, rate: float, budget: float) -> float | None:
    """Returns the highest tick price p with p plus its unrounded fee within budget, or None
    (executor.max_buy_price)."""
    p = min(floor_tick(budget, tick), round(1 - tick, 6))
    while p >= tick - EPS:
        if p + rate * p * (1 - p) <= budget + EPS:
            return p
        p = round(p - tick, 6)
    return None


def fill(levels: Levels, limit: float, want: float, buy: bool, fraction: float
         ) -> list[tuple[float, float]]:
    """Returns the (price, contracts) pieces an IOC for want contracts at limit takes, using at
    most fraction of each level (SimulatedVenue.place_order)."""
    pieces, left = [], want
    for price, size in levels:
        ok = price <= limit + EPS if buy else price >= limit - EPS
        if left <= EPS or not ok:
            break
        take = min(size * fraction, left)
        if take > 0:
            pieces.append((price, take))
            left -= take
    return pieces


# --- the monitor's edge -------------------------------------------------------------------

@dataclass(frozen=True)
class PairEdge:
    """One direction's sized, fee-adjusted edge at half depth (edge.price_pair)."""

    label: str
    k_side: str
    pm_side: str
    contracts: float
    net: float
    top_marginal: float | None
    fills_k: tuple[tuple[float, float], ...]
    fills_pm: tuple[tuple[float, float], ...]

    @property
    def cents(self) -> float:
        """Returns net cents per contract, or 0 when nothing is sized."""
        return 100 * self.net / self.contracts if self.contracts else 0.0


def price_direction(s: State, ep: Episode, label: str, k_side: str, pm_side: str,
                    min_edge: float = DETECT_MIN_EDGE, haircut: float = 0.5) -> PairEdge:
    """Sizes one direction as edge.price_pair does: both ladders at haircut of each level,
    stopping before the first pair of levels whose marginal edge is below min_edge."""
    pair = ep.pair
    la = [(p, z * haircut) for p, z in buy_levels(s.k_bids, s.k_asks, k_side)]
    lb = [(p, z * haircut) for p, z in buy_levels(s.pm_bids, s.pm_asks, pm_side)]
    rk, rp = pair.k_rate, pair.pm_rate
    fa: list[tuple[float, float]] = []
    fb: list[tuple[float, float]] = []
    total, i, j = 0.0, 0, 0
    ra = la[0][1] if la else 0.0
    rb = lb[0][1] if lb else 0.0
    top = None
    if la and lb:
        x, y = la[0][0], lb[0][0]
        top = 1 - x - y - rk * x * (1 - x) - rp * y * (1 - y)
    while i < len(la) and j < len(lb):
        x, y = la[i][0], lb[j][0]
        if 1 - x - y - rk * x * (1 - x) - rp * y * (1 - y) < min_edge:
            break
        take = min(ra, rb)
        if take <= 0:
            break
        fa.append((x, take))
        fb.append((y, take))
        total += take
        ra -= take
        rb -= take
        if ra <= EPS:
            i += 1
            ra = la[i][1] if i < len(la) else 0.0
        if rb <= EPS:
            j += 1
            rb = lb[j][1] if j < len(lb) else 0.0
    cost = sum(p * c for p, c in fa + fb)
    net = total - cost - kalshi_fee(fa, rk, pair.k_quantum) - pm_fee(fb, rp)
    return PairEdge(label, k_side, pm_side, total, net, top, tuple(fa), tuple(fb))


def best_edge(s: State, ep: Episode) -> PairEdge:
    """Returns the better direction, by net then top-of-book marginal edge (edge.best_edge)."""
    edges = [price_direction(s, ep, *leg) for leg in LEGS[ep.pair.polarity]]
    return max(edges, key=lambda e: (e.net, e.top_marginal if e.top_marginal is not None else -1))


class EdgeCache:
    """Caches each taped state's best edge and market speed; a pair's states are shared by
    its episodes."""

    def __init__(self) -> None:
        self._by_tape: dict[int, dict[int, PairEdge | None]] = {}
        self._speed: dict[tuple[int, int, str], dict[str, float | None]] = {}

    def speed(self, ep: Episode, i: int, edge: PairEdge) -> dict[str, float | None]:
        """Returns the speed metrics at state i for edge's direction, empty without marks."""
        m = ep.marks
        if m is None:
            return {}
        key = (id(ep.tape), i, edge.label)
        if key not in self._speed:
            self._speed[key] = speed_metrics(
                m.times, m.k_mids, m.pm_mids, ep.tape.times[i],
                k_buys_yes=edge.k_side == "yes", pm_buys_yes=edge.pm_side == "yes",
                inverted=ep.pair.polarity == "inverted")
        return self._speed[key]

    def get(self, ep: Episode, i: int) -> PairEdge | None:
        """Returns state i's best edge, or None when either book is unsynced."""
        cache = self._by_tape.setdefault(id(ep.tape), {})
        if i not in cache:
            s = ep.tape.states[i]
            cache[i] = best_edge(s, ep) if s.k_synced and s.pm_synced else None
        return cache[i]


# --- decision state -----------------------------------------------------------------------

@dataclass(frozen=True)
class DecisionState:
    """What a strategy sees at one live taped state (the feature columns of docs/RESEARCH.md
    4.1 that exist so far; volatility and exact update counts need the recorder additions)."""

    episode_uid: str
    asset: str
    t: float
    age_s: float
    direction: str
    opener: str | None
    net_cents: float
    contracts: float
    net_usd: float
    k_top_size: float
    pm_top_size: float
    k_depth: float
    pm_depth: float
    k_spread: float | None
    pm_spread: float | None
    k_quote_age_ms: float | None
    pm_quote_age_ms: float | None
    k_feed_lag_ms: float | None
    pm_feed_lag_ms: float | None
    k_updates_100ms: int
    pm_updates_100ms: int
    open_cents: float
    peak_cents: float
    cents_change_50ms: float
    cents_change_100ms: float
    ms_since_peak: float
    states_since_open: int
    seconds_to_close: float | None
    minutes_into_window: float | None
    k_mid: float | None
    pm_mid: float | None
    strike_distance: float | None
    # Market speed from the pair's 250 ms marks (moneymaker/speed.py), None without them.
    k_vol_2s: float | None = None
    k_vol_5s: float | None = None
    pm_vol_2s: float | None = None
    pm_vol_5s: float | None = None
    k_adverse_1s: float | None = None
    pm_adverse_1s: float | None = None
    gap_move_2s: float | None = None

    def features(self) -> dict:
        """Returns the state as plain values, for storing."""
        return asdict(self)


def mid(bids: Levels, asks: Levels) -> float | None:
    """Returns the YES mid, or None without both sides."""
    return (bids[0][0] + asks[0][0]) / 2 if bids and asks else None


def spread(bids: Levels, asks: Levels) -> float | None:
    """Returns the YES spread, or None without both sides."""
    return asks[0][0] - bids[0][0] if bids and asks else None


def changes(tape: Tape, i: int, since: float, venue: str) -> int:
    """Returns how many taped states in (since, t_i] changed venue's book from the one before.

    The tape keeps at most one state per 10 ms, so this undercounts bursts.
    """
    n, j = 0, i
    while j > 0 and tape.times[j] > since:
        a, b = tape.states[j], tape.states[j - 1]
        if venue == "k":
            n += (a.k_bids, a.k_asks) != (b.k_bids, b.k_asks)
        else:
            n += (a.pm_bids, a.pm_asks) != (b.pm_bids, b.pm_asks)
        j -= 1
    return n


def decision_state(ep: Episode, i: int, edge: PairEdge, cache: EdgeCache) -> DecisionState:
    """Builds the features of state i of ep's tape, whose best edge is edge."""
    tape = ep.tape
    s = tape.states[i]
    first = tape.first_at_or_after(ep.start)
    path = []
    for j in range(first, i + 1):
        e = cache.get(ep, j)
        path.append((tape.times[j], e.cents if e and e.contracts >= 1 else 0.0))
    open_cents = path[0][1]
    peak_t, peak = max(path, key=lambda p: (p[1], -p[0]))

    def cents_at(t: float) -> float:
        before = [c for tt, c in path if tt <= t + EPS]
        return before[-1] if before else open_cents

    kl = buy_levels(s.k_bids, s.k_asks, edge.k_side)
    pl = buy_levels(s.pm_bids, s.pm_asks, edge.pm_side)
    k_mid, pm_mid = mid(s.k_bids, s.k_asks), mid(s.pm_bids, s.pm_asks)
    ref = k_mid if k_mid is not None else pm_mid
    stc = ep.pair.close - s.t if ep.pair.close is not None else None
    return DecisionState(
        episode_uid=ep.uid, asset=ep.pair.asset, t=s.t, age_s=s.t - ep.start,
        direction=edge.label, opener=ep.opener, net_cents=edge.cents,
        contracts=edge.contracts, net_usd=edge.net,
        k_top_size=kl[0][1] if kl else 0.0, pm_top_size=pl[0][1] if pl else 0.0,
        k_depth=sum(z for _, z in kl[:TOP_LEVELS]), pm_depth=sum(z for _, z in pl[:TOP_LEVELS]),
        k_spread=spread(s.k_bids, s.k_asks), pm_spread=spread(s.pm_bids, s.pm_asks),
        k_quote_age_ms=s.k_age_ms, pm_quote_age_ms=s.pm_age_ms,
        k_feed_lag_ms=(s.t - s.k_exchange_t) * 1000 if s.k_exchange_t else None,
        pm_feed_lag_ms=(s.t - s.pm_exchange_t) * 1000 if s.pm_exchange_t else None,
        k_updates_100ms=changes(tape, i, s.t - 0.1, "k"),
        pm_updates_100ms=changes(tape, i, s.t - 0.1, "pm"),
        open_cents=open_cents, peak_cents=peak,
        cents_change_50ms=edge.cents - cents_at(s.t - 0.05),
        cents_change_100ms=edge.cents - cents_at(s.t - 0.1),
        ms_since_peak=(s.t - peak_t) * 1000, states_since_open=i - first,
        seconds_to_close=stc, minutes_into_window=15 - stc / 60 if stc is not None else None,
        k_mid=k_mid, pm_mid=pm_mid, strike_distance=abs(ref - 0.5) if ref is not None else None,
        **cache.speed(ep, i, edge),
    )


# --- execution ----------------------------------------------------------------------------

@dataclass(frozen=True)
class ExecParams:
    """The executor and paper-trader settings an entry trades with (paper defaults)."""

    max_contracts: float = 10
    min_edge: float = 0.01
    leg1_limit: str = "edge"
    leg1_extra: float = 0.0
    hedge_extra: float = 0.0
    retry_allow: float = 0.03
    retries: int = 2
    hedge_delay: float = 0.0
    unwind_slip: float = 0.05
    depth_fraction: float = 0.5
    # Stress settings (docs/RESEARCH.md 7): the hedge leg's best level is gone (someone took it
    # first), and every unhedged contract is sold at the worst PM bid seen in the next 2 s.
    drop_hedge_top: bool = False
    worst_unwind: bool = False


@dataclass(frozen=True)
class Timing:
    """One trade's round trips and feed lags in seconds, and the fill model."""

    pm_s: float
    k_s: float
    lag_pm_s: float
    lag_k_s: float
    model: str = "lagged"
    # How much later than its arrival the PM order effectively meets the book: faster traders
    # take a stale quote before we reach it, so live fills far less than the tape shows at
    # arrival. Fitted on live attempts (research/calibrate.py); 0 reads the book at arrival.
    pm_fill_delay_s: float = 0.0

    def read_after_send(self, venue: str) -> float:
        """Returns how long after sending an order the book it fills against is read."""
        rt, lag = (self.pm_s, self.lag_pm_s) if venue == "pm" else (self.k_s, self.lag_k_s)
        return rt if self.model == "paper" else rt / 2 + lag  # exchange: Kalshi as lagged


@dataclass
class Outcome:
    """What one entry did."""

    outcome: str
    contracts_planned: float = 0.0
    expected_net: float = 0.0
    pm_limit: float | None = None
    k_limit: float | None = None
    leg1_contracts: float = 0.0
    leg2_contracts: float = 0.0
    unwound_contracts: float = 0.0
    stuck: float = 0.0
    pm_fill_price: float | None = None
    k_fill_price: float | None = None
    locked_net: float = 0.0
    unwind_loss: float = 0.0
    depth_limited: bool = False

    @property
    def profit(self) -> float:
        """Returns locked net minus unwind loss."""
        return self.locked_net - self.unwind_loss

    @property
    def both_filled(self) -> bool:
        """Returns True when the Kalshi leg hedged every PM contract."""
        return self.leg1_contracts > EPS and self.leg1_contracts - self.leg2_contracts <= EPS

    @property
    def one_sided(self) -> bool:
        """Returns True when some PM contracts could not be hedged."""
        return self.leg1_contracts - self.leg2_contracts > EPS


def take_first(fills: tuple[tuple[float, float], ...], n: float) -> list[tuple[float, float]]:
    """Returns the first n contracts of fills."""
    out, left = [], n
    for p, c in fills:
        if left <= EPS:
            break
        t = min(c, left)
        out.append((p, t))
        left -= t
    return out


WORST_UNWIND_S = 2.0


def worst_bid(tape: Tape, start: float, end: float, side: str) -> float | None:
    """Returns the lowest best bid for side seen on the tape in [start, end], or None."""
    worst = None
    i = max(tape.index_at(start), 0)
    while i < len(tape.states) and tape.times[i] <= end + EPS:
        s = tape.states[i]
        bids = sell_levels(s.pm_bids, s.pm_asks, side)
        if bids and (worst is None or bids[0][0] < worst):
            worst = bids[0][0]
        i += 1
    return worst


def simulate(ep: Episode, s: State, edge: PairEdge, params: ExecParams, timing: Timing
             ) -> Outcome:
    """Simulates one entry decided at state s and returns its outcome.

    The outcome is `unknown` when the tape ends before an order's book can be read.
    """
    pair, tape = ep.pair, ep.tape
    n = math.floor(min(edge.contracts, params.max_contracts) + 1e-9)
    if n < 1:
        return Outcome("refused")
    ka, pb = take_first(edge.fills_k, n), take_first(edge.fills_pm, n)
    kp, pp = max(p for p, _ in ka), max(p for p, _ in pb)
    expected = (n - sum(p * c for p, c in ka + pb) - kalshi_fee(ka, pair.k_rate, pair.k_quantum)
                - pm_fee(pb, pair.pm_rate))
    out = Outcome("refused", contracts_planned=n, expected_net=expected)
    if expected / n < params.min_edge - EPS:
        return out

    def book(t: float) -> State | str | None:
        return "beyond" if t > ep.until + EPS else tape.at(t)

    # Leg 1: PM.
    limit = pp
    if params.leg1_limit == "edge":
        budget = 1 - params.min_edge - (kp + pair.k_rate * kp * (1 - kp))
        best = max_buy_price(pair.pm_tick, pair.pm_rate, budget)
        limit = pp if best is None else max(best, pp)
    limit = round(limit + params.leg1_extra, 6)
    out.pm_limit = limit
    if timing.model == "exchange":
        arrive = s.t + timing.pm_s / 2 + timing.pm_fill_delay_s
        b = "beyond" if arrive > ep.until + EPS else tape.pm_at_exchange(arrive)
    else:
        b = book(s.t + timing.read_after_send("pm") + timing.pm_fill_delay_s)
    if b == "beyond":
        return replace(out, outcome="unknown")
    t = s.t + timing.pm_s
    if b is None or not b.pm_synced:
        out.outcome = "no_fill"
        return out
    levels1 = buy_levels(b.pm_bids, b.pm_asks, edge.pm_side)
    p1 = fill(levels1, limit, n, True, params.depth_fraction)
    f1 = sum(c for _, c in p1)
    out.depth_limited = n - f1 > EPS and len(p1) == len(levels1)
    if f1 <= EPS:
        out.outcome = "no_fill"
        return out
    cost1, fee1 = sum(p * c for p, c in p1), pm_fee(p1, pair.pm_rate)
    per1 = (cost1 + fee1) / f1
    out.leg1_contracts, out.pm_fill_price = f1, cost1 / f1

    # Leg 2: Kalshi, sized to the PM fill, at break-even then with the retry allowance.
    t += params.hedge_delay
    remaining, f2, cost2, fee2 = f1, 0.0, 0.0, 0.0
    for attempt in range(1 + params.retries):
        allow = params.hedge_extra if attempt == 0 else params.retry_allow
        price = max_buy_price(pair.k_tick, pair.k_rate, 1 - per1 + allow)
        if price is None:
            break
        if attempt == 0:
            out.k_limit = price
        if timing.model == "exchange":
            arrive = t + timing.k_s / 2
            b = "beyond" if arrive > ep.until + EPS else tape.at_exchange(arrive, "k")
        else:
            b = book(t + timing.read_after_send("k"))
        if b == "beyond":
            return replace(out, outcome="unknown")
        t += timing.k_s
        if b is not None and b.k_synced:
            levels2 = buy_levels(b.k_bids, b.k_asks, edge.k_side)
            if params.drop_hedge_top:
                levels2 = levels2[1:]
            p2 = fill(levels2, price, remaining, True, params.depth_fraction)
            got = sum(c for _, c in p2)
            if got > EPS:
                f2 += got
                cost2 += sum(p * c for p, c in p2)
                fee2 += kalshi_fee(p2, pair.k_rate, pair.k_quantum)
        remaining = f1 - f2
        if remaining <= EPS:
            break
    out.leg2_contracts = f2
    out.k_fill_price = cost2 / f2 if f2 > EPS else None
    if f2 > EPS:
        out.locked_net = f2 - f2 * per1 - (cost2 + fee2)

    if remaining > EPS and params.worst_unwind:
        worst = worst_bid(tape, t, min(t + WORST_UNWIND_S, ep.until), edge.pm_side)
        if worst is None:
            return replace(out, outcome="unknown")
        pieces = [(worst, remaining)]
        out.unwind_loss = remaining * per1 - (worst * remaining - pm_fee(pieces, pair.pm_rate))
        out.unwound_contracts = remaining
        out.outcome = "partial" if f2 > EPS else "unwound"
        return out

    # Unwind: sell what is left at the bid we see now minus the slippage.
    if remaining > EPS:
        now = tape.at(t)
        bids = sell_levels(now.pm_bids, now.pm_asks, edge.pm_side) if now else []
        sold = 0.0
        if bids:
            price = max(floor_tick(bids[0][0] - params.unwind_slip, pair.pm_tick), pair.pm_tick)
            b = book(t + timing.read_after_send("pm"))
            if b == "beyond":
                return replace(out, outcome="unknown")
            t += timing.pm_s
            if b is not None and b.pm_synced:
                pu = fill(sell_levels(b.pm_bids, b.pm_asks, edge.pm_side), price, remaining,
                          False, params.depth_fraction)
                sold = sum(c for _, c in pu)
                if sold > EPS:
                    proceeds = sum(p * c for p, c in pu) - pm_fee(pu, pair.pm_rate)
                    out.unwind_loss = sold * per1 - proceeds
        out.unwound_contracts = sold
        out.stuck = max(remaining - sold, 0.0)
        if out.stuck > EPS:
            # Marked at the PM bid then, or at zero without one.
            last = tape.at(t)
            marks = sell_levels(last.pm_bids, last.pm_asks, edge.pm_side) if last else []
            out.unwind_loss += out.stuck * (per1 - (marks[0][0] if marks else 0.0))
    if remaining <= EPS:
        out.outcome = "hedged"
    elif f2 > EPS:
        out.outcome = "partial"
    else:
        out.outcome = "unwound"
    return out


# --- strategies and runs ------------------------------------------------------------------

class Strategy(Protocol):
    """Decides, at a live taped state, whether to enter and with which settings."""

    name: str
    min_age: float

    def params(self) -> dict: ...
    def decide(self, state: DecisionState) -> ExecParams | None: ...


@dataclass(frozen=True)
class RunConfig:
    """How a replay run times its trades."""

    fill_model: str = DEFAULT_FILL_MODEL
    lag_pm_s: float = 0.082
    lag_k_s: float = 0.007
    max_age: float = 1.0
    seed: int = 1
    gate: object | None = None     # research.feedgate.FeedGate: refuse entries while it is behind
    # Refuse an entry while the PM book is older than this on PM's clock (receive time minus
    # its exchange time), then try again on the next state; None turns the gate off.
    max_pm_book_ms: float | None = None
    # Timing.pm_fill_delay_s for every trade of the run (the calibrated competition delay).
    pm_fill_delay_s: float = 0.0


@dataclass
class EpisodeResult:
    """One episode's row of a run: whether and how the strategy entered, and what happened."""

    episode: Episode
    entered: bool
    outcome: str
    state: DecisionState | None = None
    timing: Timing | None = None
    result: Outcome | None = None

    @property
    def profit(self) -> float:
        """Returns the trade's profit, or 0 without a trade."""
        return self.result.profit if self.result else 0.0


def replay_episode(ep: Episode, strategy: Strategy, draw: Callable[[float], tuple[float, float]],
                   config: RunConfig, cache: EdgeCache) -> EpisodeResult:
    """Shows the strategy each live state of ep from its min_age to max_age and simulates the
    first entry. Without an entry the outcome is not_alive (the opportunity ended first),
    skipped (the strategy declined while it was alive), unknown (our view of it ended) or
    feed_behind (the strategy wanted to enter but config.gate held every such state, as the
    live trader refuses while a feed is behind; it then tries again on the next state) or
    pm_stale (config.max_pm_book_ms held every such state)."""
    tape = ep.tape
    i = tape.first_at_or_after(ep.start + strategy.min_age)
    held = stale = False

    def none(outcome: str) -> EpisodeResult:
        return EpisodeResult(ep, False, "feed_behind" if held else
                             "pm_stale" if stale else outcome)

    while i < len(tape.states):
        s = tape.states[i]
        if ep.end is not None and s.t >= ep.end - 1e-6:
            return none("not_alive" if ep.terminated else "unknown")
        if s.t > ep.until + EPS:
            break
        if s.t - ep.start > config.max_age + EPS:
            return none("skipped")
        edge = cache.get(ep, i)
        if edge is not None and edge.contracts >= 1 and edge.net > 0:
            state = decision_state(ep, i, edge, cache)
            params = strategy.decide(state)
            if params is not None and config.gate is not None and config.gate.behind(s.t):
                held = True
                params = None
            if (params is not None and config.max_pm_book_ms is not None
                    and s.pm_exchange_t is not None
                    and (s.t - s.pm_exchange_t) * 1000 > config.max_pm_book_ms):
                stale = True
                params = None
            if params is not None:
                pm_s, k_s = draw(s.t)
                timing = Timing(pm_s, k_s, config.lag_pm_s, config.lag_k_s, config.fill_model,
                                config.pm_fill_delay_s)
                result = simulate(ep, s, edge, params, timing)
                return EpisodeResult(ep, True, result.outcome, state, timing, result)
        i += 1
    if ep.end is not None and ep.end <= ep.start + strategy.min_age and ep.terminated:
        return none("not_alive")
    return none("unknown")


def run(episodes: list[Episode], strategy: Strategy, latency_draw: Callable, config: RunConfig,
        cache: EdgeCache | None = None) -> list[EpisodeResult]:
    """Replays every episode under strategy. latency_draw(t, rng) returns (pm_s, k_s); each
    episode gets its own seeded random stream, so a result does not depend on which other
    episodes are in the run, and runs that differ only in strategy draw the same latencies.
    Pass one cache to runs over the same episodes and fees to price each state once."""
    cache = cache or EdgeCache()
    out = []
    for ep in episodes:
        rng = random.Random(f"{config.seed}:{ep.uid}")
        out.append(replay_episode(ep, strategy, lambda t, r=rng: latency_draw(t, r), config,
                                  cache))
    return out
