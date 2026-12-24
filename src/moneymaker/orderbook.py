from __future__ import annotations

import heapq
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

from moneymaker.models import BookSnapshot, PriceLevel, Side, Venue

ONE = Decimal(1)
ZERO = Decimal(0)
LAZY_TOP_N = 5
"""Levels iter_buy_levels takes from the cached top before sorting a side; the survival
recorder caches the same five."""
UNKNOWN = object()
"""Marks a best price that must be looked up again from the levels."""


class SequenceGap(Exception):
    def __init__(self, expected: int, got: int) -> None:
        """Records the expected and received sequence numbers."""
        super().__init__(f"sequence gap: expected {expected}, got {got}")
        self.expected = expected
        self.got = got


@dataclass(frozen=True)
class Fill:
    """Result of walking a book for a target size."""

    size: Decimal
    cost: Decimal
    worst_price: Decimal | None

    @property
    def avg_price(self) -> Decimal | None:
        """Returns the volume-weighted average price, or None when nothing filled."""
        return self.cost / self.size if self.size else None


@dataclass
class OrderBook:
    """Mutable L2 book for one binary market, stored in YES-perspective.

    yes_bids maps price -> size for resting bids on YES. yes_asks maps price -> size
    for resting offers to sell YES; a NO bid at p is a YES ask at 1 - p.
    """

    venue: Venue
    venue_market_id: str
    yes_bids: dict[Decimal, Decimal] = field(default_factory=dict)
    yes_asks: dict[Decimal, Decimal] = field(default_factory=dict)
    seq: int | None = None
    exchange_ts: datetime | None = None
    updated_ts: datetime | None = None
    synced: bool = False
    version: int = field(default=0, compare=False, repr=False)
    exchange_ns: int | None = field(default=None, compare=False, repr=False)
    """The exchange's own nanosecond stamp of the current state, where the venue sends one:
    finer than exchange_ts, it orders states of the same market arriving on several sockets."""
    _top: tuple | None = field(default=None, init=False, compare=False, repr=False)
    # Best YES bid and ask prices (None for an empty side), kept up to date as levels change.
    # UNKNOWN until first read, and again after the best level itself is removed.
    _bid: object = field(default=UNKNOWN, init=False, compare=False, repr=False)
    _ask: object = field(default=UNKNOWN, init=False, compare=False, repr=False)

    def invalidate(self) -> None:
        """Clears the book and marks it unsynced until the next full snapshot."""
        self.yes_bids.clear()
        self.yes_asks.clear()
        self.seq = None
        self.synced = False
        self.version += 1
        self._top = None
        self._bid = self._ask = None

    def top(self, n: int) -> tuple[tuple[tuple[Decimal, Decimal], ...],
                                   tuple[tuple[Decimal, Decimal], ...]]:
        """Returns the n best YES bids and asks as (price, size), best first.

        The result is cached until a change reaches the cached levels: a change deeper than
        the nth best level of a full side leaves the top n as it was.
        """
        cached = self._top
        if cached is not None and cached[0] == n:
            return cached[1]
        got = (tuple(heapq.nlargest(n, self.yes_bids.items())),
               tuple(heapq.nsmallest(n, self.yes_asks.items())))
        self._top = (n, got)
        return got

    def _level_changed(self, book_side: str, price: Decimal) -> None:
        """Drops the cached top levels unless price is deeper than the cached nth level."""
        cached = self._top
        if cached is None:
            return
        n, (bids, asks) = cached
        if book_side == "bid":
            if len(bids) == n and price < bids[-1][0]:
                return
        elif len(asks) == n and price > asks[-1][0]:
            return
        self._top = None

    def replace(
        self,
        yes_bids: Iterable[tuple[Decimal, Decimal]],
        yes_asks: Iterable[tuple[Decimal, Decimal]],
        seq: int | None = None,
        exchange_ts: datetime | None = None,
    ) -> None:
        """Replaces all levels with a full snapshot and marks the book synced.
        Levels with zero size are dropped.
        """
        self.yes_bids = {p: s for p, s in yes_bids if s > 0}
        self.yes_asks = {p: s for p, s in yes_asks if s > 0}
        self.seq = seq
        self.synced = True
        self._top = None
        self._bid = self._ask = UNKNOWN
        self._touch(exchange_ts)

    def take(self, other: OrderBook) -> None:
        """Replaces this book with other's levels by taking them over, not copying them,
        and leaves other cleared and unsynced until its next snapshot.

        other's levels hold no empty sizes already (it was filled by replace), so this
        equals replace(other's levels) without building and filtering both sides again.
        """
        bids, asks = other.yes_bids, other.yes_asks
        other.yes_bids, other.yes_asks = {}, {}
        other.invalidate()
        self.replace((), (), seq=other.seq, exchange_ts=other.exchange_ts)
        self.yes_bids, self.yes_asks = bids, asks

    def check_seq(self, seq: int | None) -> None:
        """Raises SequenceGap when seq does not directly follow the last applied seq."""
        if seq is None or self.seq is None:
            return
        if seq != self.seq + 1:
            raise SequenceGap(self.seq + 1, seq)

    def set_level(
        self,
        book_side: str,
        price: Decimal,
        size: Decimal,
        seq: int | None = None,
        exchange_ts: datetime | None = None,
    ) -> None:
        """Sets absolute size at a level of 'bid' or 'ask'; size 0 removes it."""
        self.check_seq(seq)
        levels = self._levels(book_side)
        self._level_changed(book_side, price)
        if size <= 0:
            levels.pop(price, None)
        else:
            levels[price] = size
        self._track_best(book_side, price, size > 0)
        if seq is not None:
            self.seq = seq
        self._touch(exchange_ts)

    def apply_delta(
        self,
        book_side: str,
        price: Decimal,
        delta: Decimal,
        seq: int | None = None,
        exchange_ts: datetime | None = None,
    ) -> None:
        """Adds delta contracts at a level of 'bid' or 'ask'; non-positive results remove it."""
        self.check_seq(seq)
        levels = self._levels(book_side)
        self._level_changed(book_side, price)
        new_size = levels.get(price, ZERO) + delta
        if new_size <= 0:
            levels.pop(price, None)
        else:
            levels[price] = new_size
        self._track_best(book_side, price, new_size > 0)
        if seq is not None:
            self.seq = seq
        self._touch(exchange_ts)

    def _track_best(self, book_side: str, price: Decimal, present: bool) -> None:
        """Keeps the tracked best price of book_side right after the level at price changed.

        A level added or grown at a better price becomes the best; removing the best level
        leaves the best UNKNOWN until it is next read. Other changes cannot move it.
        """
        if book_side == "bid":
            best = self._bid
            if best is UNKNOWN:
                return
            if present:
                if best is None or price > best:
                    self._bid = price
            elif price == best:
                self._bid = UNKNOWN
        else:
            best = self._ask
            if best is UNKNOWN:
                return
            if present:
                if best is None or price < best:
                    self._ask = price
            elif price == best:
                self._ask = UNKNOWN

    def best_bid_price(self) -> Decimal | None:
        """Returns the highest YES bid price, or None when there are no bids."""
        p = self._bid
        if p is UNKNOWN:
            p = self._bid = max(self.yes_bids) if self.yes_bids else None
        return p  # type: ignore[return-value]

    def best_ask_price(self) -> Decimal | None:
        """Returns the lowest YES ask price, or None when there are no asks."""
        p = self._ask
        if p is UNKNOWN:
            p = self._ask = min(self.yes_asks) if self.yes_asks else None
        return p  # type: ignore[return-value]

    def best_bid(self) -> tuple[Decimal, Decimal] | None:
        """Returns the highest YES bid as (price, size), or None when there are no bids."""
        p = self.best_bid_price()
        return None if p is None else (p, self.yes_bids[p])

    def best_ask(self) -> tuple[Decimal, Decimal] | None:
        """Returns the lowest YES ask as (price, size), or None when there are no asks."""
        p = self.best_ask_price()
        return None if p is None else (p, self.yes_asks[p])

    def is_crossed(self) -> bool:
        """Returns True when the best bid is at or above the best ask."""
        bid, ask = self.best_bid(), self.best_ask()
        return bid is not None and ask is not None and bid[0] >= ask[0]

    def buy_levels(self, side: Side) -> list[tuple[Decimal, Decimal]]:
        """Returns the levels available to a buyer of side, best price first."""
        if side is Side.YES:
            return sorted(self.yes_asks.items())
        return sorted(((ONE - p, s) for p, s in self.yes_bids.items()))

    def sell_levels(self, side: Side) -> list[tuple[Decimal, Decimal]]:
        """Returns the levels available to a seller of side, best price first."""
        if side is Side.YES:
            return sorted(self.yes_bids.items(), reverse=True)
        return sorted(((ONE - p, s) for p, s in self.yes_asks.items()), reverse=True)

    def iter_buy_levels(self, side: Side) -> Iterator[tuple[Decimal, Decimal]]:
        """Yields the levels available to a buyer of side, best price first, as buy_levels
        returns them, without sorting the whole side unless the reader gets past the top.

        The first levels come from the cached top levels (computed if need be); only a
        reader that uses them all and wants more pays for sorting the side.
        """
        cached = self._top
        n = cached[0] if cached is not None and cached[0] >= 1 else LAZY_TOP_N
        bids, asks = self.top(n)
        if side is Side.YES:
            yield from asks
            if len(asks) == n and len(self.yes_asks) > n:
                yield from sorted(self.yes_asks.items())[n:]
            return
        for p, s in bids:
            yield ONE - p, s
        if len(bids) == n and len(self.yes_bids) > n:
            yield from sorted((ONE - p, s) for p, s in self.yes_bids.items())[n:]

    def best_buy_price(self, side: Side) -> Decimal | None:
        """Returns the best price a buyer of side pays, or None when there is nothing to buy.

        Equals buy_levels(side)[0][0] without sorting the side.
        """
        if side is Side.YES:
            return self.best_ask_price()
        p = self.best_bid_price()
        return None if p is None else ONE - p

    def walk(self, side: Side, size: Decimal, limit: Decimal | None = None) -> Fill:
        """Simulates buying up to size contracts of side, stopping at limit price if given."""
        remaining, cost, worst = size, ZERO, None
        for price, avail in self.buy_levels(side):
            if remaining <= 0 or (limit is not None and price > limit):
                break
            take = min(avail, remaining)
            cost += take * price
            remaining -= take
            worst = price
        return Fill(size=size - remaining, cost=cost, worst_price=worst)

    def snapshot(self, depth: int | None = None) -> BookSnapshot:
        """Returns an immutable BookSnapshot, optionally truncated to depth levels per side."""
        bids = sorted(self.yes_bids.items(), reverse=True)[:depth]
        asks = sorted(self.yes_asks.items())[:depth]
        return BookSnapshot(
            venue=self.venue,
            venue_market_id=self.venue_market_id,
            yes_bids=tuple(PriceLevel(price=p, size=s) for p, s in bids),
            yes_asks=tuple(PriceLevel(price=p, size=s) for p, s in asks),
            exchange_ts=self.exchange_ts,
            received_ts=self.updated_ts or datetime.now(UTC),
            seq=self.seq,
        )

    def _levels(self, book_side: str) -> dict[Decimal, Decimal]:
        """Returns the bid or ask level map for book_side."""
        if book_side == "bid":
            return self.yes_bids
        if book_side == "ask":
            return self.yes_asks
        raise ValueError(f"book_side must be 'bid' or 'ask', got {book_side!r}")

    def _touch(self, exchange_ts: datetime | None) -> None:
        """Updates the exchange timestamp when given and sets updated_ts to now."""
        if exchange_ts is not None:
            self.exchange_ts = exchange_ts
        self.updated_ts = datetime.now(UTC)
        self.version += 1
