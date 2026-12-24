"""Prefetches the next 15-minute window's pairs before it opens, for the live process.

The live process watches three 15-minute crypto pairs (BTC, ETH, SOL). Each window's market
names follow from the clock: Kalshi's ticker carries the window's close in Eastern time
(KXBTC15M-26DEC232000-00 closes 8:00 PM ET) and Polymarket's slug its start in UTC
(cpc-btc-updown-15m-2026-12-24-0045z starts 00:45 UTC). Both venues list the next windows ahead:
Polymarket hours before, Kalshi as "initialized" until its open. The template matcher only
fetches open markets, so it finds a new window a few seconds after the rollover; this module
fetches just the six next markets PREFETCH_S before the close, checks each pair against the
one it follows, and has the live process subscribe its books SUBSCRIBE_LEAD_S before the open,
so trading can start at the open. Trades wait for the open (ready()). The matcher keeps
running as before and stores the same pairs.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import structlog

from moneymaker.matching.autoapprove import rules_fingerprint
from moneymaker.matching.review import template as series_template
from moneymaker.models import Market, MarketStatus

log = structlog.get_logger(__name__)

EASTERN = ZoneInfo("America/New_York")
WINDOW = timedelta(minutes=15)
PREFETCH_S = 60.0
RETRY_S = 5.0
SUBSCRIBE_LEAD_S = 5.0
# A successor whose Kalshi or PM book has not synced this long after its open is resubscribed
# once (a venue may not send a book for a market before it opens).
SYNC_GRACE_S = 3.0
# How long a series no longer watched is followed (Kalshi's nightly gap is 1 h 45 min).
FOLLOW_GAP = timedelta(hours=4)
MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
_KALSHI = re.compile(r"(?P<series>[A-Z0-9]+15M)-(?P<yy>\d{2})(?P<mon>[A-Z]{3})(?P<dd>\d{2})"
                     r"(?P<hh>\d{2})(?P<mi>\d{2})-(?P<mm>\d{2})")
_PM = re.compile(r"(?P<prefix>.+-15m)-(?P<y>\d{4})-(?P<mo>\d{2})-(?P<d>\d{2})-(?P<hh>\d{2})"
                 r"(?P<mi>\d{2})z")


def kalshi_close(ticker: str) -> datetime | None:
    """Returns the close time (UTC) a 15-minute Kalshi ticker names, or None."""
    m = _KALSHI.fullmatch(ticker)
    if m is None or m["mon"] not in MONTHS or m["mi"] != m["mm"]:
        return None
    et = datetime(2000 + int(m["yy"]), MONTHS.index(m["mon"]) + 1, int(m["dd"]),
                  int(m["hh"]), int(m["mi"]), tzinfo=EASTERN)
    return et.astimezone(UTC)


def kalshi_ticker(series: str, close: datetime) -> str:
    """Returns the 15-minute Kalshi ticker of series for the window closing at close."""
    et = close.astimezone(EASTERN)
    return f"{series}-{et:%y}{MONTHS[et.month - 1]}{et:%d%H%M}-{et:%M}"


def pm_start(slug: str) -> datetime | None:
    """Returns the start time (UTC) a 15-minute Polymarket slug names, or None."""
    m = _PM.fullmatch(slug)
    if m is None:
        return None
    return datetime(int(m["y"]), int(m["mo"]), int(m["d"]), int(m["hh"]), int(m["mi"]),
                    tzinfo=UTC)


def pm_slug(prefix: str, start: datetime) -> str:
    """Returns the 15-minute Polymarket slug of prefix for the window starting at start."""
    return f"{prefix}-{start.astimezone(UTC):%Y-%m-%d-%H%M}z"


def next_ids(kalshi_id: str, pm_id: str) -> tuple[str, str, datetime] | None:
    """Returns the next window's (Kalshi ticker, PM slug, open time) after the pair kalshi_id /
    pm_id, or None when the names are not 15-minute ones or name different windows."""
    close = kalshi_close(kalshi_id)
    return None if close is None else ids_at(kalshi_id, pm_id, close)


def ids_at(kalshi_id: str, pm_id: str, opens: datetime) -> tuple[str, str, datetime] | None:
    """Returns the (Kalshi ticker, PM slug, open time) of the same series' window opening at
    opens, a later quarter hour, or None when the names are not 15-minute ones of one window.
    Kalshi lists no 15-minute windows closing 3:15-5:00 AM ET, so the first window after that
    gap follows the last pair before it."""
    k, p = _KALSHI.fullmatch(kalshi_id), _PM.fullmatch(pm_id)
    close, start = kalshi_close(kalshi_id), pm_start(pm_id)
    if k is None or p is None or close is None or start is None or close - start != WINDOW:
        return None
    if opens < close or (opens - close) % WINDOW:
        return None
    return kalshi_ticker(k["series"], opens + WINDOW), pm_slug(p["prefix"], opens), opens


def next_open(wall: datetime) -> datetime:
    """Returns the first quarter hour (UTC) after wall."""
    base = wall.astimezone(UTC).replace(minute=wall.minute // 15 * 15, second=0, microsecond=0)
    return base + WINDOW


def successor(prev, k: Market | None, p: Market | None, opens: datetime):
    """Returns the pair following prev from the fetched markets k and p, or None with why.

    Both must be the names ids_at gives for the window opening at opens, carry the same rules
    fingerprints as prev's markets (the same template, only the dates and numbers differ), form
    the same template, close one window after opens, and each be open or listed but not yet open
    (upcoming). The pair keeps prev's approval and routing; its markets are marked open, as
    they will be when trades are allowed (from opens on).
    """
    from moneymaker.monitor import MonitoredPair

    if k is None or p is None:
        return None, "not listed yet"
    want = ids_at(prev.kalshi.venue_market_id, prev.pm.venue_market_id, opens)
    if want is None or (k.venue_market_id, p.venue_market_id) != want[:2]:
        return None, "unexpected market ids"
    if rules_fingerprint(k.rules) != rules_fingerprint(prev.kalshi.rules):
        return None, "kalshi rules differ from the previous window"
    if rules_fingerprint(p.rules) != rules_fingerprint(prev.pm.rules):
        return None, "pm rules differ from the previous window"
    if series_template(k.venue_market_id, p.venue_market_id) != prev.template:
        return None, "template differs"
    if k.close_time != opens + WINDOW:
        return None, f"kalshi closes {k.close_time}, not {opens + WINDOW}"
    if not upcoming(k, "kalshi"):
        return None, f"kalshi market is {k.raw.get('status') or k.status.value}"
    if not upcoming(p, "pm"):
        return None, f"pm market is {p.raw.get('status') or p.status.value}"
    k = k.model_copy(update={"status": MarketStatus.OPEN})
    p = p.model_copy(update={"status": MarketStatus.OPEN})
    return MonitoredPair(k, p, prev.status, prev.routed, prev.asset, prev.template), ""


def upcoming(m: Market, venue: str) -> bool:
    """Returns True when m is open or listed but not yet open. Kalshi lists the next windows
    as "initialized"; Polymarket marks them MARKET_STATUS_CLOSED until they start (a window
    that already ran fails the close-time check before this)."""
    if m.status is MarketStatus.OPEN:
        return True
    raw = (m.raw or {}).get("status")
    return raw == "initialized" if venue == "kalshi" else raw == "MARKET_STATUS_CLOSED"


@dataclass
class NextWindow:
    """The live process's prefetched next-window pairs, keyed by pair key, with their opens."""

    prefetch_s: float = PREFETCH_S
    retry_s: float = RETRY_S
    lead_s: float = SUBSCRIBE_LEAD_S
    pairs: dict[tuple[str, str], object] = field(default_factory=dict)
    opens: dict[tuple[str, str], datetime] = field(default_factory=dict)
    # Predecessor key -> loop time of the last attempt, and keys already offered to the books.
    tried: dict[tuple[str, str], float] = field(default_factory=dict)
    offered: set[tuple[str, str]] = field(default_factory=set)
    resynced: set[tuple[str, str]] = field(default_factory=set)
    # The last watched pair of each series template, followed across Kalshi's nightly gap.
    last: dict[str, object] = field(default_factory=dict)

    def wanted(self, watched, wall: datetime, now: float) -> list:
        """Returns (pair, opens) for each series whose next window should be fetched now: it
        opens within prefetch_s, has 15-minute names, no prefetched pair yet and no attempt in
        retry_s. A series no longer watched (Kalshi's nightly gap) follows its last pair."""
        for p in watched:
            self.last[p.template] = p
        for t, p in list(self.last.items()):  # a series gone for good is let go
            if p.closes_by(wall - FOLLOW_GAP):
                del self.last[t]
        watched_templates = {p.template for p in watched}
        anchors = list(watched) + [p for t, p in self.last.items() if t not in watched_templates]
        opens = next_open(wall)
        if not 0 < (opens - wall).total_seconds() <= self.prefetch_s:
            return []
        have = set(self.pairs)
        out, seen = [], set()
        for p in anchors:
            ids = ids_at(*p.key, opens)
            if ids is None or ids[:2] in have or p.template in seen:
                continue
            if now - self.tried.get(p.key, float("-inf")) < self.retry_s:
                continue
            seen.add(p.template)
            out.append((p, opens))
        return out

    async def fetch(self, prevs, kalshi, pm, now: float) -> int:
        """Fetches the windows (prev, opens) from wanted (one request per market) and keeps
        the ones that check out; returns how many were added."""
        import asyncio

        added = 0
        for prev, opens in prevs:
            self.tried[prev.key] = now
            ids = ids_at(*prev.key, opens)
            if ids is None:
                continue
            k_id, p_id, opens = ids
            try:
                k, p = await asyncio.gather(kalshi.get_market(k_id), pm.get_market(p_id))
            except Exception as exc:
                log.info("next_window.fetch_failed", kalshi=k_id, pm=p_id, error=repr(exc)[:200])
                continue
            pair, why = successor(prev, k, p, opens)
            if pair is None:
                log.info("next_window.skipped", kalshi=k_id, pm=p_id, reason=why)
                continue
            self.pairs[pair.key] = pair
            self.opens[pair.key] = opens
            added += 1
            log.info("next_window.ready", kalshi=k_id, pm=p_id, opens=opens.isoformat())
        return added

    def due_to_offer(self, wall: datetime) -> bool:
        """Returns True when a prefetched pair has reached its subscribe time and was not yet
        offered to the books (the live process then rereads its pairs)."""
        return any(k not in self.offered and (o - wall).total_seconds() <= self.lead_s
                   for k, o in self.opens.items())

    def offer(self, wall: datetime) -> list:
        """Returns the prefetched pairs to watch now: those within lead_s of their open or
        open, not closed; forgets closed ones."""
        out = []
        for key, pair in list(self.pairs.items()):
            if pair.closes_by(wall):
                self.forget(key)
                continue
            if (self.opens[key] - wall).total_seconds() <= self.lead_s:
                self.offered.add(key)
                out.append(pair)
        return out

    def forget(self, key) -> None:
        """Drops a prefetched pair."""
        self.pairs.pop(key, None)
        self.opens.pop(key, None)
        self.offered.discard(key)
        self.resynced.discard(key)

    def ready(self, pair, wall: datetime) -> bool:
        """Returns False while pair is a prefetched pair that has not opened yet."""
        opens = self.opens.get(pair.key)
        return opens is None or wall >= opens

    def unsynced(self, books, wall: datetime) -> set[str]:
        """Returns the venues ("kalshi", "pm") whose book of an opened, offered successor has
        not synced SYNC_GRACE_S after its open, each pair once."""
        venues = set()
        for key in list(self.offered):
            opens = self.opens.get(key)
            if opens is None or key in self.resynced:
                continue
            if (wall - opens).total_seconds() < SYNC_GRACE_S:
                continue
            k_id, p_id = key
            for venue, mid in (("kalshi", k_id), ("pm", p_id)):
                book = books.get((venue, mid))
                if book is None or not book.synced:
                    venues.add(venue)
            self.resynced.add(key)
        return venues


def merge(pairs: list, extra: list) -> list:
    """Returns pairs plus the extra pairs whose keys they lack, sorted by key."""
    have = {p.key for p in pairs}
    return sorted([*pairs, *(p for p in extra if p.key not in have)], key=lambda q: q.key)
