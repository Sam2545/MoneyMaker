from datetime import UTC, datetime, timedelta

from moneymaker.matching.review import template
from moneymaker.matching.store import Routed
from moneymaker.models import Market, MarketStatus, Venue
from moneymaker.monitor import MonitoredPair
from moneymaker.next_window import (
    NextWindow,
    kalshi_close,
    kalshi_ticker,
    merge,
    next_ids,
    pm_slug,
    pm_start,
    successor,
)
from moneymaker.orderbook import OrderBook

K_RULES = ("If the price of BTC at 8:00 PM ET on Dec 23, 2026 is above the price at 7:45 PM ET, "
           "then the market resolves to Yes.")
PM_RULES = "This market will settle to Up if the Bitcoin price at 8:00PM ET on Dec 23, 2026 is up."


def market(venue, mid, close, rules, status=MarketStatus.OPEN, raw_status=None):
    return Market(venue=venue, venue_market_id=mid, title="t", rules=rules, close_time=close,
                  status=status, raw={"status": raw_status} if raw_status else {})


def current_pair():
    close = datetime(2026, 12, 24, 1, tzinfo=UTC)
    k = market(Venue.KALSHI, "KXBTC15M-26DEC232000-00", close, K_RULES)
    p = market(Venue.POLYMARKET_US, "cpc-btc-updown-15m-2026-12-24-0045z", close, PM_RULES)
    return MonitoredPair(k, p, "auto_approved", Routed("auto_approved", "equivalent", "same", "-"),
                         "btc", template(k.venue_market_id, p.venue_market_id))


NEXT_K_RULES = K_RULES.replace("8:00", "8:15").replace("7:45", "8:00")


def next_markets(k_status="initialized", pm_status="MARKET_STATUS_CLOSED", k_rules=NEXT_K_RULES):
    close = datetime(2026, 12, 24, 1, 15, tzinfo=UTC)
    k = market(Venue.KALSHI, "KXBTC15M-26DEC232015-15", close, k_rules,
               status=MarketStatus.CLOSED, raw_status=k_status)
    p = market(Venue.POLYMARKET_US, "cpc-btc-updown-15m-2026-12-24-0100z", close,
               PM_RULES.replace("8:00", "8:15"), status=MarketStatus.CLOSED,
               raw_status=pm_status)
    return k, p


def test_names_follow_from_the_clock():
    """Kalshi names the close in Eastern time, Polymarket the start in UTC; the next window
    crosses midnight on both."""
    assert kalshi_close("KXBTC15M-26DEC232000-00") == datetime(2026, 12, 24, 1, tzinfo=UTC)
    assert pm_start("cpc-btc-updown-15m-2026-12-24-0045z") == datetime(2026, 12, 24, 0, 45,
                                                                        tzinfo=UTC)
    assert next_ids("KXBTC15M-26DEC232000-00", "cpc-btc-updown-15m-2026-12-24-0045z") == (
        "KXBTC15M-26DEC232015-15", "cpc-btc-updown-15m-2026-12-24-0100z",
        datetime(2026, 12, 24, 1, tzinfo=UTC))
    assert kalshi_ticker("KXETH15M", datetime(2026, 12, 24, 5, tzinfo=UTC)) == \
        "KXETH15M-26DEC240000-00"
    assert pm_slug("cpcsol-sol-updown-15m", datetime(2026, 12, 23, 23, 45, tzinfo=UTC)) == \
        "cpcsol-sol-updown-15m-2026-12-23-2345z"


def test_names_of_different_windows_or_other_series_are_not_followed():
    assert next_ids("KXBTC15M-26DEC232000-00", "cpc-btc-updown-15m-2026-12-24-0030z") is None
    assert next_ids("KXBTCD-26DEC2320-T100000", "cpc-btc-updown-15m-2026-12-24-0045z") is None
    assert next_ids("KXBTC15M-26DEC232000-15", "cpc-btc-updown-15m-2026-12-24-0045z") is None


def test_a_listed_next_window_with_the_same_rules_becomes_an_open_pair():
    prev = current_pair()
    k, p = next_markets()
    pair, why = successor(prev, k, p, datetime(2026, 12, 24, 1, tzinfo=UTC))
    assert why == "" and pair.key == (k.venue_market_id, p.venue_market_id)
    assert pair.kalshi.status is MarketStatus.OPEN and pair.pm.status is MarketStatus.OPEN
    assert (pair.status, pair.routed, pair.asset) == (prev.status, prev.routed, prev.asset)


def test_a_next_window_is_refused_when_anything_differs():
    prev = current_pair()
    opens = datetime(2026, 12, 24, 1, tzinfo=UTC)
    k, p = next_markets(k_rules="Something else entirely about ETH.")
    assert successor(prev, k, p, opens)[1] == "kalshi rules differ from the previous window"
    k, p = next_markets(k_status="closed")
    assert successor(prev, k, p, opens)[1] == "kalshi market is closed"
    k, p = next_markets(pm_status="MARKET_STATUS_RESOLVED")
    assert successor(prev, k, p, opens)[0] is None
    k, _ = next_markets()
    assert successor(prev, k, None, opens)[1] == "not listed yet"
    k, p = next_markets()
    k = k.model_copy(update={"close_time": k.close_time + timedelta(minutes=15)})
    assert successor(prev, k, p, opens)[1].startswith("kalshi closes")


class Venues:
    def __init__(self, k, p):
        self.k, self.p, self.asked = k, p, []

    async def get_market(self, mid):
        self.asked.append(mid)
        return self.k if mid.startswith("KX") else self.p


async def test_the_next_window_is_fetched_early_offered_before_its_open_and_traded_from_it():
    prev = current_pair()
    k, p = next_markets()
    venues = Venues(k, p)
    w = NextWindow()
    close = datetime(2026, 12, 24, 1, tzinfo=UTC)
    assert w.wanted([prev], close - timedelta(seconds=90), 0.0) == []      # too early
    assert w.wanted([prev], close - timedelta(seconds=50), 0.0) == [(prev, close)]
    assert await w.fetch([(prev, close)], venues, venues, 0.0) == 1
    assert venues.asked == ["KXBTC15M-26DEC232015-15", "cpc-btc-updown-15m-2026-12-24-0100z"]
    assert w.wanted([prev], close - timedelta(seconds=40), 10.0) == []     # already have it
    nxt = w.pairs[(k.venue_market_id, p.venue_market_id)]
    assert not w.due_to_offer(close - timedelta(seconds=10))
    assert w.offer(close - timedelta(seconds=10)) == []
    assert w.due_to_offer(close - timedelta(seconds=4))
    assert w.offer(close - timedelta(seconds=4)) == [nxt]
    assert not w.due_to_offer(close - timedelta(seconds=3))
    assert not w.ready(nxt, close - timedelta(seconds=1))
    assert w.ready(nxt, close) and w.ready(prev, close - timedelta(seconds=1))
    assert merge([prev], [nxt, prev]) == [prev, nxt]
    w.offer(close + timedelta(minutes=15))
    assert not w.pairs and not w.opens


async def test_a_failed_or_refused_fetch_waits_before_trying_again():
    prev = current_pair()
    w = NextWindow()
    close = datetime(2026, 12, 24, 1, tzinfo=UTC)
    venues = Venues(None, None)
    assert await w.fetch([(prev, close)], venues, venues, 0.0) == 0
    assert w.wanted([prev], close - timedelta(seconds=30), 3.0) == []
    assert w.wanted([prev], close - timedelta(seconds=30), 6.0) == [(prev, close)]


async def test_an_opened_next_window_whose_book_never_synced_is_resubscribed_once():
    prev = current_pair()
    k, p = next_markets()
    w = NextWindow()
    await w.fetch([(prev, datetime(2026, 12, 24, 1, tzinfo=UTC))], Venues(k, p), Venues(k, p), 0.0)
    close = datetime(2026, 12, 24, 1, tzinfo=UTC)
    w.offer(close - timedelta(seconds=4))
    pm_book = OrderBook(Venue.POLYMARKET_US, p.venue_market_id)
    pm_book.replace([], [])
    books = {("pm", p.venue_market_id): pm_book}
    assert w.unsynced(books, close + timedelta(seconds=1)) == set()      # still in its grace
    assert w.unsynced(books, close + timedelta(seconds=4)) == {"kalshi"}
    assert w.unsynced(books, close + timedelta(seconds=5)) == set()      # once only


async def test_after_kalshis_nightly_gap_the_first_window_follows_the_last_pair():
    """Kalshi lists no 15-minute windows closing 3:15-5:00 AM ET: once nothing is watched, the
    window opening at 10:00 UTC should be fetched from the last pair before the gap."""
    from moneymaker.next_window import ids_at

    prev = current_pair()  # closes 01:00 UTC
    w = NextWindow()
    w.wanted([prev], datetime(2026, 12, 24, 0, 50, tzinfo=UTC), 0.0)  # remembered
    opens = datetime(2026, 12, 24, 3, tzinfo=UTC)
    assert w.wanted([], opens - timedelta(minutes=5), 10.0) == []
    assert w.wanted([], opens - timedelta(seconds=30), 10.0) == [(prev, opens)]
    assert ids_at(*prev.key, opens) == ("KXBTC15M-26DEC232215-15",
                                       "cpc-btc-updown-15m-2026-12-24-0300z", opens)
    assert ids_at(*prev.key, opens + timedelta(minutes=7)) is None
    assert w.wanted([], datetime(2026, 12, 24, 5, 30, tzinfo=UTC), 20.0) == []  # let go
