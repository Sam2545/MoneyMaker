"""Plain names for Kalshi tickers in messages people read on a phone.

KXBTC15M-26DEC211215-15 is Kalshi's BTC 15-minute up-or-down series (KXBTC15M), for the window
closing 2026 Dec 21 at 12:15 Eastern; the trailing -15 repeats the minute. Daily and hourly series
end in D or H, and their tickers can end in a strike, such as -T47999.99 ("above $47,999.99").
"""
from __future__ import annotations

import re
from datetime import datetime
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")
PACIFIC = ZoneInfo("America/Los_Angeles")
SERIES = re.compile(r"^KX(?P<asset>[A-Z]+?)(?P<kind>15M|D|H)?$")
TICKER = re.compile(r"^(?P<series>KX[A-Z0-9]+)-(?P<yy>\d{2})(?P<mon>[A-Z]{3})(?P<dd>\d{2})"
                    r"(?P<hh>\d{2})(?P<mm>\d{2})?(?:-(?P<rest>.+))?$")
KINDS = {"15M": "15-min up/down", "H": "hourly", "D": "daily", None: ""}
MONTHS = {m: i for i, m in enumerate(
    ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"), 1)}


def series_label(series: str) -> str:
    """Returns "BTC 15-min up/down" for KXBTC15M, or the series itself when unknown."""
    m = SERIES.match(series)
    if not m:
        return series
    return f"{m['asset']} {KINDS[m['kind']]}".strip()


def ticker_close(ticker: str) -> datetime | None:
    """Returns the close time written in a Kalshi ticker (Eastern), or None."""
    m = TICKER.match(ticker)
    if not m or m["mon"] not in MONTHS:
        return None
    try:
        return datetime(2000 + int(m["yy"]), MONTHS[m["mon"]], int(m["dd"]), int(m["hh"]),
                        int(m["mm"] or 0), tzinfo=EASTERN)
    except ValueError:
        return None


def market_label(ticker: str, close: datetime | None = None, *, day: bool = False) -> str:
    """Returns a readable name for a Kalshi market, such as
    "BTC 15-min up/down · closes 9:15 AM PT", or "BTC daily above $47,999.99 · closes 2 PM PT".

    close overrides the time in the ticker; day adds the date ("Dec 21 9:15 AM PT"). Unknown
    tickers come back unchanged.
    """
    m = TICKER.match(ticker)
    if not m:
        return ticker
    name = series_label(m["series"])
    rest = m["rest"] or ""
    strike = re.match(r"^([TB])(\d+(?:\.\d+)?)$", rest)
    if strike:
        value = float(strike[2])
        word = "above" if strike[1] == "T" else "range at"
        name += f" {word} ${value:,.2f}".replace(".00", "")
    when = close or ticker_close(ticker)
    if when is None:
        return name
    local = when.astimezone(PACIFIC)
    fmt = "%b %-d %-I:%M %p" if day else "%-I:%M %p"
    return f"{name} · closes {local.strftime(fmt).replace(':00 ', ' ')} PT"


SHORT_KINDS = {"15M": "15m", "H": "hourly", "D": "daily", None: ""}


def short_series(series: str) -> str:
    """Returns "SOL 15m" for KXSOL15M, "ETH daily" for KXETHD; else the series itself."""
    s = SERIES.match(series)
    return f"{s['asset']} {SHORT_KINDS[s['kind']]}".strip() if s else series


def short_label(ticker: str) -> str:
    """Returns a name short enough for a 40-character phone line: "SOL 15m, closes 9:15" for a
    15-minute market, "ETH daily above $1,474.99" for a daily strike; else the ticker."""
    m = TICKER.match(ticker)
    s = SERIES.match(m["series"]) if m else None
    if not m or not s:
        return ticker[:28]
    name = f"{s['asset']} {SHORT_KINDS[s['kind']]}".strip()
    strike = re.match(r"^([TB])(\d+(?:\.\d+)?)$", m["rest"] or "")
    if strike:
        word = "above" if strike[1] == "T" else "at"
        return f"{name} {word} ${float(strike[2]):,.2f}".replace(".00", "")
    close = ticker_close(ticker)
    if close is None:
        return name
    return f"{name}, closes {close.astimezone(PACIFIC):%-I:%M}"
