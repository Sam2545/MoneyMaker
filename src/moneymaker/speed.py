"""Market speed at a decision: how fast both books' YES mids moved in the seconds before it.

The metrics read top-of-book samples about every SAMPLE_S: in research the recorder's
pair_marks (survival/recorder.py), live the live process's own SpeedTape. Both feed the same
speed_metrics, so a replayed decision and a live one carry the same numbers. They are features
for a model of whether a trade is worth making (docs/RESEARCH.md 4.1); no trading rule reads
them. A study of Dec 21-24 found that no threshold rule on them beat the live rule, while the
fastest fifth of fills earned about nothing (docs/RESEARCH.md section 1).

All values are cents of the YES mid, (best bid + best ask) / 2, of each venue's own book:

- k_vol_2s, k_vol_5s, pm_vol_2s, pm_vol_5s: realized volatility over the last 2 or 5 s, the
  square root of the summed squared changes between consecutive samples.
- k_adverse_1s, pm_adverse_1s: how far the price of the side about to be bought on that venue
  rose over the last second (negative when it fell).
- gap_move_2s: how far the two venues moved apart over the last 2 s, the size of the Kalshi
  move minus the PM move in Kalshi's terms (a PM YES that is Kalshi NO counts inverted).

A metric is None when the samples it needs are missing: a sample counts for time t only when it
is at most TOLERANCE_S older than t, and an unsynced or one-sided book has no mid.
"""

from __future__ import annotations

import bisect
import itertools
import math
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from decimal import Decimal
from typing import Any

from moneymaker.models import Side

SAMPLE_S = 0.25
TOLERANCE_S = 0.4
KEEP_S = 30.0
METRICS = ("k_vol_2s", "k_vol_5s", "pm_vol_2s", "pm_vol_5s", "k_adverse_1s",
           "pm_adverse_1s", "gap_move_2s")
Mid = float | None


def mid_cents(bid: Decimal | float | None, ask: Decimal | float | None) -> Mid:
    """Returns the YES mid in cents, or None without both sides."""
    if bid is None or ask is None:
        return None
    return float(bid + ask) * 50


def realized_vol(mids: Iterable[Mid]) -> float | None:
    """Returns the square root of the summed squared steps between the known mids, or None
    with fewer than two."""
    known = [m for m in mids if m is not None]
    if len(known) < 2:
        return None
    return math.sqrt(sum((b - a) ** 2 for a, b in itertools.pairwise(known)))


def speed_metrics(times: Sequence[float], k_mids: Sequence[Mid], pm_mids: Sequence[Mid],
                  t: float, *, k_buys_yes: bool, pm_buys_yes: bool,
                  inverted: bool = False) -> dict[str, float | None]:
    """Returns the METRICS at time t (seconds) from samples at times, sorted ascending, with
    each venue's YES mid in cents. Samples after t are ignored. k_buys_yes and pm_buys_yes say
    which side each leg buys; inverted says PM YES pays when Kalshi NO does."""
    end = bisect.bisect_right(times, t)

    def at(when: float) -> int | None:
        i = bisect.bisect_right(times, when, 0, end) - 1
        return i if i >= 0 and when - times[i] <= TOLERANCE_S else None

    def window(span: float) -> range:
        return range(bisect.bisect_right(times, t - span, 0, end), end)

    now = at(t)
    w2, w5 = window(2.0), window(5.0)
    out: dict[str, float | None] = {
        "k_vol_2s": realized_vol(k_mids[i] for i in w2),
        "k_vol_5s": realized_vol(k_mids[i] for i in w5),
        "pm_vol_2s": realized_vol(pm_mids[i] for i in w2),
        "pm_vol_5s": realized_vol(pm_mids[i] for i in w5),
    }

    def change(mids: Sequence[Mid], back: float) -> float | None:
        then = at(t - back)
        if now is None or then is None or mids[now] is None or mids[then] is None:
            return None
        return mids[now] - mids[then]

    dk1, dp1 = change(k_mids, 1.0), change(pm_mids, 1.0)
    out["k_adverse_1s"] = None if dk1 is None else (dk1 if k_buys_yes else -dk1)
    out["pm_adverse_1s"] = None if dp1 is None else (dp1 if pm_buys_yes else -dp1)
    dk2, dp2 = change(k_mids, 2.0), change(pm_mids, 2.0)
    if dk2 is None or dp2 is None:
        out["gap_move_2s"] = None
    else:
        out["gap_move_2s"] = abs(dk2 - (-dp2 if inverted else dp2))
    return {k: None if v is None else round(v, 3) + 0.0 for k, v in out.items()}


def book_mid(book: Any) -> Mid:
    """Returns a synced book's YES mid in cents, or None."""
    if book is None or not book.synced:
        return None
    return mid_cents(book.best_bid_price(), book.best_ask_price())


class SpeedTape:
    """The live process's own top-of-book samples of its watched pairs, KEEP_S of them, for
    the speed metrics of each trade it journals (the research side reads pair_marks)."""

    def __init__(self, keep_s: float = KEEP_S, every_s: float = SAMPLE_S) -> None:
        """Keeps about keep_s seconds of samples per pair, taken every_s apart."""
        self.size = max(int(keep_s / every_s) + 2, 8)
        self.samples: dict[tuple[str, str], deque[tuple[float, Mid, Mid]]] = {}
        self.inverted: dict[tuple[str, str], bool] = {}

    def sample(self, now: float, pairs: Mapping[tuple[str, str], Any],
               books: Mapping[tuple[str, str], Any]) -> None:
        """Takes one sample of every pair at now (epoch seconds) from books keyed by
        (venue, market id); forgets pairs no longer watched."""
        for key in list(self.samples):
            if key not in pairs:
                del self.samples[key]
                self.inverted.pop(key, None)
        for key, pair in pairs.items():
            tape = self.samples.get(key)
            if tape is None:
                tape = self.samples[key] = deque(maxlen=self.size)
                self.inverted[key] = getattr(pair.routed, "polarity", "same") == "inverted"
            tape.append((now, book_mid(books.get(("kalshi", key[0]))),
                         book_mid(books.get(("pm", key[1])))))

    def metrics(self, key: tuple[str, str], t: float, *, k_buys_yes: bool,
                pm_buys_yes: bool) -> dict[str, float | None] | None:
        """Returns the speed metrics of pair key at t, or None without samples of it."""
        tape = self.samples.get(key)
        if not tape:
            return None
        times = [s[0] for s in tape]
        return speed_metrics(times, [s[1] for s in tape], [s[2] for s in tape], t,
                             k_buys_yes=k_buys_yes, pm_buys_yes=pm_buys_yes,
                             inverted=self.inverted.get(key, False))

    def of(self, plan: Any) -> dict[str, float | None] | None:
        """Returns the speed metrics at a PairPlan's decision time, or None."""
        key = (plan.kalshi.market.venue_market_id, plan.pm.market.venue_market_id)
        return self.metrics(key, plan.detected_at.timestamp(),
                            k_buys_yes=plan.kalshi.side is Side.YES,
                            pm_buys_yes=plan.pm.side is Side.YES)
