"""Loads recorded 15-minute episodes and their pairs' book tapes from the research database.

An episode's book states are the rows of its pair's tape (pair_ticks) from its open until its
recorded_until (docs/SURVIVAL.md 3.3). Episodes shorter than the session's keep_min_s were kept
only for a short_sample share, so each kept short episode weighs 1 / short_sample
(docs/RESEARCH.md 2.2).
"""
from __future__ import annotations

import bisect
import json
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime

# Recording statuses whose tape is whole through recorded_until.
USABLE = ("complete", "truncated")
# End reasons that mean the opportunity itself ended (docs/SURVIVAL.md 2.1).
TERMINATIONS = ("edge_gone", "depth_gone", "market_closed")
DEFAULT_KEEP_MIN_S = 0.25
# Marks are loaded from this long before a pair's first episode: the speed metrics look back 5 s.
MARKS_BEFORE_S = 6.0
DEFAULT_SHORT_SAMPLE = 0.10

Levels = list[tuple[float, float]]


def ts(text: str | None) -> float | None:
    """Returns a stored ISO time as epoch seconds, or None."""
    return datetime.fromisoformat(text).timestamp() if text else None


def utc_text(t: float) -> str:
    """Returns epoch seconds as stored times are written (UTC ISO, milliseconds), for comparing
    against stored times as text."""
    return datetime.fromtimestamp(t, UTC).isoformat(timespec="milliseconds")


def levels(text: str) -> Levels:
    """Returns a stored level list ([[price, size], ...]) as floats."""
    return [(float(p), float(s)) for p, s in json.loads(text)]


@dataclass(frozen=True)
class State:
    """One taped book state of a pair: both books' YES bids and asks, best first."""

    t: float
    k_synced: bool
    pm_synced: bool
    k_bids: Levels
    k_asks: Levels
    pm_bids: Levels
    pm_asks: Levels
    k_exchange_t: float | None
    pm_exchange_t: float | None
    k_age_ms: float | None
    pm_age_ms: float | None


@dataclass
class Tape:
    """A pair's taped states in time order."""

    times: list[float] = field(default_factory=list)
    states: list[State] = field(default_factory=list)

    def index_at(self, t: float) -> int:
        """Returns the index of the latest state at or before t, or -1."""
        return bisect.bisect_right(self.times, t) - 1

    def at(self, t: float) -> State | None:
        """Returns the latest state at or before t, or None."""
        i = self.index_at(t)
        return self.states[i] if i >= 0 else None

    def pm_at_exchange(self, t: float, horizon: float = 2.0) -> State | str | None:
        """Returns the latest state whose PM book carries a Polymarket exchange time at or
        before t: the PM book as it was on Polymarket's clock at t, however late it reached us.
        Looks through states received up to horizon seconds after t. Returns "beyond" when the
        tape ends before then, and falls back to the state received at t when no state in reach
        carries an exchange time."""
        return self.at_exchange(t, "pm", horizon)

    def at_exchange(self, t: float, venue: str, horizon: float = 2.0) -> State | str | None:
        """Returns the latest state whose venue ("pm" or "k") book carries that venue's exchange
        time at or before t, as pm_at_exchange does for PM."""
        best = None
        stamped = False
        i = max(self.index_at(t - horizon), 0)
        while i < len(self.states):
            st = self.states[i]
            if st.t > t + horizon:
                break
            xt = st.pm_exchange_t if venue == "pm" else st.k_exchange_t
            if xt is not None:
                stamped = True
                if xt <= t + 1e-9:
                    best = st
            i += 1
        else:
            if not self.states or self.states[-1].t < t + horizon:
                return "beyond"
        if not stamped:
            return self.at(t)
        return best

    def first_at_or_after(self, t: float) -> int:
        """Returns the index of the first state at or after t (len(states) if none)."""
        return bisect.bisect_left(self.times, t - 1e-6)


@dataclass(frozen=True)
class PairInfo:
    """What replay needs to know about a pair as it was when recorded."""

    kalshi_id: str
    pm_id: str
    asset: str
    polarity: str
    k_rate: float
    pm_rate: float
    k_quantum: float
    k_tick: float
    pm_tick: float
    close: float | None


@dataclass
class Episode:
    """One recorded 15-minute episode with its weight and its pair's tape."""

    uid: str
    session: str
    pair: PairInfo
    start: float
    end: float | None
    end_reason: str | None
    until: float
    status: str
    weight: float
    opener: str | None
    open_cents: float | None
    tape: Tape
    # The pair's 250 ms top-of-book marks around the episode, for the speed metrics; shared
    # by the pair's episodes like the tape. None when there are none.
    marks: Marks | None = None

    @property
    def terminated(self) -> bool:
        """Returns True when the opportunity itself ended (not only our view of it)."""
        return self.end_reason in TERMINATIONS


def session_sampling(db: sqlite3.Connection) -> dict[str, tuple[float, float]]:
    """Returns each session's (keep_min_s, short_sample) from its stored config."""
    out = {}
    for uid, config in db.execute("SELECT session_uid, config FROM collector_sessions"):
        s = json.loads(config or "{}").get("survival", {})
        out[uid] = (float(s.get("survival_keep_min_s", DEFAULT_KEEP_MIN_S)),
                    float(s.get("survival_short_sample", DEFAULT_SHORT_SAMPLE)))
    return out


def tick_sizes(db: sqlite3.Connection, ids: set[str]) -> dict[str, float]:
    """Returns the stored tick size of each market id that has one."""
    out = {}
    for market_id, tick in db.execute(
            "SELECT market_id, json_extract(snapshot, '$.tick_size') FROM markets"):
        if market_id in ids and tick is not None:
            out[market_id] = float(tick)
    return out


def pair_infos(db: sqlite3.Connection) -> dict[tuple[str, str], PairInfo]:
    """Returns each recorded pair's latest snapshot as a PairInfo (pairs with a known polarity)."""
    rows = db.execute("SELECT kalshi_id, pm_id, asset, routed, fees, kalshi_close, pm_close "
                      "FROM pair_snapshots ORDER BY id").fetchall()
    ticks = tick_sizes(db, {r[0] for r in rows} | {r[1] for r in rows})
    out = {}
    for k, p, asset, routed, fees, k_close, pm_close in rows:
        polarity = json.loads(routed)[2] if routed else None
        if polarity not in ("same", "inverted"):
            continue
        f = json.loads(fees or "{}")
        closes = [c for c in (ts(k_close), ts(pm_close)) if c is not None]
        out[(k, p)] = PairInfo(
            k, p, asset or "?", polarity,
            k_rate=float(f.get("kalshi_rate") or 0.07),
            pm_rate=float(f.get("pm_theta") or f.get("pm_rate") or 0.0695),
            k_quantum=float(f.get("kalshi_quantum") or 0.01),
            k_tick=ticks.get(k, 0.01), pm_tick=ticks.get(p, 0.01),
            close=min(closes) if closes else None)
    return out


def load_tape(db: sqlite3.Connection, kalshi_id: str, pm_id: str, lo: float, hi: float) -> Tape:
    """Returns the pair's taped states with receive times in [lo, hi]."""
    lo_text = utc_text(lo)
    tape = Tape()
    rows = db.execute(
        "SELECT received_at, k_synced, pm_synced, k_bids, k_asks, pm_bids, pm_asks, "
        "k_exchange_at, pm_exchange_at, k_age_ms, pm_age_ms FROM pair_ticks "
        "WHERE kalshi_id = ? AND pm_id = ? AND received_at >= ? ORDER BY received_at, seq",
        (kalshi_id, pm_id, lo_text))
    for r in rows:
        t = ts(r[0])
        if t < lo:
            continue
        if t > hi:
            break
        tape.times.append(t)
        tape.states.append(State(t, bool(r[1]), bool(r[2]), levels(r[3]), levels(r[4]),
                                 levels(r[5]), levels(r[6]), ts(r[7]), ts(r[8]), r[9], r[10]))
    return tape


@dataclass
class Marks:
    """A pair's pair_marks in time order: receive times (epoch seconds) and each venue's YES
    mid in cents (None while its book was unsynced or one-sided)."""

    times: list[float] = field(default_factory=list)
    k_mids: list[float | None] = field(default_factory=list)
    pm_mids: list[float | None] = field(default_factory=list)


def mark_pair_ids(db: sqlite3.Connection) -> dict[tuple[str, str], list[int]]:
    """Returns the mark_pairs ids of each (kalshi id, pm id), across sessions; empty when the
    database has no marks table."""
    if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pair_marks'"
                  ).fetchone() is None:
        return {}
    out: dict[tuple[str, str], list[int]] = {}
    for i, k, p in db.execute("SELECT id, kalshi_id, pm_id FROM mark_pairs"):
        out.setdefault((k, p), []).append(i)
    return out


def load_marks(db: sqlite3.Connection, ids: list[int], lo: float, hi: float) -> Marks | None:
    """Returns the marks of mark pairs ids taken in [lo, hi] (epoch seconds), or None."""
    if not ids:
        return None
    rows = db.execute(
        "SELECT at_ms, k_synced, pm_synced, k_bid_mil, k_ask_mil, pm_bid_mil, pm_ask_mil "
        f"FROM pair_marks WHERE pair IN ({', '.join('?' for _ in ids)}) "
        "AND at_ms BETWEEN ? AND ? ORDER BY at_ms",
        (*ids, int(lo * 1000), int(hi * 1000) + 1)).fetchall()
    if not rows:
        return None
    m = Marks()
    for at, k_synced, pm_synced, kb, ka, pb, pa in rows:
        m.times.append(at / 1000)
        m.k_mids.append((kb + ka) / 20 if k_synced and kb is not None and ka is not None
                        else None)
        m.pm_mids.append((pb + pa) / 20 if pm_synced and pb is not None and pa is not None
                         else None)
    return m


def load_episodes(db: sqlite3.Connection, since: str, until: str) -> list[Episode]:
    """Returns the episodes opened in [since, until) whose recording is usable, with their tapes.

    Episodes of pairs without a usable snapshot are left out. Each pair's tape is read once,
    covering all of its episodes.
    """
    sampling = session_sampling(db)
    pairs = pair_infos(db)
    rows = db.execute(
        "SELECT r.episode_uid, r.session_uid, r.kalshi_id, r.pm_id, r.started_at, r.ended_at, "
        "r.end_reason, r.recorded_until, r.status, o.open_leg, o.open_cents "
        "FROM episode_recordings r LEFT JOIN opportunities o ON o.episode_uid = r.episode_uid "
        f"WHERE r.status IN ({', '.join('?' for _ in USABLE)}) "
        "AND r.started_at >= ? AND r.started_at < ? ORDER BY r.started_at",
        (*USABLE, since, until)).fetchall()
    by_pair: dict[tuple[str, str], list[Episode]] = {}
    for uid, session, k, p, start, end, reason, rec_until, status, opener, open_cents in rows:
        info = pairs.get((k, p))
        if info is None:
            continue
        st, en = ts(start), ts(end)
        keep_min, share = sampling.get(session, (DEFAULT_KEEP_MIN_S, DEFAULT_SHORT_SAMPLE))
        short = en is not None and en - st < keep_min
        weight = 1 / share if short and share > 0 else 1.0
        ep = Episode(uid, session, info, st, en, reason, ts(rec_until), status, weight,
                     opener, open_cents, Tape())
        by_pair.setdefault((k, p), []).append(ep)
    mark_ids = mark_pair_ids(db)
    out = []
    for (k, p), eps in by_pair.items():
        lo, hi = min(e.start for e in eps), max(e.until for e in eps)
        tape = load_tape(db, k, p, lo - 0.001, hi + 0.001)
        marks = load_marks(db, mark_ids.get((k, p), []), lo - MARKS_BEFORE_S, hi)
        for e in eps:
            e.tape, e.marks = tape, marks
            out.append(e)
    out.sort(key=lambda e: e.start)
    return out


def feed_lags(episodes: list[Episode]) -> tuple[list[float], list[float]]:
    """Returns the (Kalshi, PM) feed lag in seconds (receive minus exchange time) of every
    newly stamped message on the tapes. A state that repeats a venue's last stamp, as when the
    other venue moved, is not a message of that venue: its receive minus exchange time is how
    long the venue has been quiet, not how late we read it."""
    k, pm, seen = [], [], set()
    for e in episodes:
        if id(e.tape) in seen:
            continue
        seen.add(id(e.tape))
        prev_k = prev_pm = None
        for s in e.tape.states:
            if s.k_exchange_t is not None and s.k_exchange_t != prev_k:
                k.append(s.t - s.k_exchange_t)
            if s.pm_exchange_t is not None and s.pm_exchange_t != prev_pm:
                pm.append(s.t - s.pm_exchange_t)
            prev_k, prev_pm = s.k_exchange_t, s.pm_exchange_t
    return k, pm
