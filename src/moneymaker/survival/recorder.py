"""Passive recording of 15-minute episodes' book states for survival research.

The event loop only snapshots the top levels of both books into bounded in-memory buffers;
a writer thread with its own SQLite connection turns them into rows. Nothing here places
orders or changes what the monitor or paper trader do.

Book states are taped once per pair, not once per episode: episodes on one pair that overlap
share the rows in pair_ticks, and each episode_recordings row gives the window of the tape
that belongs to it. A tick waits in memory until every recording whose window covers it has
finished; it is written when at least one of them is kept. Recordings of episodes that end
before keep_min_s are kept only for a short_sample share of them, picked by their uid.

A pair's tape holds at most one row per tick_ms slot: a later state in the same slot replaces
the earlier one, except that the states at an episode's open and close are always kept. Each
row carries both books' message counts so far this session (k_updates, pm_updates), so the
updates between any two rows, or a row and a mark, are a difference even across coalesced or
dropped states.

Between episodes the tape is silent, so every mark_s the recorder also writes one narrow
pair_marks row per watched 15-minute pair: both books' best bid and ask with sizes and the same
message counts. Marks are taken only while recording is active, and committed every
mark_flush_s (or with the next ticks) rather than every flush_s.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import structlog

from moneymaker.edge import Edge
from moneymaker.fees import FeeModel
from moneymaker.opportunities import Episode, iso, iso_or_none, percentile
from moneymaker.orderbook import OrderBook
from moneymaker.timing import Reservoir

log = structlog.get_logger(__name__)

HORIZON = "15min"
Levels = tuple[tuple[Decimal, Decimal], ...]


@dataclass(frozen=True)
class RecorderConfig:
    """How much of each book to keep, for how long, for which episodes, and how much may wait
    in memory.

    pm_latency_s and kalshi_latency_s are one order's round trip on each venue; the post
    window after an episode ends covers both legs and an unwind plus recovery_s. Episodes
    shorter than keep_min_s keep their ticks only for a short_sample share of them.
    """

    book_depth: int = 5
    max_age_s: float = 30.0
    pm_latency_s: float = 0.25
    kalshi_latency_s: float = 0.10
    recovery_s: float = 2.0
    keep_min_s: float = 0.25
    short_sample: float = 0.10
    tick_ms: float = 10.0
    queue_max: int = 50_000
    flush_s: float = 1.0
    mark_s: float = 0.25
    mark_flush_s: float = 10.0

    @property
    def post_s(self) -> float:
        """Returns how long books are recorded after an episode ends."""
        return 2 * self.pm_latency_s + self.kalshi_latency_s + self.recovery_s

    @property
    def record_s(self) -> float:
        """Returns the longest an episode is recorded from its start."""
        return self.max_age_s + self.post_s

    def as_dict(self) -> dict[str, float]:
        """Returns every setting, including the derived windows."""
        return {"book_depth": self.book_depth, "max_age_s": self.max_age_s,
                "pm_latency_s": self.pm_latency_s, "kalshi_latency_s": self.kalshi_latency_s,
                "recovery_s": self.recovery_s, "keep_min_s": self.keep_min_s,
                "short_sample": self.short_sample, "tick_ms": self.tick_ms,
                "queue_max": self.queue_max, "mark_s": self.mark_s,
                "flush_s": self.flush_s, "mark_flush_s": self.mark_flush_s,
                "post_s": self.post_s, "record_s": self.record_s}


@dataclass(eq=False)
class Recording:
    """One episode being recorded: its start, end once known, and what was seen or lost.

    ticks counts the pair's ticks inside its window, written or not; kept is decided when
    the window closes.
    """

    uid: str
    key: tuple[str, str]
    started_at: datetime
    ended_at: datetime | None = None
    end_reason: str | None = None
    ticks: int = 0
    dropped: int = 0
    truncated: bool = False
    kept: bool | None = None

    def status(self) -> str:
        """Returns skipped, overflow, truncated or complete for a finished recording."""
        if self.kept is False:
            return "skipped"
        if self.dropped:
            return "overflow"
        return "truncated" if self.truncated else "complete"


@dataclass
class Tape:
    """One pair's ticks waiting for the recordings that cover them to be decided."""

    last: tuple | None = None
    pending: list[tuple[tuple, list[Recording]]] = field(default_factory=list)
    slot: int | None = None
    pinned: bool = False


def sampled(uid: str, share: float) -> bool:
    """Returns whether uid falls in the given share of uids, the same way on every run."""
    h = int.from_bytes(hashlib.blake2b(uid.encode(), digest_size=4).digest(), "big")
    return h < share * 2**32


def book_state(book: OrderBook | None, n: int) -> tuple:
    """Returns the parts of a book a tick keeps: synced, seq, top bids and asks, times."""
    if book is None:
        return (False, None, (), (), None, None)
    bids, asks = book.top(n)
    return (book.synced, book.seq, bids, asks, book.exchange_ts, book.updated_ts)


def levels_json(levels: Levels) -> str:
    """Returns levels as a compact JSON list of [price, size] strings."""
    return json.dumps([[str(p), str(s)] for p, s in levels], separators=(",", ":"))


def age_ms(now: datetime, received: datetime | None) -> float | None:
    """Returns how long ago a book last changed, in milliseconds."""
    return None if received is None else round((now - received).total_seconds() * 1000, 1)


class TickWriter:
    """Writes queued rows to SQLite from a worker thread through its own connection."""

    def __init__(self, path: Path | str) -> None:
        """Stores the database path; the connection opens on first use in the worker."""
        self.path = str(path)
        self.db: sqlite3.Connection | None = None
        self.lock = threading.Lock()
        self.pair_ids: dict[tuple[str, str, str], int] = {}

    def write(self, ticks: list[tuple], other: list[tuple[str, tuple]],
              marks: list[tuple] = ()) -> float:
        """Inserts ticks, marks and other (sql, values) rows in one transaction; returns
        seconds."""
        t0 = time.perf_counter()
        with self.lock:
            if self.db is None:
                self.db = sqlite3.connect(self.path, timeout=5.0, check_same_thread=False)
                self.db.execute("PRAGMA journal_mode=WAL")
            with self.db:
                if ticks:
                    self.db.executemany(TICK_SQL, [tick_row(t) for t in ticks])
                if marks:
                    self.db.executemany(MARK_SQL, [mark_row(self.pair_id(m[0], m[2], m[3]), m)
                                                   for m in marks])
                for sql, values in other:
                    self.db.execute(sql, values)
        return time.perf_counter() - t0

    def pair_id(self, session: str, kalshi_id: str, pm_id: str) -> int:
        """Returns the mark_pairs id of a session's pair, adding it on first use."""
        key = (session, kalshi_id, pm_id)
        if key not in self.pair_ids:
            self.db.execute("INSERT OR IGNORE INTO mark_pairs (session_uid, kalshi_id, pm_id) "
                            "VALUES (?, ?, ?)", key)
            self.pair_ids[key] = self.db.execute(
                "SELECT id FROM mark_pairs WHERE session_uid = ? AND kalshi_id = ? AND pm_id = ?",
                key).fetchone()[0]
        return self.pair_ids[key]

    def close(self) -> None:
        """Closes the worker connection."""
        with self.lock:
            if self.db is not None:
                self.db.close()
                self.db = None


TICK_COLUMNS = (
    "session_uid", "seq", "kalshi_id", "pm_id", "received_at", "trigger", "direction",
    "net_cents", "contracts", "k_synced", "pm_synced", "k_seq", "pm_seq", "k_bids", "k_asks",
    "pm_bids", "pm_asks", "k_exchange_at", "pm_exchange_at", "k_age_ms", "pm_age_ms",
    "k_updates", "pm_updates",
)
MARK_COLUMNS = (
    "pair", "at_ms", "k_synced", "pm_synced", "k_bid_mil", "k_bid_size_c", "k_ask_mil",
    "k_ask_size_c", "pm_bid_mil", "pm_bid_size_c", "pm_ask_mil", "pm_ask_size_c", "k_updates",
    "pm_updates",
)
MARK_SQL = (f"INSERT INTO pair_marks ({', '.join(MARK_COLUMNS)}) "
            f"VALUES ({', '.join('?' * len(MARK_COLUMNS))})")
TICK_SQL = (f"INSERT INTO pair_ticks ({', '.join(TICK_COLUMNS)}) "
            f"VALUES ({', '.join('?' * len(TICK_COLUMNS))})")
RECORDING_SQL = (
    "INSERT OR IGNORE INTO episode_recordings (episode_uid, session_uid, kalshi_id, pm_id, "
    "started_at, ended_at, end_reason, recorded_until, status, ticks, dropped) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
SNAPSHOT_SQL = (
    "INSERT OR IGNORE INTO pair_snapshots (session_uid, kalshi_id, pm_id, seen_at, status, "
    "template, asset, routed, kalshi_close, pm_close, fees) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, "
    "?, ?)"
)


def fee_terms(model: FeeModel | None, pair) -> dict[str, str | None]:
    """Returns the fee coefficients and rounding the model applies to the pair's two markets."""
    if model is None:
        return {}
    return {"kalshi_rate": str(model.rate(pair.kalshi)), "pm_rate": str(model.rate(pair.pm)),
            "kalshi_quantum": str(model.kalshi_quantum),
            "pm_theta": None if model.pm_theta is None else str(model.pm_theta)}


def tick_row(t: tuple) -> tuple:
    """Returns a queued tick as pair_ticks values, converting levels and times."""
    (session, seq, kalshi_id, pm_id, now, trigger, direction, net_cents, contracts, k, p,
     k_updates, pm_updates) = t
    return (session, seq, kalshi_id, pm_id, iso(now), trigger, direction, net_cents, contracts,
            int(k[0]), int(p[0]), k[1], p[1], levels_json(k[2]), levels_json(k[3]),
            levels_json(p[2]), levels_json(p[3]), iso_or_none(k[4]), iso_or_none(p[4]),
            age_ms(now, k[5]), age_ms(now, p[5]), k_updates, pm_updates)


def top_of(book: OrderBook | None) -> tuple:
    """Returns (synced, bid, bid size, ask, ask size) of a book's best levels."""
    if book is None:
        return (False, None, None, None, None)
    bids, asks = book.top(1)
    bid = bids[0] if bids else (None, None)
    ask = asks[0] if asks else (None, None)
    return (book.synced, *bid, *ask)


def scaled(v: Decimal | None, factor: int) -> int | None:
    """Returns v times factor rounded to an integer, or None."""
    return None if v is None else int((v * factor).to_integral_value())


def mark_row(pair_id: int, m: tuple) -> tuple:
    """Returns a queued mark as pair_marks values (see MIGRATION_8 for the units)."""
    _, now, _, _, k, p, k_updates, pm_updates = m
    nums = []
    for side in (k, p):
        nums += [scaled(side[1], 1000), scaled(side[2], 100), scaled(side[3], 1000),
                 scaled(side[4], 100)]
    return (pair_id, round(now.timestamp() * 1000), int(k[0]), int(p[0]), *nums, k_updates,
            pm_updates)


@dataclass
class SurvivalRecorder:
    """Records book states around 15-minute episodes into pair_ticks.

    Recording starts when a 15-minute episode is seen open and stops post_s after it ends, or
    record_s after it started. A pair's tick is taken when a book's sync flag or top levels,
    or the edge, changed, and always when a recording starts; sequence numbers and timestamps
    alone do not count. Ticks beyond queue_max waiting in memory are dropped, counted on the
    recordings covering them, which then end as overflow.
    """

    session_uid: str
    writer: TickWriter
    config: RecorderConfig = field(default_factory=RecorderConfig)
    fee_model: Callable[[], FeeModel | None] = lambda: None
    active: bool = True
    recordings: dict[tuple[str, str], list[Recording]] = field(
        default_factory=lambda: defaultdict(list))
    by_uid: dict[str, Recording] = field(default_factory=dict)
    tapes: dict[tuple[str, str], Tape] = field(default_factory=dict)
    buffered: int = 0
    queue: list[tuple] = field(default_factory=list)
    other: list[tuple[str, tuple]] = field(default_factory=list)
    snapshotted: set[tuple[str, str]] = field(default_factory=set)
    seq: int = 0
    ticks: int = 0
    written: int = 0
    coalesced: int = 0
    dropped: int = 0
    skipped: int = 0
    in_flight: int = 0
    write_s: float = 0.0
    spent: list[float] = field(default_factory=Reservoir)
    book_updates: dict[tuple[str, str], int] = field(default_factory=dict)
    marks: list[tuple] = field(default_factory=list)
    marked: int = 0
    mark_spent: list[float] = field(default_factory=list)

    def counts(self, key: tuple[str, str]) -> tuple[int, int]:
        """Returns the pair's (Kalshi, PM) book message counts so far this session."""
        return (self.book_updates.get(("kalshi", key[0]), 0),
                self.book_updates.get(("pm", key[1]), 0))

    def watching(self, key: tuple[str, str]) -> bool:
        """Returns True while a recording of the pair is running and needs every update."""
        return self.active and bool(self.recordings.get(key))

    def on_evaluate(self, pair, edge: Edge | None, kb: OrderBook | None, pb: OrderBook | None,
                    trigger: str | None, now: datetime, episode: Episode | None) -> None:
        """Starts, extends or ends recordings for pair and tapes a tick when its state moved.

        episode is the pair's open episode after this evaluation, if any.
        """
        if not self.active:
            return
        t0 = time.perf_counter()
        started = False
        if (episode is not None and episode.horizon == HORIZON and episode.started_at == now
                and episode.uid not in self.by_uid):
            rec = Recording(episode.uid, pair.key, episode.started_at)
            episode.record_status = "recorded"
            self.by_uid[rec.uid] = rec
            self.recordings[pair.key].append(rec)
            self._snapshot(pair, now)
            started = True
        recs = self.recordings.get(pair.key)
        if not recs:
            return
        covers = [rec for rec in list(recs) if not self._expired(rec, now)]
        if not covers:
            return
        k = book_state(kb, self.config.book_depth)
        p = book_state(pb, self.config.book_depth)
        live = edge is not None and edge.contracts > 0
        net = round(float(edge.net_per_contract) * 100, 4) if live else None
        state = (k[0], k[2], k[3], p[0], p[2], p[3], net, edge.contracts if live else None)
        tape = self.tapes.setdefault(pair.key, Tape())
        if state != tape.last or started:
            tape.last = state
            pin = started or any(rec.ended_at == now for rec in covers)
            self._tape(tape, (self.session_uid, 0, pair.key[0], pair.key[1],
                              now, trigger, edge.label if live else None, net,
                              float(edge.contracts) if live else None, k, p,
                              *self.counts(pair.key)), covers, now, pin)
        self.spent.append(time.perf_counter() - t0)

    def on_close(self, episode: Episode) -> None:
        """Marks a recording's episode as ended so later ticks are in its post window, and
        sets the episode's record_status to skipped when its ticks will not be kept."""
        rec = self.by_uid.get(episode.uid)
        if rec is not None:
            rec.ended_at = episode.ended_at
            rec.end_reason = episode.end_reason
            if not self._keeps(rec, rec.ended_at):
                episode.record_status = "skipped"

    def _keeps(self, rec: Recording, until: datetime) -> bool:
        """Returns whether rec's ticks are kept: it lasted keep_min_s or is in the sample."""
        lasted = ((rec.ended_at or until) - rec.started_at).total_seconds()
        return lasted >= self.config.keep_min_s or sampled(rec.uid, self.config.short_sample)

    def expire(self, now: datetime) -> None:
        """Finishes recordings whose window has passed, even with no book update since."""
        for key in list(self.recordings):
            for rec in list(self.recordings[key]):
                self._expired(rec, now)

    def _expired(self, rec: Recording, now: datetime) -> bool:
        """Finishes rec and returns True when now is past its recording window."""
        cfg = self.config
        limit = rec.started_at.timestamp() + cfg.record_s
        if rec.ended_at is not None:
            limit = min(limit, rec.ended_at.timestamp() + cfg.post_s)
        if now.timestamp() < limit:
            return False
        rec.truncated = rec.ended_at is None or (
            rec.ended_at.timestamp() + cfg.post_s > rec.started_at.timestamp() + cfg.record_s)
        self._finish(rec, datetime.fromtimestamp(limit, now.tzinfo))
        return True

    def _finish(self, rec: Recording, until: datetime, status: str | None = None) -> None:
        """Decides whether rec's ticks are kept, queues its recording row, stops tracking it
        and releases the pair's ticks that no open recording still covers."""
        rec.kept = self._keeps(rec, until)
        if not rec.kept:
            self.skipped += 1
        self.other.append((RECORDING_SQL, (
            rec.uid, self.session_uid, rec.key[0], rec.key[1], iso(rec.started_at),
            iso_or_none(rec.ended_at), rec.end_reason, iso(until),
            rec.status() if status is None or not rec.kept else status,
            rec.ticks, rec.dropped)))
        self.by_uid.pop(rec.uid, None)
        recs = self.recordings.get(rec.key)
        if recs is not None:
            recs.remove(rec)
            if not recs:
                del self.recordings[rec.key]
        self._release(rec.key)

    def _release(self, key: tuple[str, str]) -> None:
        """Queues the pair's decided ticks that a kept recording covers and forgets the rest."""
        tape = self.tapes.get(key)
        if tape is None:
            return
        waiting = []
        for tick, covers in tape.pending:
            if any(c.kept is None for c in covers):
                waiting.append((tick, covers))
            elif any(c.kept for c in covers):
                self.queue.append(tick)
        self.buffered -= len(tape.pending) - len(waiting)
        tape.pending = waiting
        if not waiting and key not in self.recordings:
            del self.tapes[key]

    def _tape(self, tape: Tape, tick: tuple, covers: list[Recording], now: datetime,
              pin: bool) -> None:
        """Holds a tick until its recordings are decided, or drops it when memory is full.

        A tick in the same tick_ms slot as the tape's last held tick, with the same covering
        recordings, replaces it unless either is pinned.
        """
        ms = self.config.tick_ms
        slot = int(now.timestamp() * 1000 // ms) if ms > 0 else None
        last = tape.pending[-1] if tape.pending else None
        if (slot is not None and last is not None and slot == tape.slot and not tape.pinned
                and not pin and last[1] == covers):
            tape.pending[-1] = ((tick[0], last[0][1], *tick[2:]), covers)
            self.coalesced += 1
            return
        tape.slot, tape.pinned = slot, pin
        tick = (tick[0], self._next_seq(), *tick[2:])
        if self.buffered + len(self.queue) + self.in_flight >= self.config.queue_max:
            for rec in covers:
                rec.dropped += 1
            self.dropped += 1
            return
        tape.pending.append((tick, covers))
        self.buffered += 1
        for rec in covers:
            rec.ticks += 1
        self.ticks += 1

    def _next_seq(self) -> int:
        """Returns the next tick number in this session."""
        self.seq += 1
        return self.seq

    def _snapshot(self, pair, now: datetime) -> None:
        """Queues the pair's metadata the first time this session records it."""
        if pair.key in self.snapshotted:
            return
        self.snapshotted.add(pair.key)
        routed = pair.routed
        self.other.append((SNAPSHOT_SQL, (
            self.session_uid, pair.key[0], pair.key[1], iso(now), pair.status, pair.template,
            pair.asset, json.dumps([routed.status, routed.relation, routed.polarity,
                                    routed.direction]),
            iso_or_none(pair.kalshi.close_time), iso_or_none(pair.pm.close_time),
            json.dumps(fee_terms(self.fee_model(), pair), sort_keys=True))))

    def _finish_all(self, now: datetime) -> None:
        """Ends every open recording as incomplete."""
        for key in list(self.recordings):
            for rec in list(self.recordings[key]):
                self._finish(rec, now, "incomplete")

    def set_active(self, active: bool, now: datetime) -> None:
        """Turns recording on or off; turning it off ends open recordings as incomplete."""
        if self.active and not active:
            self._finish_all(now)
        self.active = active

    def mark(self, now: datetime, pairs, books) -> None:
        """Queues one pair_marks row per watched pair settling within 15 minutes.

        pairs maps keys to pairs with kalshi, pm and settles; books maps (venue, market id) to
        books. Marks past queue_max waiting are not taken.
        """
        if not self.active or self.config.mark_s <= 0:
            return
        t0 = time.perf_counter()
        horizon = now + timedelta(minutes=15)
        for key, pair in pairs.items():
            settles = pair.settles
            if settles is None or not now < settles <= horizon:
                continue
            if len(self.marks) >= self.config.queue_max:
                self.dropped += 1
                break
            self.marks.append((self.session_uid, now, key[0], key[1],
                               top_of(books.get(("kalshi", key[0]))),
                               top_of(books.get(("pm", key[1]))), *self.counts(key)))
            self.marked += 1
        self.mark_spent.append(time.perf_counter() - t0)

    async def run_marks(self, clock: Callable[[], datetime], pairs: Callable[[], dict],
                        books: Callable[[], dict]) -> None:
        """Takes a mark every mark_s until cancelled."""
        if self.config.mark_s <= 0:
            return
        while True:
            await asyncio.sleep(self.config.mark_s)
            self.mark(clock(), pairs(), books())

    async def flush(self, marks: bool = True) -> None:
        """Hands everything queued to the writer thread and waits for it to commit.

        With marks False, queued marks wait unless ticks or other rows are being written
        anyway, so between episodes the database commits once per mark_flush_s rather than
        once per flush_s.
        """
        take_marks = marks or bool(self.queue or self.other)
        if not self.queue and not self.other and not (take_marks and self.marks):
            return
        ticks, other = self.queue, self.other
        self.queue, self.other = [], []
        marks_out: list[tuple] = []
        if take_marks:
            marks_out, self.marks = self.marks, []
        self.in_flight = len(ticks)
        try:
            self.write_s += await asyncio.to_thread(self.writer.write, ticks, other, marks_out)
            self.written += len(ticks)
        except Exception as exc:
            log.warning("survival.write_failed", ticks=len(ticks), error=repr(exc)[:300])
            self.dropped += len(ticks)
        finally:
            self.in_flight = 0

    async def run(self) -> None:
        """Flushes every flush_s until cancelled, writing marks every mark_flush_s."""
        every = max(1, round(self.config.mark_flush_s / self.config.flush_s))
        n = 0
        while True:
            await asyncio.sleep(self.config.flush_s)
            n += 1
            await self.flush(marks=n % every == 0)

    async def stop(self, now: datetime) -> None:
        """Finishes every open recording as incomplete, flushes, and closes the writer."""
        self._finish_all(now)
        await self.flush()
        self.writer.close()

    def heartbeat(self) -> dict[str, Any]:
        """Returns the last interval's recorder fields and resets the interval counters."""
        spent = [s * 1e6 for s in self.spent]
        mark_spent = [s * 1e6 for s in self.mark_spent]
        out = {
            "survival_active": self.active, "survival_ticks": self.ticks,
            "survival_written": self.written, "survival_skipped": self.skipped,
            "survival_coalesced": self.coalesced,
            "survival_dropped": self.dropped, "survival_buffered": self.buffered,
            "survival_queue": len(self.queue), "survival_recording": len(self.by_uid),
            "survival_write_ms": round(self.write_s * 1000, 1),
            "survival_us_p95": round(percentile(spent, 0.95), 1) if spent else 0.0,
            "survival_us_p99": round(percentile(spent, 0.99), 1) if spent else 0.0,
            "survival_marks": self.marked,
            "survival_mark_us_p99": (round(percentile(mark_spent, 0.99), 1)
                                     if mark_spent else 0.0),
        }
        self.spent = Reservoir()
        self.mark_spent = []
        self.write_s = 0.0
        return out
