"""Passive recording of 15-minute episodes' book states for survival research.

The event loop only snapshots the top levels of both books into a bounded in-memory queue;
a writer thread with its own SQLite connection turns them into rows. Nothing here places
orders or changes what the monitor or paper trader do.
"""

from __future__ import annotations

import asyncio
import heapq
import json
import sqlite3
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import structlog

from moneymaker.edge import Edge
from moneymaker.fees import FeeModel
from moneymaker.opportunities import Episode, iso, iso_or_none, percentile
from moneymaker.orderbook import OrderBook

log = structlog.get_logger(__name__)

HORIZON = "15min"
Levels = tuple[tuple[Decimal, Decimal], ...]


@dataclass(frozen=True)
class RecorderConfig:
    """How much of each book to keep, for how long, and how much may wait in memory.

    pm_latency_s and kalshi_latency_s are one order's round trip on each venue; the post
    window after an episode ends covers both legs and an unwind plus recovery_s.
    """

    book_depth: int = 5
    max_age_s: float = 5.0
    pm_latency_s: float = 0.25
    kalshi_latency_s: float = 0.10
    recovery_s: float = 2.0
    queue_max: int = 50_000
    flush_s: float = 1.0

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
                "recovery_s": self.recovery_s, "queue_max": self.queue_max,
                "flush_s": self.flush_s, "post_s": self.post_s, "record_s": self.record_s}


@dataclass
class Recording:
    """One episode being recorded: its start, end once known, and what was kept or lost."""

    uid: str
    key: tuple[str, str]
    started_at: datetime
    ended_at: datetime | None = None
    end_reason: str | None = None
    ticks: int = 0
    dropped: int = 0
    last: tuple | None = None
    truncated: bool = False

    def status(self) -> str:
        """Returns complete, truncated or overflow for a finished recording."""
        if self.dropped:
            return "overflow"
        return "truncated" if self.truncated else "complete"


def top(levels: dict[Decimal, Decimal], n: int, best_high: bool) -> Levels:
    """Returns the n best levels of one book side, best first."""
    pick = heapq.nlargest if best_high else heapq.nsmallest
    return tuple(pick(n, levels.items()))


def book_state(book: OrderBook | None, n: int) -> tuple:
    """Returns the parts of a book a tick keeps: synced, seq, top bids and asks, times."""
    if book is None:
        return (False, None, (), (), None, None)
    return (book.synced, book.seq, top(book.yes_bids, n, True), top(book.yes_asks, n, False),
            book.exchange_ts, book.updated_ts)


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

    def write(self, ticks: list[tuple], other: list[tuple[str, tuple]]) -> float:
        """Inserts ticks and other (sql, values) rows in one transaction; returns seconds."""
        t0 = time.perf_counter()
        with self.lock:
            if self.db is None:
                self.db = sqlite3.connect(self.path, timeout=5.0, check_same_thread=False)
                self.db.execute("PRAGMA journal_mode=WAL")
            with self.db:
                if ticks:
                    self.db.executemany(TICK_SQL, [tick_row(t) for t in ticks])
                for sql, values in other:
                    self.db.execute(sql, values)
        return time.perf_counter() - t0

    def close(self) -> None:
        """Closes the worker connection."""
        with self.lock:
            if self.db is not None:
                self.db.close()
                self.db = None


TICK_COLUMNS = (
    "session_uid", "seq", "episode_uid", "received_at", "offset_ms", "phase", "trigger",
    "direction", "net_cents", "contracts", "k_synced", "pm_synced", "k_seq", "pm_seq",
    "k_bids", "k_asks", "pm_bids", "pm_asks", "k_exchange_at", "pm_exchange_at", "k_age_ms",
    "pm_age_ms",
)
TICK_SQL = (f"INSERT INTO episode_ticks ({', '.join(TICK_COLUMNS)}) "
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
    """Returns a queued tick as episode_ticks values, converting levels and times."""
    (session, seq, uid, now, offset_ms, phase, trigger, direction, net_cents, contracts,
     k, p) = t
    return (session, seq, uid, iso(now), offset_ms, phase, trigger, direction, net_cents,
            contracts, int(k[0]), int(p[0]), k[1], p[1], levels_json(k[2]), levels_json(k[3]),
            levels_json(p[2]), levels_json(p[3]), iso_or_none(k[4]), iso_or_none(p[4]),
            age_ms(now, k[5]), age_ms(now, p[5]))


@dataclass
class SurvivalRecorder:
    """Records book states around 15-minute episodes into episode_ticks.

    Recording starts when a 15-minute episode is seen open and stops post_s after it ends, or
    record_s after it started. A tick is queued only when a book's sync flag or top levels, or
    the edge, changed; sequence numbers and timestamps alone do not count. A full
    queue drops ticks, counted on the recording, which then ends as overflow.
    """

    session_uid: str
    writer: TickWriter
    config: RecorderConfig = field(default_factory=RecorderConfig)
    fee_model: Callable[[], FeeModel | None] = lambda: None
    active: bool = True
    recordings: dict[tuple[str, str], list[Recording]] = field(
        default_factory=lambda: defaultdict(list))
    by_uid: dict[str, Recording] = field(default_factory=dict)
    queue: list[tuple] = field(default_factory=list)
    other: list[tuple[str, tuple]] = field(default_factory=list)
    snapshotted: set[tuple[str, str]] = field(default_factory=set)
    seq: int = 0
    ticks: int = 0
    dropped: int = 0
    in_flight: int = 0
    write_s: float = 0.0
    spent: list[float] = field(default_factory=list)

    def on_evaluate(self, pair, edge: Edge | None, kb: OrderBook | None, pb: OrderBook | None,
                    trigger: str | None, now: datetime, episode: Episode | None) -> None:
        """Starts, extends or ends recordings for pair and queues a tick when its state moved.

        episode is the pair's open episode after this evaluation, if any.
        """
        if not self.active:
            return
        t0 = time.perf_counter()
        recs = self.recordings.get(pair.key)
        if (episode is not None and episode.horizon == HORIZON and episode.started_at == now
                and episode.uid not in self.by_uid):
            rec = Recording(episode.uid, pair.key, episode.started_at)
            episode.record_status = "recorded"
            self.by_uid[rec.uid] = rec
            self.recordings[pair.key].append(rec)
            recs = self.recordings[pair.key]
            self._snapshot(pair, now)
        if not recs:
            return
        k = book_state(kb, self.config.book_depth)
        p = book_state(pb, self.config.book_depth)
        live = edge is not None and edge.contracts > 0
        net = round(float(edge.net_per_contract) * 100, 4) if live else None
        state = (k[0], k[2], k[3], p[0], p[2], p[3], net, edge.contracts if live else None)
        for rec in list(recs):
            if self._expired(rec, now):
                continue
            if state == rec.last:
                continue
            rec.last = state
            phase = "post" if rec.ended_at is not None else "live"
            offset = round((now - rec.started_at).total_seconds() * 1000, 3)
            self._queue(rec, (self.session_uid, self._next_seq(), rec.uid, now, offset, phase,
                              trigger, edge.label if live else None, net,
                              float(edge.contracts) if live else None, k, p))
        self.spent.append(time.perf_counter() - t0)

    def on_close(self, episode: Episode) -> None:
        """Marks a recording's episode as ended so later ticks are in its post window."""
        rec = self.by_uid.get(episode.uid)
        if rec is not None:
            rec.ended_at = episode.ended_at
            rec.end_reason = episode.end_reason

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
        """Queues rec's recording row and stops tracking it."""
        self.other.append((RECORDING_SQL, (
            rec.uid, self.session_uid, rec.key[0], rec.key[1], iso(rec.started_at),
            iso_or_none(rec.ended_at), rec.end_reason, iso(until), status or rec.status(),
            rec.ticks, rec.dropped)))
        self.by_uid.pop(rec.uid, None)
        recs = self.recordings.get(rec.key)
        if recs is not None:
            recs.remove(rec)
            if not recs:
                del self.recordings[rec.key]

    def _queue(self, rec: Recording, tick: tuple) -> None:
        """Queues a tick, or counts it as dropped when the queue is full."""
        if len(self.queue) + self.in_flight >= self.config.queue_max:
            rec.dropped += 1
            self.dropped += 1
            return
        self.queue.append(tick)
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

    def set_active(self, active: bool, now: datetime) -> None:
        """Turns recording on or off; turning it off ends open recordings as incomplete."""
        if self.active and not active:
            for key in list(self.recordings):
                for rec in list(self.recordings[key]):
                    self._finish(rec, now, "incomplete")
        self.active = active

    async def flush(self) -> None:
        """Hands everything queued to the writer thread and waits for it to commit."""
        if not self.queue and not self.other:
            return
        ticks, other = self.queue, self.other
        self.queue, self.other = [], []
        self.in_flight = len(ticks)
        try:
            self.write_s += await asyncio.to_thread(self.writer.write, ticks, other)
        except Exception as exc:
            log.warning("survival.write_failed", ticks=len(ticks), error=repr(exc)[:300])
            self.dropped += len(ticks)
            for t in ticks:
                rec = self.by_uid.get(t[2])
                if rec is not None:
                    rec.dropped += 1
        finally:
            self.in_flight = 0

    async def run(self) -> None:
        """Flushes every flush_s until cancelled."""
        while True:
            await asyncio.sleep(self.config.flush_s)
            await self.flush()

    async def stop(self, now: datetime) -> None:
        """Finishes every open recording as incomplete, flushes, and closes the writer."""
        for key in list(self.recordings):
            for rec in list(self.recordings[key]):
                self._finish(rec, now, "incomplete")
        await self.flush()
        self.writer.close()

    def heartbeat(self) -> dict[str, Any]:
        """Returns the last interval's recorder fields and resets the interval counters."""
        spent = [s * 1e6 for s in self.spent]
        out = {
            "survival_active": self.active, "survival_ticks": self.ticks,
            "survival_dropped": self.dropped, "survival_queue": len(self.queue),
            "survival_recording": len(self.by_uid),
            "survival_write_ms": round(self.write_s * 1000, 1),
            "survival_us_p95": round(percentile(spent, 0.95), 1) if spent else 0.0,
            "survival_us_p99": round(percentile(spent, 0.99), 1) if spent else 0.0,
        }
        self.spent = []
        self.write_s = 0.0
        return out
