"""Links the live process (live_process.py), which trades on its own, with the monitor's live
desk, which reports on it: every phone alert, the Halt and Resume buttons, settlement and the
status lines (docs/LIVE.md, "Two processes").

They share no memory, only these, all under data/:

  live.state.json  the live process's state every STATE_EVERY_S: trades started and in flight,
                   why it is not trading, unhedged dollars left
  live.check.json  the live process's latest position check and balance reads, for the desk's
                   status lines, balance watch and alerts
  live.desk.json   the desk's heartbeat: the live process keeps trading while the monitor is
                   down for up to DESK_DOWN_S, then pauses until it is back
  live.resume      a phone Resume: the time it was pressed; the live process then clears its
                   halt and restarts the trade cap's count
  HALT             as before: either side writes it, and any HALT stops every trade at once
  live_events      a table of the live process's alerts (trades, no-fills, position checks,
                   venue pauses), which the desk completes with cash and paper lines and sends

The live process needs nothing from the desk to trade except that it is alive (and a phone
Resume after a halt). It writes its alerts on a thread and its files between trades.
"""
from __future__ import annotations

import contextlib
import json
import os
import queue
import sqlite3
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import structlog

from moneymaker.execution.gate import GATE
from moneymaker.models import Venue

log = structlog.get_logger(__name__)

STATE_PATH = Path("data/live.state.json")
CHECK_PATH = Path("data/live.check.json")
RESUME_PATH = Path("data/live.resume")
DESK_PATH = Path("data/live.desk.json")
STATE_EVERY_S = 0.5
STATE_STALE_S = 5.0
DESK_DOWN_S = 600.0
"""The live process trades this long without the monitor's desk, then pauses until it is back:
long enough to ride out a monitor restart or crash, short enough that it never trades for long
without alerts or a working Halt button."""
EVENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS live_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL
);
"""


def write_json(path: Path, value: dict) -> None:
    """Writes value to path atomically (a reader sees the old file or the new one)."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(value, default=str))
    os.replace(tmp, path)


class FileWriter:
    """Writes files with write_json on a thread of its own, keeping only the latest value per
    path: a write that waits on the disk (ext4 flushes a file's data before a rename replaces
    another, which took 10-24 ms during the nightly backup) never holds the trading loop, and
    a backlog collapses to the newest value."""

    def __init__(self) -> None:
        self.pending: dict[Path, dict] = {}
        self.wake = threading.Condition()
        self.thread = threading.Thread(target=self._run, name="live-files", daemon=True)
        self.thread.start()

    def put(self, path: Path, value: dict) -> None:
        """Queues value for path, replacing any value not yet written."""
        with self.wake:
            self.pending[path] = value
            self.wake.notify()

    def _run(self) -> None:
        while True:
            with self.wake:
                while not self.pending:
                    self.wake.wait()
            GATE.wait("files")  # no writes while a trade is in flight; takes the latest after
            with self.wake:
                batch, self.pending = self.pending, {}
            for path, value in batch.items():
                with contextlib.suppress(OSError):
                    write_json(path, value)

    def flush(self, timeout_s: float = 2.0) -> None:
        """Waits up to timeout_s for queued writes (for shutdown and tests)."""
        import time

        deadline = time.monotonic() + timeout_s
        while self.pending and time.monotonic() < deadline:
            time.sleep(0.005)
        time.sleep(0.01)


def read_json(path: Path) -> dict | None:
    """Returns path's JSON, or None when it is missing or unreadable."""
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def when(text: str | None) -> datetime | None:
    """Parses an ISO time, or returns None."""
    return datetime.fromisoformat(text) if text else None


# --- live process side ---------------------------------------------------------------------

class Outbox:
    """The live process's alerts, inserted into live_events on a writer thread with its own
    connection, so posting one never waits for the disk."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Creates the table, then starts the writer on db's file (in place when in memory)."""
        db.executescript(EVENTS_SCHEMA)
        db.commit()
        self.db = db
        self.path = db.execute("PRAGMA database_list").fetchone()[2]
        self.queue: queue.Queue[tuple | None] = queue.Queue()
        self.failed = 0
        self.thread = None
        if self.path:
            self.thread = threading.Thread(target=self._run, name="live-outbox", daemon=True)
            self.thread.start()

    def post(self, kind: str, **payload: Any) -> None:
        """Queues one event."""
        row = (datetime.now(UTC).isoformat(timespec="milliseconds"), kind,
               json.dumps(payload, default=str))
        if self.thread is None:
            self._insert(self.db, row)
        else:
            self.queue.put(row)

    @staticmethod
    def _insert(db: sqlite3.Connection, row: tuple) -> None:
        db.execute("INSERT INTO live_events (at, kind, payload) VALUES (?, ?, ?)", row)
        db.commit()

    def _run(self) -> None:
        db = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        try:
            while True:
                row = self.queue.get()
                if row is None:
                    return
                GATE.wait("outbox")  # alerts are inserted once the trade is done
                try:
                    self._insert(db, row)
                except Exception as exc:
                    self.failed += 1
                    log.warning("bridge.outbox_failed", error=repr(exc)[:200])
        finally:
            db.close()

    def close(self) -> None:
        """Writes what is queued and stops the writer."""
        if self.thread is not None:
            self.queue.put(None)
            self.thread.join(timeout=10)


def outbox_notifiers(outbox: Outbox) -> tuple[Callable[..., None], Callable[..., None]]:
    """Returns notify and notify_all for the live process's trader: each posts the alert for the
    desk to send, to the trades topic or to every topic, with the desk's Halt button when the
    alert asked for one."""
    def notify(title, body, *, urgent=False, tags="", actions=""):
        outbox.post("alert", title=title, body=body, urgent=urgent, tags=tags,
                    button="halt" if actions else "")

    def notify_all(title, body, *, urgent=False, tags="", actions=""):
        outbox.post("alert", title=title, body=body, urgent=urgent, tags=tags, all=True,
                    button="halt" if actions else "")

    return notify, notify_all


@dataclass
class DeskWatch:
    """Tells the live process how long the monitor's desk has been silent: its heartbeat file's
    age, counted from the process's start when the file is older or missing."""

    path: Path = DESK_PATH
    down_after_s: float = DESK_DOWN_S
    began: datetime = field(default_factory=lambda: datetime.now(UTC))

    def seen(self) -> datetime:
        """Returns when the desk was last seen alive (at the latest, the process's start)."""
        try:
            at = datetime.fromtimestamp(self.path.stat().st_mtime, UTC)
        except OSError:
            return self.began
        return max(at, self.began)

    def stop_reason(self, now: datetime) -> str | None:
        """Returns why trading pauses for the monitor being down, or None."""
        silent = (now - self.seen()).total_seconds()
        if silent < self.down_after_s:
            return None
        return (f"the monitor has been down for {silent / 60:,.0f} min (no alerts or phone "
                "buttons); paused until it is back")


@dataclass
class ResumeWatch:
    """Notices a phone Resume (RESUME_PATH) pressed after the live process started."""

    path: Path = RESUME_PATH
    seen: str | None = None

    def start(self) -> None:
        """Ignores a Resume pressed before now."""
        self.seen = self.read()

    def read(self) -> str | None:
        try:
            return self.path.read_text().strip() or None
        except OSError:
            return None

    def pressed(self) -> bool:
        """Returns True once for each new Resume."""
        value = self.read()
        if value is None or value == self.seen:
            return False
        self.seen = value
        return True


# --- monitor (desk) side -------------------------------------------------------------------

def write_check(path: Path, rec, writer: FileWriter | None = None) -> None:
    """Writes the live process's latest position check for the desk (on writer's thread
    when given)."""
    (writer.put if writer is not None else write_json)(path, {
        "last_ok": rec.last_ok.isoformat() if rec.last_ok else None,
        "strikes": rec.strikes,
        "checks": rec.checks,
        "failures": rec.failures,
        "stale_s": rec.stale_s,
        "readings": {v.value: {"spendable": str(r.spendable),
                               "positions_value": str(r.positions_value),
                               "started_at": r.started_at.isoformat()}
                     for v, r in rec.readings.items()},
        "written_at": datetime.now(UTC).isoformat()})


# --- monitor (desk) side -------------------------------------------------------------------

@dataclass
class CheckFile:
    """The desk's copy of the live process's position check (CHECK_PATH), in place of a
    Reconciler: its time, differences being rechecked and balance reads, which the desk's
    status lines, balance watch and cash estimates use."""

    path: Path = CHECK_PATH
    stale_s: float = 120.0
    last_ok: datetime | None = None
    strikes: dict[str, int] = field(default_factory=dict)
    readings: dict = field(default_factory=dict)
    expected: dict = field(default_factory=dict)
    checks: int = 0
    failures: int = 0
    mtime: float | None = None

    def load(self) -> bool:
        """Rereads the file when it changed; returns True when it did."""
        try:
            mtime = self.path.stat().st_mtime
        except OSError:
            return False
        if mtime == self.mtime:
            return False
        value = read_json(self.path)
        if value is None:
            return False
        from moneymaker.execution.live import Reading

        self.mtime = mtime
        self.last_ok = when(value.get("last_ok"))
        self.strikes = dict(value.get("strikes") or {})
        self.checks = int(value.get("checks") or 0)
        self.failures = int(value.get("failures") or 0)
        self.readings = {
            Venue(v): Reading(Decimal(r["spendable"]), Decimal(r["positions_value"]),
                              datetime.fromisoformat(r["started_at"]))
            for v, r in (value.get("readings") or {}).items()}
        return True

    async def check(self) -> list[str]:
        """Rereads the file (the Reconciler's check, done by the live process)."""
        self.load()
        return []

    def stale_reason(self, now: datetime) -> str | None:
        """Returns why trades wait for the position check, or None (Reconciler's text)."""
        if self.last_ok is None:
            return "positions not yet reconciled"
        age = (now - self.last_ok).total_seconds()
        if age > self.stale_s:
            return f"positions last reconciled {age:,.0f} s ago (limit {self.stale_s:g} s)"
        if self.strikes:
            return "position check found a difference; checking again"
        return None

    def add(self, *args, **kwargs) -> None:
        """The desk never trades; nothing to add."""


def write_desk(path: Path, now: datetime) -> None:
    """Writes the desk's heartbeat for the live process."""
    write_json(path, {"at": now.isoformat(), "pid": os.getpid()})


def read_events(db: sqlite3.Connection, after: int) -> list[tuple[int, str, dict]]:
    """Returns live_events rows after id after, oldest first."""
    try:
        rows = db.execute("SELECT id, kind, payload FROM live_events WHERE id > ? ORDER BY id",
                          (after,)).fetchall()
    except sqlite3.OperationalError:
        return []  # no live process has created the table yet
    return [(i, k, json.loads(p)) for i, k, p in rows]


def last_event(db: sqlite3.Connection) -> int:
    """Returns the newest live_events id, or 0."""
    try:
        return db.execute("SELECT COALESCE(MAX(id), 0) FROM live_events").fetchone()[0]
    except sqlite3.OperationalError:
        return 0


@dataclass
class PeerState:
    """One reading of STATE_PATH."""

    at: datetime
    began: datetime
    mode: str
    started: int
    in_flight: int
    stop: str | None
    left: Decimal
    pid: int

    @classmethod
    def parse(cls, value: dict) -> PeerState:
        return cls(datetime.fromisoformat(value["at"]), datetime.fromisoformat(value["began"]),
                   value["mode"], int(value["started"]), int(value["in_flight"]),
                   value.get("stop"), Decimal(str(value.get("left", "0"))),
                   int(value.get("pid", 0)))


@dataclass
class LivePeer:
    """The desk's view of the live process: its state file and the Resume file it reads."""

    db: sqlite3.Connection
    table: str
    state_path: Path = STATE_PATH
    resume_path: Path = RESUME_PATH
    stale_s: float = STATE_STALE_S
    state: PeerState | None = None
    began: datetime | None = None
    restarted: bool = False
    mode: str = "live"

    def load(self) -> PeerState | None:
        """Rereads the state file; notes a restart of the live process."""
        value = read_json(self.state_path)
        if value is None:
            return self.state
        try:
            state = PeerState.parse(value)
        except (KeyError, ValueError, TypeError):
            return self.state
        if state.mode != self.mode:
            return self.state  # another mode's process (a dry run) is not this desk's peer
        if self.began is not None and state.began != self.began:
            self.restarted = True
        self.began = state.began
        self.state = state
        return state

    def fresh(self, now: datetime) -> PeerState | None:
        """Returns the state when it was written in the last stale_s, else None."""
        s = self.state
        if s is None or (now - s.at).total_seconds() > self.stale_s:
            return None
        return s

    def stop_reason(self, now: datetime) -> str | None:
        """Returns why the live process is not trading, or None."""
        s = self.fresh(now)
        if s is None:
            return "the live process is not running"
        return s.stop

    def left(self) -> Decimal:
        """Returns the dollars a trade left unhedged in the live process this session."""
        return self.state.left if self.state is not None else Decimal(0)

    def resume(self, now: datetime) -> None:
        """Tells the live process a phone Resume was pressed."""
        self.resume_path.write_text(now.isoformat() + "\n")
