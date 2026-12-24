"""The trade gate: background threads of the live process stand aside while a trade runs.

Only one thread runs Python code at a time (the GIL), and CPython gives the trading thread no
priority: a background thread working when PM's reply arrives makes the trader wait for the
interpreter, up to the 1 ms switch interval at a time. The gate closes when the live trader
accepts an edge and opens when that trade's task ends (hedge, retries and unwind included);
each background thread calls wait() before its next piece of Python work, so none starts
while a trade is in flight. Waiting on the gate blocks in C and holds no lock.

A thread already inside a step (a library decoding a frame, a reply being parsed) finishes
that step first; only running the job in another process removes that. wait() gives up
after MAX_WAIT_S so a trade that never ends cannot stall the background work for good, and
stats() reports how often and how long each thread waited.
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict

MAX_WAIT_S = 10.0


class TradeGate:
    """Counts trades in flight; open when there are none."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._open = threading.Event()
        self._open.set()
        self.in_flight = 0
        self.closed_at: float | None = None
        self.closed_s = 0.0
        self.waits: dict[str, int] = defaultdict(int)
        self.waited_s: dict[str, float] = defaultdict(float)

    def close(self) -> None:
        """Marks one more trade in flight (closes the gate on the first)."""
        with self._lock:
            self.in_flight += 1
            if self.in_flight == 1:
                self._open.clear()
                self.closed_at = time.perf_counter()

    def open(self) -> None:
        """Marks one trade done (opens the gate after the last)."""
        with self._lock:
            self.in_flight = max(0, self.in_flight - 1)
            if self.in_flight == 0:
                if self.closed_at is not None:
                    self.closed_s += time.perf_counter() - self.closed_at
                    self.closed_at = None
                self._open.set()

    def is_open(self) -> bool:
        """Returns True when no trade is in flight."""
        return self._open.is_set()

    def wait(self, who: str, timeout_s: float = MAX_WAIT_S) -> float:
        """Blocks the calling (background) thread while a trade is in flight, at most
        timeout_s; returns the seconds waited."""
        if self._open.is_set():
            return 0.0
        started = time.perf_counter()
        self._open.wait(timeout_s)
        waited = time.perf_counter() - started
        with self._lock:
            self.waits[who] += 1
            self.waited_s[who] += waited
        return waited

    def stats(self) -> dict[str, float | int]:
        """Returns, and resets, the time closed and each thread's waits since the last call."""
        with self._lock:
            now = time.perf_counter()
            closed = self.closed_s + (now - self.closed_at if self.closed_at is not None else 0)
            if self.closed_at is not None:
                self.closed_at = now
            out: dict[str, float | int] = {"gate_closed_ms": round(closed * 1000, 1)}
            for who, n in self.waits.items():
                out[f"gate_waits_{who}"] = n
                out[f"gate_wait_ms_{who}"] = round(self.waited_s[who] * 1000, 1)
            self.closed_s = 0.0
            self.waits.clear()
            self.waited_s.clear()
            return out


# The live process's gate (one process, one trader).
GATE = TradeGate()
