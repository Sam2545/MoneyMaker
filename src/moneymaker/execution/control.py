"""Halt and Resume buttons on the phone alerts (docs/LIVE.md section 5).

The halt alert carries a Resume button, and the status update and resume alert a Halt button.
A button posts "resume:<token>" or "halt:<token>" to a private ntfy topic (NTFY_CONTROL_TOPIC)
that PhoneControl listens to. Only messages carrying CONTROL_TOKEN, sent in the last
MAX_AGE_S, act; anything else is logged and ignored, so knowing the topic alone does nothing.

Resume refuses, and says why on the phone, while a resume would hide a real problem: the
latest position check is missing, stale or shows a difference, or a trade left contracts
unhedged this session. Otherwise it deletes the halt file, clears the halt and restarts the
trade cap's count, as a monitor restart would, without restarting.
"""
from __future__ import annotations

import asyncio
import hmac
import json
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx
import structlog

log = structlog.get_logger(__name__)

MAX_AGE_S = 300.0
RECONNECT_MAX_S = 60.0


@dataclass
class PhoneControl:
    """Listens to the control topic and halts or resumes the live trader on a valid button."""

    trader: Any  # LiveTrader
    server: str
    topic: str
    token: str
    notify: Callable[..., None] = lambda *a, **k: None
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    http: httpx.AsyncClient | None = None
    seen: deque = field(default_factory=lambda: deque(maxlen=200))
    last_id: str | None = None

    @property
    def url(self) -> str:
        return f"{self.server.rstrip('/')}/{self.topic}"

    def button(self, verb: str) -> str:
        """Returns the ntfy action for a Halt or Resume button (the Actions header format)."""
        return (f"http, {verb.capitalize()}, {self.url}, method=POST, "
                f"body={verb}:{self.token}, clear=true")

    def resume_problem(self, now: datetime) -> str | None:
        """Returns why resuming now would be unsafe, or None."""
        risk = self.trader.executor.risk
        if not risk.halted():
            return "trading is not halted"
        left = self.trader.unhedged_left()
        if left > 0:
            return (f"a trade left ${left:.2f} unhedged this session; check both accounts, "
                    "then restart the monitor")
        rec = self.trader.reconciler
        if rec is not None:
            if rec.last_ok is None:
                return "positions have not been checked yet"
            age = (now - rec.last_ok).total_seconds()
            if age > rec.stale_s:
                return f"positions last checked {age:,.0f} s ago"
            if rec.strikes:
                return ("the position check still shows a difference; check both accounts "
                        "first")
        return None

    def handle(self, text: str, sent_at: datetime | None = None, msg_id: str | None = None
               ) -> str | None:
        """Acts on one control message; returns what it did, or None when it was ignored."""
        now = self.clock()
        if msg_id is not None:
            if msg_id in self.seen:
                return None
            self.seen.append(msg_id)
        verb, _, token = text.strip().partition(":")
        verb = verb.lower()
        if verb not in ("halt", "resume") or not hmac.compare_digest(token, self.token):
            log.warning("control.ignored", reason="unknown command or wrong token")
            return None
        if sent_at is not None and (now - sent_at).total_seconds() > MAX_AGE_S:
            log.warning("control.ignored", reason="too old", verb=verb)
            return None
        risk = self.trader.executor.risk
        label = self.trader.label
        if verb == "halt":
            if risk.halted():
                return "already halted"
            risk.halt("halted from the phone")
            log.warning("control.halted")
            return "halted"
        problem = self.resume_problem(now)
        if problem is not None:
            log.warning("control.resume_refused", reason=problem)
            self.notify(f"MoneyMaker{label}: resume refused", problem, tags="no_entry")
            return f"refused: {problem}"
        halted = risk.halted()
        if self.trader.stopped_for is None:  # a halt newer than the last 30 s check
            self.trader.stopped_for = f"halted: {halted}"
        risk.halt_path.unlink(missing_ok=True)
        risk.resume()
        self.trader.filled = 0  # the trade cap counts again from here, as after a restart
        if self.trader.peer is not None:  # the live process clears its own halt and count
            self.trader.peer.resume(now)
        log.warning("control.resumed")
        self.trader.watch_resume(now)
        return "resumed"

    def on_line(self, line: str) -> str | None:
        """Handles one line of ntfy's JSON stream."""
        try:
            ev = json.loads(line)
        except ValueError:
            return None
        if ev.get("event") != "message":
            return None
        self.last_id = ev.get("id") or self.last_id
        sent = ev.get("time")
        sent_at = datetime.fromtimestamp(sent, UTC) if isinstance(sent, int | float) else None
        return self.handle(str(ev.get("message", "")), sent_at, ev.get("id"))

    async def listen(self) -> None:
        """Streams the control topic until cancelled, reconnecting with backoff; after a drop
        it asks for messages since the last one seen, so a button pressed meanwhile counts."""
        http = self.http or httpx.AsyncClient(timeout=httpx.Timeout(10, read=120))
        wait = 1.0
        try:
            while True:
                params = {"since": self.last_id} if self.last_id else {}
                try:
                    async with http.stream("GET", f"{self.url}/json", params=params) as resp:
                        resp.raise_for_status()
                        log.info("control.listening")
                        wait = 1.0
                        async for line in resp.aiter_lines():
                            if line:
                                try:
                                    self.on_line(line)
                                except Exception as exc:
                                    log.warning("control.handle_failed", error=repr(exc)[:200])
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("control.stream_failed", error=type(exc).__name__, retry_s=wait)
                await asyncio.sleep(wait)
                wait = min(wait * 2, RECONNECT_MAX_S)
        finally:
            if self.http is None:
                await http.aclose()
