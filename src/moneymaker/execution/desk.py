"""The monitor's live desk: it reports on the live process (live_process.py), which trades and
checks its positions on its own (docs/LIVE.md, "Two processes").

The desk is a LiveTrader that never gets an edge. It reads the live process's state and
position check from their files, and sends every alert the live process posts in live_events,
adding each trade's cash left and the paper trade on the same signal, as the monitor's live
trader did itself. It keeps the balance watch, settlement, status lines, the halt and resume
alerts and the phone buttons, and writes a heartbeat the live process checks: without it for
10 minutes the live process pauses.
"""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import structlog

from moneymaker.execution.bridge import DESK_PATH, LivePeer, last_event, read_events, write_desk
from moneymaker.execution.live import ZERO, cash_lines
from moneymaker.matching.store import run_read_only
from moneymaker.models import Venue

log = structlog.get_logger(__name__)

POLL_S = 0.5
DOWN_ALERT_S = 60.0
TWIN_MATCH_S = 1.0
TWIN_APPEAR_S = 1.0


def find_twin(outcomes: dict, key: tuple, started: datetime,
              within_s: float = TWIN_MATCH_S) -> asyncio.Future | None:
    """Returns the paper outcome of the episode on pair key whose start is nearest started,
    within within_s: the two processes read the books separately, so the same signal starts its
    episode a few milliseconds apart in each."""
    best, gap = None, within_s
    for (pair, at), fut in list(outcomes.items()):
        if tuple(pair) != key:
            continue
        d = abs((at - started).total_seconds())
        if d <= gap:
            best, gap = fut, d
    return best


@dataclass
class LiveDesk:
    """Sends the live process's alerts and keeps its position checks; see the module doc."""

    trader: Any  # the desk's LiveTrader
    peer: LivePeer
    send_trade: Callable[..., None]
    send_all: Callable[..., None]
    paper: Any = None  # the monitor's paper trader, for the paper lines
    read_cash: Callable[[int | None], Awaitable[dict[Venue, Decimal]]] | None = None
    desk_path: Any = DESK_PATH
    poll_s: float = POLL_S
    last_id: int | None = None
    tasks: set[asyncio.Task] = field(default_factory=set)
    # Sends any new halt alert (PhoneUpdates.tick): the live process's halts are files only.
    halt_poll: Callable[[datetime], None] | None = None
    down_since: datetime | None = None
    down_alerted: bool = False

    async def run(self) -> None:
        """Polls the live process's state and alerts until cancelled."""
        if self.last_id is None:
            self.last_id = await run_read_only(self.peer.db, last_event)
        while True:
            try:
                await self.tick(datetime.now(UTC))
            except Exception as exc:
                log.warning("desk.tick_failed", error=repr(exc)[:300])
            await asyncio.sleep(self.poll_s)

    async def tick(self, now: datetime) -> None:
        """Writes the heartbeat, rereads the live process's position check, notes a restart of
        the live process, sends the resume alert when due and the new alerts."""
        with contextlib.suppress(OSError):
            write_desk(self.desk_path, now)
        if self.trader.reconciler is not None:
            self.trader.reconciler.load()
        if self.halt_poll is not None:
            self.halt_poll(now)
        self.peer.load()
        if self.peer.restarted:
            self.peer.restarted = False
            if self.trader.stopped_for is None:
                self.trader.stopped_for = "the live process (re)started"
        self.watch_down(now)
        self.trader.watch_resume(now)
        self.trader.flush_no_fills(now, self.send_trade)
        after = self.last_id or 0
        events = await run_read_only(self.peer.db, lambda db: read_events(db, after))
        for event_id, kind, payload in events:
            self.last_id = max(self.last_id or 0, event_id)
            self.handle(kind, payload)

    def watch_down(self, now: datetime) -> None:
        """Sends an urgent alert once the live process has been silent for DOWN_ALERT_S, and
        a follow-up when it is back."""
        if self.peer.fresh(now) is not None:
            if self.down_alerted:
                self.send_all("MoneyMaker: live process back",
                              "The live trader is running again; trading resumes once it has "
                              "a current position check.", tags="white_check_mark")
            self.down_since, self.down_alerted = None, False
            return
        self.down_since = self.down_since or now
        if not self.down_alerted and (now - self.down_since).total_seconds() >= DOWN_ALERT_S:
            self.down_alerted = True
            self.send_all("MoneyMaker: live process down",
                          f"The live trader has written no state for over {DOWN_ALERT_S:.0f} s, "
                          "so nothing is trading. Check moneymaker-live on the server.",
                          urgent=True, tags="rotating_light")
            log.error("desk.live_process_down", since=self.down_since.isoformat())

    def handle(self, kind: str, payload: dict) -> None:
        """Sends one event's alert; trade and no-fill alerts wait for their paper and cash
        lines beside the loop."""
        if kind == "alert":
            actions = self.trader.halt_button if payload.get("button") == "halt" else ""
            send = self.send_all if payload.get("all") else self.send_trade
            send(payload["title"], payload["body"], urgent=bool(payload.get("urgent")),
                 tags=payload.get("tags", ""), actions=actions)
            return
        if kind in ("trade", "no_fill"):
            work = self.trade(payload) if kind == "trade" else self.no_fill(payload)
            task = asyncio.get_running_loop().create_task(work)
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)
            return
        log.warning("desk.unknown_event", kind=kind)

    async def paper_lines(self, payload: dict) -> list[str]:
        """Returns the paper trade's lines for the live trade's signal (LiveTrader.paper_twin);
        empty without a paper trader."""
        if self.paper is None or self.trader.twin is None:
            return []
        ep = payload.get("episode")
        fut = None
        if ep:
            key, started = (ep[0], ep[1]), datetime.fromisoformat(ep[2])
            loop = asyncio.get_running_loop()
            deadline = loop.time() + TWIN_APPEAR_S
            while True:
                fut = find_twin(self.paper.outcomes, key, started)
                if fut is not None or loop.time() >= deadline:
                    break
                await asyncio.sleep(0.05)
        return await self.trader.paper_twin(fut)

    async def trade(self, payload: dict) -> None:
        """Sends a trade's alert with each venue's cash left, read fresh from the venues, or
        estimated from the last position check minus this trade's spend when the read fails
        (LiveTrader.announce)."""
        try:
            paper = await self.paper_lines(payload)
            spent = {Venue(v): Decimal(x) for v, x in payload.get("spent", {}).items()}
            cash, note = None, ""
            if payload.get("virtual_cash") is not None:
                cash = {Venue(v): Decimal(x) for v, x in payload["virtual_cash"].items()}
                note = " (dry-run, virtual)"
            elif self.read_cash is not None:
                try:
                    cash = await asyncio.wait_for(self.read_cash(payload.get("shard")),
                                                  self.trader.cash_timeout_s)
                except Exception as exc:
                    log.warning("live.cash_read_failed", error=repr(exc)[:200])
            rec = self.trader.reconciler
            if cash is None and rec is not None and rec.readings:
                cash = {v: r.spendable for v, r in rec.readings.items()}
                if self.trader.mode == "live":
                    for venue, x in spent.items():
                        cash[venue] = cash.get(venue, ZERO) - x
                note = " (estimated)"
            body = "\n".join(payload["lines"] + paper + cash_lines(cash, note, spent))
            self.send_trade(payload["title"], body, urgent=bool(payload.get("urgent")),
                            tags="money_with_wings")
        except Exception as exc:
            log.warning("live.trade_alert_failed", error=repr(exc)[:200])

    async def no_fill(self, payload: dict) -> None:
        """Adds a no-fill, with the paper trade's line, to the hourly summary
        (LiveTrader.no_fills), which tick sends once its hour is over."""
        try:
            paper = await self.paper_lines(payload)
            self.trader.no_fills.add(datetime.now(UTC), payload["body"].split("\n"), paper)
        except Exception as exc:
            log.warning("live.trade_alert_failed", error=repr(exc)[:200])

    async def drain(self) -> None:
        """Waits for alerts being completed."""
        if self.tasks:
            await asyncio.gather(*list(self.tasks), return_exceptions=True)
