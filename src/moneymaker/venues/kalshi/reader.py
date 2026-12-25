"""Several Kalshi book connections read in a process of their own.

Each extra connection repeats the whole feed. Reading a WebSocket message and decoding it costs
more than applying it, so extra connections on the trading loop cost it several times the CPU
of one and delay trades in bursts. Here a child process holds the connections, drops what
another connection already sent (feed.ClockMerge) and passes one gapless stream over a local
socket; the trading loop reads that one stream, with no WebSocket or TLS work.

The child outlives resubscribes: starting Python at every 15-minute rollover would cost far
more than the handshakes. It exits when its socket closes, so it never outlives its parent.

Child to parent, one line each: a kind byte, the subscription number, a space, a payload.
F a frame as Kalshi sent it; D every connection is down; X the clocks cannot be merged;
S counters (also the sign of life). Parent to child: JSON lines, the configuration first.
"""
from __future__ import annotations

import asyncio
import collections
import contextlib
import json
import signal
import socket
import sys
import time
from collections import Counter
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import orjson
import structlog

from moneymaker.venues.kalshi.auth import KalshiSigner
from moneymaker.venues.kalshi.feed import (
    ClockBroken,
    ClockMerge,
    KalshiFeedLost,
    book_frames,
)

log = structlog.get_logger(__name__)

STATS_EVERY_S = 2.0
CHILD_SILENT_S = 15.0
START_TIMEOUT_S = 20.0


async def merged_frames(
    tickers: Sequence[str], copies: int, stagger_s: float, merge: ClockMerge,
    frames: Callable[..., Any], send: Callable[[str | bytes, dict], None],
    down: Callable[[], None],
) -> None:
    """Reads tickers over copies connections until cancelled, sending each change once.

    Every connect takes the next slot at least stagger_s after the one before. down is called
    when no connection is left. Raises ClockBroken when the connections cannot be merged.
    """
    up = [False] * copies
    loop = asyncio.get_running_loop()
    next_slot = loop.time()

    async def take_slot() -> None:
        """Waits for the next connect slot, then holds the one after for the others."""
        nonlocal next_slot
        now = loop.time()
        at = max(now, next_slot)
        next_slot = at + stagger_s
        if at > now:
            await asyncio.sleep(at - now)

    def on_state(conn: int, is_up: bool) -> None:
        """Records a connection going up or down."""
        up[conn] = is_up
        if not is_up:
            merge.lost(conn)
            if not any(up):
                merge.clear()
                down()

    async def pump(conn: int) -> None:
        """Offers one connection's frames to the merge and sends those it takes."""
        source = frames(tickers, conn=conn, on_state=lambda u: on_state(conn, u),
                        before_connect=take_slot)
        async with contextlib.aclosing(source) as stream:
            async for frame, raw in stream:
                if merge.offer(conn, frame):
                    send(raw, frame)

    tasks = [asyncio.create_task(pump(i)) for i in range(copies)]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


class Child:
    """The reading side: one subscription at a time, its lines batched per loop turn."""

    def __init__(self, writer: asyncio.StreamWriter, config: dict[str, Any]) -> None:
        """Loads the key and keeps the socket to the parent."""
        self.writer, self.config = writer, config
        self.headers: Callable[[str, str], dict[str, str]] = lambda method, path: {}
        if config["key_id"]:
            self.headers = KalshiSigner.from_pem_file(
                config["key_id"], Path(config["key_path"])).headers
        self.lines: list[bytes] = []
        self.gen = 0
        self.merge = ClockMerge(config["copies"])
        self.task: asyncio.Task | None = None
        self.closing: set[asyncio.Task] = set()

    def line(self, kind: bytes, gen: int, payload: bytes = b"") -> None:
        """Queues one line; everything queued in a loop turn leaves in one write."""
        if not self.lines:
            asyncio.get_running_loop().call_soon(self.flush)
        self.lines.append(b"%b%d %b\n" % (kind, gen, payload))

    def flush(self) -> None:
        """Writes the queued lines."""
        lines, self.lines = self.lines, []
        self.writer.write(b"".join(lines))

    def frames(self, tickers: Sequence[str], **kw: Any) -> Any:
        """Opens one connection's frames with this child's settings."""
        c = self.config
        return book_frames(c["url"], self.headers, tickers, silence_s=c["silence_s"],
                           ping_interval_s=c["ping_interval_s"],
                           max_backoff_s=c["max_backoff_s"], **kw)

    def subscribe(self, gen: int, tickers: Sequence[str]) -> None:
        """Replaces the subscription; the old connections close in the background."""
        if self.task is not None:
            self.task.cancel()
            self.closing.add(self.task)
            self.task.add_done_callback(self.closing.discard)
            self.task = None
        self.gen = gen
        self.merge = ClockMerge(self.config["copies"])
        if tickers:
            self.task = asyncio.create_task(self.run(gen, tickers, self.merge))

    async def run(self, gen: int, tickers: Sequence[str], merge: ClockMerge) -> None:
        """Runs one subscription, telling the parent if its clocks cannot be merged."""
        def send(raw: str | bytes, frame: dict) -> None:
            data = raw.encode() if isinstance(raw, str) else raw
            self.line(b"F", gen, orjson.dumps(frame) if b"\n" in data else data)

        try:
            await merged_frames(tickers, self.config["copies"], self.config["stagger_s"], merge,
                                self.frames, send, lambda: self.line(b"D", gen))
        except ClockBroken as exc:
            log.warning("kalshi.ws_clock_broken", error=str(exc))
            self.line(b"X", gen, json.dumps(str(exc)).encode())
        except Exception as exc:
            log.exception("kalshi.reader_error")
            self.line(b"X", gen, json.dumps(repr(exc)).encode())

    async def stats(self) -> None:
        """Sends the counters every STATS_EVERY_S."""
        while True:
            self.line(b"S", self.gen, orjson.dumps({
                "first": {str(k): v for k, v in self.merge.first.items()},
                "dropped": self.merge.dropped, "cpu_s": time.process_time()}))
            await asyncio.sleep(STATS_EVERY_S)


async def child_main(sock: socket.socket) -> None:
    """Runs the child until the parent closes the socket."""
    # Under systemd a stop signals both processes; the parent still needs its feed while it
    # finishes a trade in flight, and closes the socket when it is done.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, lambda: None)
    reader, writer = await asyncio.open_connection(sock=sock, limit=2**24)
    child = Child(writer, json.loads(await reader.readline()))
    stats = asyncio.create_task(child.stats())
    try:
        while line := await reader.readline():
            order = json.loads(line)
            child.subscribe(order["gen"], order["tickers"])
    except ConnectionError:
        pass
    finally:
        stats.cancel()


class _Lines(asyncio.Protocol):
    """Splits what the child writes into lines."""

    def __init__(self, on_line: Callable[[bytes], None], on_lost: Callable[[], None]) -> None:
        """Stores the callbacks for each line and for the end of the child."""
        self.on_line, self.on_lost, self.rest = on_line, on_lost, b""

    def data_received(self, data: bytes) -> None:
        """Hands on every whole line and keeps the unfinished end."""
        *lines, self.rest = (self.rest + data).split(b"\n")
        for line in lines:
            self.on_line(line)

    def connection_lost(self, exc: Exception | None) -> None:
        """Reports the child's end."""
        self.on_lost()


class ReaderProcess:
    """The trading side: starts the child, subscribes, and hands out its lines."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Keeps the child's configuration; the child starts at the first subscription."""
        self.config = config
        self.gen = 0
        self.lines: collections.deque[tuple[bytes, bytes]] = collections.deque()
        self.wake = asyncio.Event()
        self.first: Counter[int] = Counter()
        self.dropped = 0
        self.cpu_s = 0.0
        self.heard = 0.0
        self.process: asyncio.subprocess.Process | None = None
        self.transport: asyncio.Transport | None = None

    @property
    def alive(self) -> bool:
        """Returns True while the child's socket is open."""
        return self.transport is not None

    async def start(self) -> None:
        """Starts the child and sends it its configuration."""
        ours, theirs = socket.socketpair()
        try:
            self.process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "moneymaker.venues.kalshi.reader", str(theirs.fileno()),
                stdin=asyncio.subprocess.DEVNULL, pass_fds=(theirs.fileno(),),
                start_new_session=True)
        except BaseException:
            ours.close()
            raise
        finally:
            theirs.close()
        ours.setblocking(False)
        loop = asyncio.get_running_loop()
        self.heard = loop.time() + START_TIMEOUT_S - CHILD_SILENT_S
        self.transport, _ = await loop.create_connection(
            lambda: _Lines(self._line, self._lost), sock=ours)
        self.transport.write(json.dumps(self.config).encode() + b"\n")
        log.info("kalshi.reader_started", pid=self.process.pid, connections=self.config["copies"])

    def _lost(self) -> None:
        """Marks the child gone and wakes the stream so it can say so."""
        self.transport = None
        self.wake.set()

    def _line(self, line: bytes) -> None:
        """Files one line: counters are kept, lines of an older subscription dropped."""
        self.heard = asyncio.get_running_loop().time()
        head, _, payload = line.partition(b" ")
        if int(head[1:]) != self.gen:
            return
        kind = head[:1]
        if kind == b"S":
            stats = orjson.loads(payload)
            self.first = Counter({int(k): v for k, v in stats["first"].items()})
            self.dropped, self.cpu_s = stats["dropped"], stats["cpu_s"]
            return
        self.lines.append((kind, payload))
        self.wake.set()

    async def subscribe(self, tickers: Sequence[str]) -> int:
        """Replaces the subscription, starting the child if need be, and returns its number."""
        self.gen += 1
        gen = self.gen
        self.lines.clear()
        if not self.alive:
            await self.start()
        if gen == self.gen and self.transport is not None:
            self.transport.write(
                json.dumps({"gen": gen, "tickers": list(tickers)}).encode() + b"\n")
        return gen

    def unsubscribe(self, gen: int) -> None:
        """Ends subscription gen unless a newer one already replaced it."""
        if gen == self.gen and self.transport is not None:
            self.gen += 1
            self.lines.clear()
            self.transport.write(json.dumps({"gen": self.gen, "tickers": []}).encode() + b"\n")

    async def wait(self, gen: int) -> None:
        """Waits until there are lines. Raises KalshiFeedLost once the child is gone, silent
        for CHILD_SILENT_S, or on another subscription."""
        loop = asyncio.get_running_loop()
        while gen != self.gen or not self.lines:
            if gen != self.gen:
                raise KalshiFeedLost("subscription replaced")
            if not self.alive:
                raise KalshiFeedLost("reader process ended")
            self.wake.clear()
            timer = loop.call_at(self.heard + CHILD_SILENT_S + 0.01, self.wake.set)
            try:
                await self.wake.wait()
            finally:
                timer.cancel()
            if not self.lines and loop.time() - self.heard > CHILD_SILENT_S:
                self.kill()
                raise KalshiFeedLost(f"reader process silent for {CHILD_SILENT_S:g} s")

    def kill(self) -> None:
        """Ends the child at once."""
        if self.transport is not None:
            self.transport.abort()
            self.transport = None
        if self.process is not None and self.process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self.process.kill()

    async def aclose(self) -> None:
        """Closes the socket, which ends the child, and waits for it."""
        if self.transport is not None:
            self.transport.close()
            self.transport = None
        if self.process is not None:
            try:
                async with asyncio.timeout(3):
                    await self.process.wait()
            except TimeoutError:
                self.kill()
                await self.process.wait()


if __name__ == "__main__":
    import uvloop

    with contextlib.suppress(KeyboardInterrupt):
        uvloop.run(child_main(socket.socket(fileno=int(sys.argv[1]))))
