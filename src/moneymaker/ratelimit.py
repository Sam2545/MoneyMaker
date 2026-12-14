from __future__ import annotations

import asyncio
import time


class TokenBucket:
    """Async token bucket allowing `rate` acquisitions per second with burst `capacity`."""

    def __init__(self, rate: float, capacity: float | None = None) -> None:
        """Creates a full bucket that refills at rate tokens per second up to capacity."""
        self.rate = rate
        self.capacity = capacity if capacity is not None else rate
        self._tokens = self.capacity
        self._last = time.monotonic()
        self._lock = asyncio.Lock()

    def try_acquire(self, tokens: float = 1.0) -> bool:
        """Consumes tokens and returns True only if they are free now and nobody is waiting."""
        if self._lock.locked():
            return False
        now = time.monotonic()
        self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
        self._last = now
        if self._tokens < tokens:
            return False
        self._tokens -= tokens
        return True

    async def acquire(self, tokens: float = 1.0) -> None:
        """Waits until tokens are available, then consumes them."""
        async with self._lock:
            while True:
                now = time.monotonic()
                self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
                self._last = now
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return
                await asyncio.sleep((tokens - self._tokens) / self.rate)
