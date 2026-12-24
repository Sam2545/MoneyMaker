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

    def _refill(self) -> None:
        now = time.monotonic()
        self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
        self._last = now

    def try_acquire(self, tokens: float = 1.0, reserve: float = 0.0) -> bool:
        """Consumes tokens and returns True only if they are free now, leaving reserve
        tokens, and nobody is waiting."""
        if self._lock.locked():
            return False
        self._refill()
        if self._tokens < tokens + reserve:
            return False
        self._tokens -= tokens
        return True

    async def acquire(self, tokens: float = 1.0, reserve: float = 0.0) -> None:
        """Waits until tokens are available with reserve tokens left over, then consumes
        them. Callers wait in turn; acquire_first() goes ahead of them."""
        async with self._lock:
            while True:
                self._refill()
                if self._tokens >= tokens + reserve:
                    self._tokens -= tokens
                    return
                await asyncio.sleep((tokens + reserve - self._tokens) / self.rate)

    async def acquire_first(self, tokens: float = 1.0) -> None:
        """Consumes tokens ahead of every acquire() waiting, using the reserve they leave;
        when none are free, waits only for its own (the count may dip below zero, which
        delays the next callers by as much)."""
        self._refill()
        if self._tokens < tokens:
            await asyncio.sleep((tokens - self._tokens) / self.rate)
            self._refill()
        self._tokens -= tokens
