from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path

ZERO = Decimal(0)
HALT_PATH = Path("data/HALT")


@dataclass(frozen=True)
class RiskLimits:
    """Hard limits checked before every trade, starting at the stage-2 pilot values.

    A trade is refused when trading is halted, the pair's status is not allowed, the signal has
    not lasted min_signal_age_s, its notional exceeds max_pair_notional or max_contracts, its
    first leg alone could exceed max_unhedged_notional, or the day's realized loss or the open
    unhedged notional has reached its cap.
    """

    max_contracts: Decimal = Decimal(5)
    max_pair_notional: Decimal = Decimal(10)
    max_venue_notional: Decimal = Decimal(25)
    max_unhedged_notional: Decimal = Decimal(5)
    max_daily_loss: Decimal = Decimal(10)
    min_signal_age_s: float = 2.0
    max_book_age_s: float | None = 10.0
    min_edge_per_contract: Decimal = Decimal("0.01")
    allowed_statuses: frozenset[str] = frozenset({"approved_equivalent"})
    hedge_retries: int = 2
    hedge_max_loss_per_contract: Decimal = Decimal("0.03")
    unwind_slippage: Decimal = Decimal("0.05")


@dataclass
class RiskManager:
    """Holds the halt state, today's realized loss and open unhedged notional.

    Halting is sticky: it ends only when the HALT file is removed and resume() is called.
    """

    limits: RiskLimits = field(default_factory=RiskLimits)
    halt_path: Path = HALT_PATH
    daily_loss: Decimal = ZERO
    unhedged: Decimal = ZERO
    halted_reason: str | None = None
    day: str | None = None

    def roll(self, now: datetime) -> None:
        """Resets the daily loss at the first check of a new local day."""
        today = now.astimezone().date().isoformat()
        if self.day != today:
            self.day, self.daily_loss = today, ZERO

    def halt(self, reason: str) -> None:
        """Stops all new trades and writes the reason to the HALT file."""
        self.halted_reason = reason
        self.halt_path.parent.mkdir(parents=True, exist_ok=True)
        self.halt_path.write_text(reason + "\n")

    def halted(self) -> str | None:
        """Returns why trading is halted, or None; a HALT file present on disk also halts."""
        if self.halted_reason:
            return self.halted_reason
        if self.halt_path.exists():
            return self.halt_path.read_text().strip() or "HALT file present"
        return None

    def resume(self) -> None:
        """Clears the halt after the HALT file has been removed by hand."""
        if not self.halt_path.exists():
            self.halted_reason = None

    def check(
        self, *, status: str, signal_age_s: float, contracts: Decimal, notional: Decimal,
        first_leg_notional: Decimal, edge_per_contract: Decimal, now: datetime,
    ) -> str | None:
        """Returns the reason a trade is refused, or None when every limit allows it."""
        self.roll(now)
        lim = self.limits
        reason = self.halted()
        if reason:
            return f"halted: {reason}"
        if status not in lim.allowed_statuses:
            return f"pair status {status} is not allowed"
        if signal_age_s < lim.min_signal_age_s:
            return f"signal is {signal_age_s:.1f} s old, needs {lim.min_signal_age_s:g} s"
        if edge_per_contract < lim.min_edge_per_contract:
            return f"edge {edge_per_contract:.4f}/ct is below {lim.min_edge_per_contract}"
        if contracts > lim.max_contracts:
            return f"{contracts} contracts exceeds {lim.max_contracts}"
        if notional > lim.max_pair_notional:
            return f"notional ${notional:.2f} exceeds ${lim.max_pair_notional}"
        if first_leg_notional > lim.max_unhedged_notional:
            return (f"first leg ${first_leg_notional:.2f} could exceed the unhedged cap "
                    f"${lim.max_unhedged_notional}")
        if self.daily_loss >= lim.max_daily_loss:
            return f"daily loss ${self.daily_loss:.2f} reached ${lim.max_daily_loss}"
        if self.unhedged >= lim.max_unhedged_notional:
            return f"unhedged ${self.unhedged:.2f} reached ${lim.max_unhedged_notional}"
        return None

    def record_loss(self, amount: Decimal, now: datetime) -> None:
        """Adds a realized loss and halts once the daily cap is reached."""
        self.roll(now)
        if amount > 0:
            self.daily_loss += amount
        if self.daily_loss >= self.limits.max_daily_loss:
            self.halt(f"daily loss ${self.daily_loss:.2f} reached ${self.limits.max_daily_loss}")

    def note_exposure(self, amount: Decimal) -> None:
        """Records the unhedged notional of a trade in progress without halting."""
        self.unhedged = max(amount, ZERO)

    def set_unhedged(self, amount: Decimal) -> None:
        """Records open unhedged notional and halts when it exceeds the cap."""
        self.unhedged = max(amount, ZERO)
        if self.unhedged > self.limits.max_unhedged_notional:
            self.halt(f"unhedged ${self.unhedged:.2f} exceeds "
                      f"${self.limits.max_unhedged_notional}")
