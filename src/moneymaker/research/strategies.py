"""Entry strategies for replays (docs/RESEARCH.md 3.3).

A strategy is shown each live taped state of an episode from its min_age on and returns the
executor settings to enter with, or None to keep waiting. Each episode enters at most once.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field

from moneymaker.research.replay import DecisionState, ExecParams


@dataclass(frozen=True)
class FixedAge:
    """Enters at the first live state at or after age seconds: the paper trader's rule."""

    age: float
    exec: ExecParams = field(default_factory=ExecParams)
    name: str = "fixed_age"

    @property
    def min_age(self) -> float:
        """Returns the youngest age the strategy looks at."""
        return self.age

    def params(self) -> dict:
        """Returns the strategy's settings, for the run record."""
        return {"age": self.age, **asdict(self.exec)}

    def decide(self, state: DecisionState) -> ExecParams | None:
        """Enters at once."""
        return self.exec


@dataclass(frozen=True)
class AgeEdge:
    """Enters at the first live state at or after age whose net edge is at least min_cents."""

    age: float
    min_cents: float
    exec: ExecParams = field(default_factory=ExecParams)
    name: str = "age_edge"

    @property
    def min_age(self) -> float:
        """Returns the youngest age the strategy looks at."""
        return self.age

    def params(self) -> dict:
        """Returns the strategy's settings, for the run record."""
        return {"age": self.age, "min_cents": self.min_cents, **asdict(self.exec)}

    def decide(self, state: DecisionState) -> ExecParams | None:
        """Enters when the edge is wide enough."""
        return self.exec if state.net_cents >= self.min_cents else None


def build(name: str, *, age: float, min_cents: float | None = None,
          exec_params: ExecParams | None = None):
    """Returns the named strategy."""
    ex = exec_params or ExecParams()
    if name == "fixed_age":
        return FixedAge(age, ex)
    if name == "age_edge":
        if min_cents is None:
            raise ValueError("age_edge needs --min-cents")
        return AgeEdge(age, min_cents, ex)
    raise ValueError(f"unknown strategy {name!r}")
