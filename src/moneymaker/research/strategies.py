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


@dataclass(frozen=True)
class AgeSchedule:
    """Enters at early_age, but waits until late_age when under late_s seconds are left before
    the market closes, where an early entry is most often left with one leg filled.

    An episode whose close time is unknown waits the longer of the two ages.
    """

    early_age: float
    late_age: float
    late_s: float = 300.0
    exec: ExecParams = field(default_factory=ExecParams)
    name: str = "age_schedule"

    @property
    def min_age(self) -> float:
        """Returns the youngest age the strategy looks at."""
        return min(self.early_age, self.late_age)

    def params(self) -> dict:
        """Returns the strategy's settings, for the run record."""
        return {"early_age": self.early_age, "late_age": self.late_age, "late_s": self.late_s,
                **asdict(self.exec)}

    def needed_age(self, seconds_to_close: float | None) -> float:
        """Returns the age an episode must reach with seconds_to_close left."""
        if seconds_to_close is None:
            return max(self.early_age, self.late_age)
        return self.late_age if seconds_to_close < self.late_s else self.early_age

    def decide(self, state: DecisionState) -> ExecParams | None:
        """Enters once the episode is as old as the time left asks for."""
        return self.exec if state.age_s >= self.needed_age(state.seconds_to_close) - 1e-9 else None


def build(name: str, *, age: float, min_cents: float | None = None,
          exec_params: ExecParams | None = None, late_age: float | None = None,
          late_s: float = 300.0):
    """Returns the named strategy; age_schedule uses age early and late_age in the last
    late_s seconds."""
    ex = exec_params or ExecParams()
    if name == "age_schedule":
        if late_age is None:
            raise ValueError("age_schedule needs --late-age")
        return AgeSchedule(age, late_age, late_s, ex)
    if name == "fixed_age":
        return FixedAge(age, ex)
    if name == "age_edge":
        if min_cents is None:
            raise ValueError("age_edge needs --min-cents")
        return AgeEdge(age, min_cents, ex)
    raise ValueError(f"unknown strategy {name!r}")


# An entry spec, as the stress test and report take it: a fixed age in seconds or a schedule.
EntrySpec = float | AgeSchedule


def entry_strategy(spec: EntrySpec, exec_params: ExecParams | None = None):
    """Returns the strategy for spec with exec_params (default ExecParams())."""
    ex = exec_params or ExecParams()
    if isinstance(spec, AgeSchedule):
        return AgeSchedule(spec.early_age, spec.late_age, spec.late_s, ex)
    return FixedAge(float(spec), ex)


def entry_max_age(spec: EntrySpec) -> float:
    """Returns the oldest age spec can enter at."""
    return max(spec.early_age, spec.late_age) if isinstance(spec, AgeSchedule) else float(spec)


def entry_record(spec: EntrySpec) -> float | dict:
    """Returns spec as stored JSON: the age, or the schedule's three settings."""
    if isinstance(spec, AgeSchedule):
        return {"early_age": spec.early_age, "late_age": spec.late_age, "late_s": spec.late_s}
    return float(spec)


def entry_text(spec: EntrySpec | dict) -> str:
    """Returns spec, or its stored record, for printing: "0.15 s" or a schedule."""
    if isinstance(spec, dict):
        spec = AgeSchedule(spec["early_age"], spec["late_age"], spec.get("late_s", 300.0))
    if isinstance(spec, AgeSchedule):
        return (f"{spec.early_age:.2f} s, {spec.late_age:.2f} s in the last "
                f"{spec.late_s / 60:g} min")
    return f"{float(spec):.2f} s"
