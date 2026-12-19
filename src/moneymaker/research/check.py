"""Replays real paper trades with their own latencies and compares outcomes (docs/RESEARCH.md 3.4).

Each paper trade in the window (main and shadow traders) is replayed at its own decision time,
with the round trips the paper simulator drew for it (from its journal timings), its planned
size and the paper fill model. Agreement is the share of trades whose replayed outcome matches.
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field

from moneymaker.research.replay import EdgeCache, ExecParams, Timing, simulate
from moneymaker.research.tape import Episode, ts

PAPER_TO_REPLAY = {"hedged": "hedged", "no_fill": "no_fill", "unwound": "unwound",
                   "partial_unwound": "partial"}
TABLES = ("paper_trades", "paper_trades_shadow")
MIN_TRADES = 10
MIN_AGREEMENT = 0.85
DEFAULT_K_S = 0.015


@dataclass
class CheckRow:
    """One paper trade and its replay."""

    table: str
    trade_id: int
    episode_uid: str | None
    paper: str
    replay: str
    paper_net: float
    replay_net: float | None


@dataclass
class CheckResult:
    """All compared trades and the agreement."""

    rows: list[CheckRow] = field(default_factory=list)

    @property
    def compared(self) -> list[CheckRow]:
        """Returns the trades that had a taped episode to replay."""
        return [r for r in self.rows if r.replay not in ("no tape", "no edge on tape")]

    @property
    def agreement(self) -> float | None:
        """Returns the share of compared trades whose outcomes match, or None without any."""
        c = self.compared
        return sum(r.paper == r.replay for r in c) / len(c) if c else None

    @property
    def failed(self) -> bool:
        """Returns True when enough trades were compared and too few agree."""
        a = self.agreement
        return a is not None and len(self.compared) >= MIN_TRADES and a < MIN_AGREEMENT

    def summary(self) -> dict:
        """Returns the counts and agreement, for the run record and printing."""
        c = self.compared
        return {"trades": len(self.rows), "compared": len(c),
                "agree": sum(r.paper == r.replay for r in c), "agreement": self.agreement,
                "paper_net": round(sum(r.paper_net for r in c), 4),
                "replay_net": round(sum(r.replay_net or 0.0 for r in c), 4),
                "failed": self.failed}

    def paper_trade_by_episode(self) -> dict[str, int]:
        """Returns each episode's main-trader paper trade id."""
        return {r.episode_uid: r.trade_id for r in self.rows
                if r.episode_uid and r.table == "paper_trades"}


def leg_seconds(timings: dict, stage: str) -> float | None:
    """Returns a stage's simulated round trip in seconds from journal timings, or None."""
    send, ack = timings.get(f"{stage}_send"), timings.get(f"{stage}_ack")
    return (ack - send) / 1000 if send is not None and ack is not None else None


def find_episode(eps: list[Episode], t: float) -> Episode | None:
    """Returns the latest episode of a pair that was open at t."""
    hit = None
    for e in eps:
        end = e.end if e.end is not None else e.until
        if e.start <= t + 0.001 and end >= t - 0.001:
            hit = e
    return hit


def paper_check(db: sqlite3.Connection, episodes: list[Episode], since: str, until: str
                ) -> CheckResult:
    """Replays every paper trade opened in [since, until) and returns the comparison."""
    by_pair: dict[tuple[str, str], list[Episode]] = {}
    for e in episodes:
        by_pair.setdefault((e.pair.kalshi_id, e.pair.pm_id), []).append(e)
    cache = EdgeCache()
    result = CheckResult()
    have = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    for table in TABLES:
        if table not in have:
            continue
        rows = db.execute(
            f"SELECT id, started_at, kalshi_id, pm_id, status, planned, locked_net, "
            f"realized_loss, detail FROM {table} WHERE started_at >= ? AND started_at < ? "
            f"AND status IN ({', '.join('?' for _ in PAPER_TO_REPLAY)}) ORDER BY id",
            (since, until, *PAPER_TO_REPLAY)).fetchall()
        for tid, started, k, p, status, planned, locked, loss, detail in rows:
            paper = PAPER_TO_REPLAY[status]
            net = (locked or 0.0) - (loss or 0.0)
            t = ts(started)
            ep = find_episode(by_pair.get((k, p), []), t)
            if ep is None:
                result.rows.append(CheckRow(table, tid, None, paper, "no tape", net, None))
                continue
            i = ep.tape.first_at_or_after(t - 0.0005)
            edge = cache.get(ep, i) if i < len(ep.tape.states) else None
            if edge is None or edge.contracts < 1:
                result.rows.append(CheckRow(table, tid, ep.uid, paper, "no edge on tape", net,
                                            None))
                continue
            timings = json.loads(detail or "{}").get("timings", {})
            pm_s = leg_seconds(timings, "leg1") or 0.07
            k_s = leg_seconds(timings, "leg2_0") or DEFAULT_K_S
            params = ExecParams(max_contracts=planned)
            out = simulate(ep, ep.tape.states[i], edge, params, Timing(pm_s, k_s, 0, 0, "paper"))
            result.rows.append(CheckRow(table, tid, ep.uid, paper, out.outcome, net, out.profit))
    return result
