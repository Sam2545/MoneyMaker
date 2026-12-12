"""Text reports of the latest survival fit and of how well predictions matched outcomes."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from moneymaker.survival.km import Curve, from_counts
from moneymaker.survival.strata import ALL, DIMENSIONS

REPORT_AGES = (0.0, 0.5, 1.0, 2.0)
SCORED = ("survived", "terminated")


def latest_fit(db: sqlite3.Connection) -> tuple[str | None, list[dict[str, Any]]]:
    """Returns the newest fit's id and its rows, each with its rebuilt curve."""
    db.row_factory = sqlite3.Row
    row = db.execute("SELECT fit_uid, fit_at FROM survival_fits ORDER BY id DESC LIMIT 1"
                     ).fetchone()
    if row is None:
        return None, []
    rows = []
    for r in db.execute("SELECT * FROM survival_fits WHERE fit_uid = ? ORDER BY stratum",
                        (row["fit_uid"],)):
        counts = json.loads(r["curve"])
        d = dict(r)
        d["curve_obj"] = from_counts(counts["step"], counts["at_risk"], counts["terminated"],
                                     counts["censored"])
        rows.append(d)
    return row["fit_at"], rows


def fit_lines(fit_at: str | None, rows: list[dict[str, Any]], horizons: tuple[float, float],
              min_at_risk: int) -> list[str]:
    """Returns one line per stratum: counts, S at each horizon and C at the report ages."""
    if fit_at is None:
        return ["no survival fit yet"]
    l1, l2 = horizons
    head = (f"{'stratum':<18}{'n':>7}{'ended':>7}{'cens':>6}{'open':>6}"
            f"{f'S({l1:g})':>9}{f'S({l2:g})':>9}"
            + "".join(f"{f'C{l2:g}@{a:g}':>11}" for a in REPORT_AGES))
    lines = [f"fit at {fit_at}  (C{l2:g}@a: chance an episode alive at age a lasts {l2:g} s "
             f"more; * fewer than {min_at_risk} at risk)", head]
    for r in sorted(rows, key=lambda r: (r["stratum"] != ALL, r["stratum"])):
        c: Curve = r["curve_obj"]
        cells = []
        for a in REPORT_AGES:
            got = c.conditional(a, l2)
            if got is None:
                cells.append(f"{'-':>11}")
            else:
                mark = "*" if got[2] < min_at_risk else " "
                cells.append(f"{got[0]:>10.3f}{mark}")
        lines.append(f"{r['stratum']:<18}{r['n_episodes']:>7}{r['n_terminated']:>7}"
                     f"{r['n_censored']:>6}{r['n_open']:>6}{c.survival(l1):>9.3f}"
                     f"{c.survival(l2):>9.3f}" + "".join(cells))
    return lines


def calibration(db: sqlite3.Connection, since: str, horizon: float, column: str = "all_c",
                bins: int = 10) -> dict[str, Any]:
    """Returns predicted against observed survival in bins of predicted C, and the Brier score.

    Only predictions resolved as survived or terminated count; censored and unknown ones
    are reported separately.
    """
    db.row_factory = sqlite3.Row
    rows = db.execute(
        f"SELECT {column} AS c, outcome FROM survival_predictions WHERE predicted_at >= ? "
        "AND abs(horizon_s - ?) < 1e-6", (since, horizon)).fetchall()
    scored = [(r["c"], r["outcome"] == "survived") for r in rows if r["outcome"] in SCORED]
    other = {o: sum(r["outcome"] == o for r in rows) for o in ("censored", "unknown")}
    table = []
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        sel = [(c, ok) for c, ok in scored if lo <= c < hi or (b == bins - 1 and c == 1.0)]
        if sel:
            table.append({"bin": f"{lo:.1f}-{hi:.1f}", "n": len(sel),
                          "predicted": sum(c for c, _ in sel) / len(sel),
                          "observed": sum(ok for _, ok in sel) / len(sel)})
    brier = (sum((c - ok) ** 2 for c, ok in scored) / len(scored)) if scored else None
    return {"n": len(scored), "brier": brier, "bins": table, **other}


def calibration_lines(db: sqlite3.Connection, since: str, horizon: float) -> list[str]:
    """Returns the calibration table for the all curve and the Brier score of each group."""
    base = calibration(db, since, horizon)
    lines = [f"calibration, horizon {horizon:g} s: {base['n']} scored predictions "
             f"({base['censored']} censored, {base['unknown']} unknown not scored)"]
    if not base["n"]:
        return lines
    lines.append(f"{'predicted C':<12}{'n':>8}{'predicted':>11}{'observed':>10}")
    for b in base["bins"]:
        lines.append(f"{b['bin']:<12}{b['n']:>8}{b['predicted']:>11.3f}{b['observed']:>10.3f}")
    scores = [f"all {base['brier']:.4f}"]
    for dim in DIMENSIONS:
        s = calibration(db, since, horizon, f"{dim}_c")
        if s["brier"] is not None:
            scores.append(f"{dim} {s['brier']:.4f}")
    lines.append("Brier score (lower is better): " + ", ".join(scores))
    return lines
