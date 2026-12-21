"""The nightly research report (docs/RESEARCH.md 9).

Writes data/reports/YYYY-MM-DD/index.html: one self-contained page (inline SVG charts with hover
read-outs, light and dark, no outside files) from the newest stored search, survival and stress
runs, plus a 24-hour search, the paper-trade check and data health computed here. Also returns
the short headline the phone notification carries.
"""
from __future__ import annotations

import html
import itertools
import json
import math
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from moneymaker.research import feedgate, search
from moneymaker.research.check import paper_check
from moneymaker.research.latency import quantile
from moneymaker.research.strategies import entry_text
from moneymaker.research.tape import load_episodes, session_sampling
from moneymaker.survival import km

HEALTH_TABLES = ("pair_ticks", "episode_recordings", "opportunities", "paper_trades",
                 "paper_trades_shadow", "latency_probes", "monitor_heartbeats")
SURVIVAL_SERIES = (("all", "all episodes"), ("opener:kalshi", "Kalshi moved first"),
                   ("opener:pm", "PM moved first"))
SURVIVAL_T_MAX = 1.0


# ---------------------------------------------------------------------------------------------
# Charts


@dataclass
class Series:
    """One line of a chart, with an optional band around it."""

    name: str
    ys: list[float | None]
    slot: int = 1
    lo: list[float] | None = None
    hi: list[float] | None = None
    dashed: bool = False


@dataclass
class Chart:
    """An x-y line chart over a shared x grid."""

    cid: str
    title: str
    subtitle: str
    xs: list[float]
    series: list[Series]
    y_fmt: str = "${:,.2f}"
    x_label: str = "entry age (s)"
    y_label: str = "$ per recorded day"
    markers: list[tuple[float, str]] = field(default_factory=list)
    region: tuple[float, float, str] | None = None
    zero_line: bool = False
    tips: list[str] = field(default_factory=list)
    y_range: tuple[float, float] | None = None     # fixed axis, e.g. (0, 1) for a share


W, H = 760, 320
ML, MR, MT, MB = 64, 140, 18, 44


def nice_ticks(lo: float, hi: float, n: int = 5) -> list[float]:
    """Returns round tick values covering [lo, hi]."""
    if hi <= lo:
        hi = lo + 1
    raw = (hi - lo) / n
    mag = 10 ** math.floor(math.log10(raw))
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)
    start = math.floor(lo / step + 1e-9) * step
    count = math.ceil((hi - start) / step - 1e-9)
    return [round(start + i * step, 10) for i in range(count + 1)]


def fmt(template: str, v: float | None) -> str:
    return "\u2013" if v is None else template.format(v).replace("$-", "\u2212$")


def render(c: Chart) -> str:
    """Returns the chart as an SVG figure with a hover read-out and a data table."""
    values = [v for s in c.series for arr in (s.ys, s.lo or [], s.hi or []) for v in arr
              if v is not None]
    y0, y1 = (min([*values, 0.0]), max([*values, 0.0])) if values else (0.0, 1.0)
    pad = (y1 - y0) * 0.06 or 1.0
    ticks = nice_ticks(*(c.y_range or (y0 - pad, y1 + pad)))
    y0, y1 = ticks[0], ticks[-1]
    x0, x1 = c.xs[0], c.xs[-1]
    pw, ph = W - ML - MR, H - MT - MB

    def px(x):
        return ML + (x - x0) / (x1 - x0) * pw

    def py(y):
        return MT + (y1 - y) / (y1 - y0) * ph

    out = [f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="{html.escape(c.title)}" '
           f'class="chart" data-chart="{c.cid}">']
    if c.region:
        a, b, label = c.region
        out.append(f'<rect class="region" x="{px(a):.1f}" y="{MT}" width="{px(b) - px(a):.1f}" '
                   f'height="{ph}"><title>{html.escape(label)}</title></rect>')
    for t in ticks:
        out.append(f'<line class="grid" x1="{ML}" x2="{ML + pw}" y1="{py(t):.1f}" '
                   f'y2="{py(t):.1f}"/>')
        out.append(f'<text class="tick" x="{ML - 8}" y="{py(t) + 4:.1f}" text-anchor="end">'
                   f'{html.escape(fmt(c.y_fmt, t))}</text>')
    for t in nice_ticks(x0, x1, 10):
        if t <= x1 + 1e-9:
            out.append(f'<text class="tick" x="{px(t):.1f}" y="{MT + ph + 18}" '
                       f'text-anchor="middle">{t:g}</text>')
    out.append(f'<text class="axis" x="{ML + pw / 2}" y="{H - 6}" text-anchor="middle">'
               f'{html.escape(c.x_label)}</text>')
    if c.zero_line and y0 < 0 < y1:
        out.append(f'<line class="zero" x1="{ML}" x2="{ML + pw}" y1="{py(0):.1f}" '
                   f'y2="{py(0):.1f}"/>')
    for s in c.series:
        if s.lo and s.hi:
            top = " ".join(f"{px(x):.1f},{py(v):.1f}" for x, v in zip(c.xs, s.hi, strict=True))
            bot = " ".join(f"{px(x):.1f},{py(v):.1f}"
                           for x, v in reversed(list(zip(c.xs, s.lo, strict=True))))
            out.append(f'<polygon class="band s{s.slot}" points="{top} {bot}"/>')
    for x, label in c.markers:
        out.append(f'<line class="marker" x1="{px(x):.1f}" x2="{px(x):.1f}" y1="{MT}" '
                   f'y2="{MT + ph}"/><text class="mlabel" x="{px(x) + 4:.1f}" y="{MT + 12}">'
                   f'{html.escape(label)}</text>')
    ends = []
    for s in c.series:
        pts = [(px(x), py(v)) for x, v in zip(c.xs, s.ys, strict=True) if v is not None]
        if not pts:
            continue
        d = " ".join(f"{'M' if i == 0 else 'L'}{x:.1f},{y:.1f}" for i, (x, y) in enumerate(pts))
        dash = ' stroke-dasharray="6 4"' if s.dashed else ""
        out.append(f'<path class="line s{s.slot}" d="{d}"{dash}/>')
        ends.append([pts[-1][1], s])
    ends.sort(key=lambda e: e[0])
    if any(b[0] - a[0] < 14 for a, b in itertools.pairwise(ends)):
        ends = []                                     # ends too close to name: the legend does
    for y, s in ends:
        out.append(f'<text class="end" x="{ML + pw + 8}" y="{y + 4:.1f}">'
                   f'{html.escape(s.name)}</text>')
    out.append(f'<line class="guide" x1="0" x2="0" y1="{MT}" y2="{MT + ph}" visibility="hidden"/>')
    out.append(f'<rect class="hit" x="{ML}" y="{MT}" width="{pw}" height="{ph}"/>')
    out.append("</svg>")
    legend = "".join(f'<span class="key"><i class="sw s{s.slot}{" dash" if s.dashed else ""}">'
                     f'</i>{html.escape(s.name)}</span>' for s in c.series) \
        if len(c.series) > 1 else ""
    data = json.dumps({"px": [round(px(x), 1) for x in c.xs], "tips": c.tips})
    head = "".join(f"<th>{html.escape(s.name)}</th>" for s in c.series)
    rows = "".join(f"<tr><td>{x:g}</td>" + "".join(
        f"<td>{html.escape(fmt(c.y_fmt, s.ys[i]))}</td>" for s in c.series) + "</tr>"
        for i, x in enumerate(c.xs))
    return (f'<figure id="{c.cid}"><figcaption><b>{html.escape(c.title)}</b>'
            f'<span>{html.escape(c.subtitle)}</span></figcaption>'
            f'<div class="legend">{legend}</div><div class="plot">{"".join(out)}'
            f'<div class="tip" hidden></div></div>'
            f'<script type="application/json" class="tipdata">{data}</script>'
            f'<details><summary>Table</summary><table><tr><th>{html.escape(c.x_label)}</th>'
            f'{head}</tr>{rows}</table></details></figure>')


# ---------------------------------------------------------------------------------------------
# Sections


def latest(db: sqlite3.Connection, table: str) -> sqlite3.Row | None:
    try:
        return db.execute(f"SELECT * FROM {table} ORDER BY id DESC LIMIT 1").fetchone()
    except sqlite3.OperationalError:
        return None


def verdict_text(verdict: str) -> str:
    """Returns the stored verdict without its leading supported / not supported."""
    for prefix in ("supported: ", "not supported: "):
        if verdict.startswith(prefix):
            return verdict[len(prefix):]
    return verdict


def money(v: float | None) -> str:
    return fmt("${:,.2f}", v)


def search_charts(run: sqlite3.Row, day: list[search.AgeRow]) -> tuple[str, str]:
    """Returns the V(a) chart and the difference-from-current chart."""
    rows = [search.AgeRow(**r) for r in json.loads(run["curve"])]
    xs = [r.age for r in rows]
    cur, star = run["current_age"], run["a_star"]
    day_by_age = {r.age: r for r in day}
    markers = [(cur, f"current {cur:.2f} s")]
    if star is not None and abs(star - cur) > 1e-9:
        markers.append((star, f"a* {star:.2f} s"))
    region = json.loads(run["region"] or "null")
    tips = []
    for r in rows:
        d = day_by_age.get(r.age)
        tips.append(f"<b>{r.age:.2f} s</b><br>7 days {money(r.v)}/day "
                    f"(90%: {money(r.v_lo)} to {money(r.v_hi)})<br>"
                    f"{r.trades:.0f} trades, {r.one_sided:.0f} one-sided"
                    + (f"<br>last 24 h {money(d.v)}/day" if d else ""))
    series = [Series("7 days", [r.v for r in rows], 1, [r.v_lo for r in rows],
                     [r.v_hi for r in rows])]
    if day:
        series.append(Series("last 24 h", [day_by_age[a].v if a in day_by_age else None
                                           for a in xs], 2, dashed=True))
    v_chart = Chart("v", "Profit by entry age",
                    "Replayed $ per recorded day; band is the 90% range from resampling whole "
                    "15-minute windows. Shaded: a*'s smoothing region (chosen on training days).",
                    xs, series, markers=markers,
                    region=(region[0], region[1], "a* smoothing region") if region else None,
                    tips=tips)
    base = next((r.v for r in rows if abs(r.age - cur) < 1e-9), 0.0)
    d_tips = [f"<b>{r.age:.2f} s</b><br>{money(r.v - base)}/day vs {cur:.2f} s<br>"
              f"90%: {money(r.d_lo)} to {money(r.d_hi)}" for r in rows]
    d_chart = Chart("diff", f"Difference from the current age ({cur:.2f} s)",
                    "Above zero across the whole band means that age beat the current one in "
                    "almost every resample.", xs,
                    [Series("vs current", [r.v - base for r in rows], 1,
                            [r.d_lo for r in rows], [r.d_hi for r in rows])],
                    markers=markers, zero_line=True, tips=d_tips)
    return render(v_chart), render(d_chart)


def survival_chart(run: sqlite3.Row) -> str:
    """Returns the share of episodes still open by age, with 95% bands."""
    curves = json.loads(run["curves"])
    step = run["step"]
    n = round(SURVIVAL_T_MAX / step) + 1
    xs = [round(i * step, 4) for i in range(n)]
    series, fitted = [], {}
    for slot, (key, name) in enumerate(SURVIVAL_SERIES, start=1):
        if key not in curves:
            continue
        c = km.from_counts(curves[key]["step"], curves[key]["at_risk"],
                           curves[key]["terminated"], curves[key]["censored"], n)
        ys = [c.s[i] for i in range(n)]
        se = [c.s[i] * math.sqrt(c.greenwood[i]) for i in range(n)]
        series.append(Series(f"{name} ({c.n:,})", ys, slot,
                             [max(0.0, y - 1.96 * e) for y, e in zip(ys, se, strict=True)],
                             [min(1.0, y + 1.96 * e) for y, e in zip(ys, se, strict=True)]))
        fitted[name] = ys
    tips = [f"<b>{x:.2f} s</b><br>" + "<br>".join(f"{k}: {v[i]:.1%} still open"
                                                 for k, v in fitted.items())
            for i, x in enumerate(xs)]
    return render(Chart("survival", "How long opportunities last",
                        "Share of 15-minute episodes still open at each age (Kaplan-Meier, 95% "
                        f"band), {run['window_since'][:10]} to {run['window_until'][:10]}.",
                        xs, series, y_fmt="{:.0%}", y_label="share still open", tips=tips,
                        y_range=(0.0, 1.0)))


def stress_table(run: sqlite3.Row) -> str:
    data = json.loads(run["results"])
    ages = json.loads(run["ages"])
    parts = []
    for label, age in ages.items():
        rows = data["table"].get(label, {})
        body = "".join(
            f"<tr><td>{html.escape(name)}</td>" + (
                f"<td colspan=5>{html.escape(r['error'])}</td>" if "error" in r else
                f"<td>{money(r['per_day'])}</td><td>{r['trades']:.0f}</td>"
                f"<td>{r['one_sided']:.0f}</td><td>{money(r['worst_trade'])}</td>"
                f"<td>{r.get('feed_behind', 0):.0f}</td>") + "</tr>"
            for name, r in rows.items())
        x = data["extras"].get(label, {})
        be = x.get("breakeven_pm_ms")
        parts.append(
            f"<h3>{html.escape(label)}: entry at {html.escape(entry_text(age))}</h3>"
            "<table class='num'><tr>"
            "<th>scenario</th><th>$/day</th><th>trades</th><th>one-sided</th>"
            "<th>worst trade</th><th>held by feed gate</th></tr>"
            f"{body}</table><p class='note'>Worst day {x.get('worst_day')} "
            f"{money(x.get('worst_day_net'))}, worst hour {x.get('worst_hour')} "
            f"{money(x.get('worst_hour_net'))}. Peak capital {money(x.get('peak_capital'))}. "
            f"Still profitable up to a PM round trip of {be if be else 'none'} ms.</p>")
    return "".join(parts)


@dataclass
class CheckSummary:
    """The paper-trade check and both traders' paper against replayed results."""

    agreement: float | None
    compared: int
    traders: list[tuple[str, int, float, float]]   # name, trades, paper $, replay $
    mismatches: list[str]


def check_summary(db: sqlite3.Connection, episodes, since: str, until: str) -> CheckSummary:
    result = paper_check(db, episodes, since, until)
    traders = []
    for table, name in (("paper_trades", "main"), ("paper_trades_shadow", "shadow")):
        rows = [r for r in result.compared if r.table == table]
        if rows:
            traders.append((name, len(rows), sum(r.paper_net for r in rows),
                            sum(r.replay_net or 0.0 for r in rows)))
    mism = [f"{r.table} #{r.trade_id}: paper {r.paper}, replay {r.replay}"
            for r in result.compared if r.paper != r.replay]
    return CheckSummary(result.agreement, len(result.compared), traders, mism)


def health(db: sqlite3.Connection, episodes, since: str) -> list[tuple[str, str]]:
    """Returns (item, value) lines on the data behind the report."""
    out = []
    pull = latest(db, "research_pulls")
    if pull:
        out.append(("last pull", f"{pull['status']} at {pull['started_at'][:16]} UTC, "
                                 f"{(pull['bytes'] or 0) / 1e6:.1f} MB"))
        failed = db.execute("SELECT COUNT(*) FROM research_pulls WHERE status = 'failed' AND "
                            "started_at >= ?", (since,)).fetchone()[0]
        out.append(("failed pulls in window", str(failed)))
    for t in HEALTH_TABLES:
        try:
            total = db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        except sqlite3.OperationalError:
            continue
        out.append((f"rows: {t}", f"{total:,}"))
    out.append(("recorded episodes in window", f"{len(episodes):,}"))
    sampling = session_sampling(db)
    if sampling:
        last = db.execute("SELECT session_uid FROM collector_sessions ORDER BY id DESC "
                          "LIMIT 1").fetchone()[0]
        keep, share = sampling.get(last, (None, None))
        out.append(("short-episode sample", f"{share:.0%} of episodes under {keep:g} s kept"))
    gate = feedgate.build(episodes, feedgate.GateLimits.from_settings())
    for venue, name in (("pm", "PM"), ("kalshi", "Kalshi")):
        f = gate.feeds.get(venue)
        if f and f.lags:
            out.append((f"{name} feed lag (new messages)",
                        f"median {quantile(f.lags, 0.5) * 1000:.0f} ms, p90 "
                        f"{quantile(f.lags, 0.9) * 1000:.0f} ms, p99 "
                        f"{quantile(f.lags, 0.99) * 1000:.0f} ms; "
                        f"{len(f.breach_times):,} breaches"))
    return out


# ---------------------------------------------------------------------------------------------
# Page


CSS = """
.viz-root{color-scheme:light;--surface-1:#fff;--surface-2:#f6f6f6;--text-primary:#191919;
--text-secondary:#666;--grid:#e6e6e6;--rule:#bdbdbd;--s1:#257de0;--s2:#f47230;--s3:#00b894;
--region:#f0f0f0;--good:#0b7a26;--bad:#c62828}
@media (prefers-color-scheme:dark){:root:where(:not([data-theme="light"])) .viz-root{
color-scheme:dark;--surface-1:#191919;--surface-2:#222;--text-primary:#efefef;
--text-secondary:#9c9c9c;--grid:#2e2e2e;--rule:#555;--s1:#338ced;--s2:#e76624;--s3:#00a888;
--region:#262626;--good:#4cc067;--bad:#ef6b6b}}
body{margin:0;background:var(--surface-1);color:var(--text-primary);
font:15px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}
main{max-width:860px;margin:0 auto;padding:24px 16px 64px}
h1{font-size:22px;margin:0 0 4px}h2{font-size:18px;margin:36px 0 8px}h3{font-size:15px;
margin:20px 0 6px}
.sub,.note,figcaption span{color:var(--text-secondary)}figcaption span{display:block;font-size:13px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;margin:16px 0}
.tile{background:var(--surface-2);border-radius:8px;padding:12px}
.tile b{display:block;font-size:22px;font-variant-numeric:tabular-nums}
.tile span{color:var(--text-secondary);font-size:13px}
.verdict{padding:10px 12px;border-radius:8px;background:var(--surface-2)}
.verdict b.ok{color:var(--good)}.verdict b.no{color:var(--bad)}
figure{margin:20px 0}.plot{position:relative}.chart{width:100%;height:auto;display:block}
.grid{stroke:var(--grid)}.zero{stroke:var(--rule);stroke-width:1.5}
.tick,.axis,.end,.mlabel{fill:var(--text-secondary);font-size:12px}.end{fill:var(--text-primary)}
.line{fill:none;stroke-width:2}.band{stroke:none;opacity:.16}
.s1{stroke:var(--s1);fill:var(--s1)}.s2{stroke:var(--s2);fill:var(--s2)}.s3{stroke:var(--s3);
fill:var(--s3)}
.line.s1,.line.s2,.line.s3{fill:none}
.region{fill:var(--region)}.marker{stroke:var(--text-secondary);stroke-dasharray:2 3}
.guide{stroke:var(--text-secondary)}.hit{fill:transparent}
.tip{position:absolute;top:8px;pointer-events:none;background:var(--surface-1);
border:1px solid var(--rule);
border-radius:6px;padding:6px 8px;font-size:12px;white-space:nowrap;
box-shadow:0 2px 8px rgba(0,0,0,.15)}
.legend{display:flex;gap:16px;font-size:13px;margin:4px 0}.key{display:inline-flex;
align-items:center;gap:6px}
.sw{display:inline-block;width:16px;height:0;border-top:2px solid}.sw.s1{border-color:var(--s1)}
.sw.s2{border-color:var(--s2)}.sw.s3{border-color:var(--s3)}.sw.dash{border-top-style:dashed}
table{border-collapse:collapse;font-size:13px;width:100%}th,td{text-align:left;padding:4px 8px;
border-bottom:1px solid var(--grid)}
table.num td+td,table.num th+th{text-align:right;font-variant-numeric:tabular-nums}
details{margin-top:6px;font-size:13px}details table{margin-top:6px}
"""

JS = """
document.querySelectorAll('figure').forEach(fig=>{
 const svg=fig.querySelector('svg.chart'),data=fig.querySelector('.tipdata');if(!svg||!data)return;
 const d=JSON.parse(data.textContent),tip=fig.querySelector('.tip');
 const guide=svg.querySelector('.guide');
 const hit=svg.querySelector('.hit'),vb=svg.viewBox.baseVal;
 hit.addEventListener('pointermove',e=>{
  const r=svg.getBoundingClientRect(),x=(e.clientX-r.left)*vb.width/r.width;let i=0,best=1e9;
  d.px.forEach((p,j)=>{if(Math.abs(p-x)<best){best=Math.abs(p-x);i=j}});
  guide.setAttribute('x1',d.px[i]);guide.setAttribute('x2',d.px[i]);
guide.setAttribute('visibility','visible');
  tip.innerHTML=d.tips[i]||'';tip.hidden=false;const left=d.px[i]*r.width/vb.width;
  tip.style.left=(left>r.width/2?left-tip.offsetWidth-12:left+12)+'px';});
 hit.addEventListener('pointerleave',()=>{tip.hidden=true;
guide.setAttribute('visibility','hidden')});
});
"""


@dataclass
class Report:
    """A written report and its phone headline."""

    path: Path
    title: str
    lines: list[str]


def headline(run: sqlite3.Row | None, stress_run: sqlite3.Row | None,
             check: CheckSummary | None) -> list[str]:
    """Returns the notification body: a*, current, verdict, worst stress, check."""
    lines = []
    if run is not None:
        rows = {r["age"]: r for r in json.loads(run["curve"])}
        cur, star = run["current_age"], run["a_star"]
        cv = rows.get(cur, {}).get("v")
        lines.append(f"current {cur:.2f} s: {money(cv)}/day")
        if star is not None and abs(star - cur) > 1e-9:
            sv = rows.get(star, {}).get("v")
            lines.append(f"a* {star:.2f} s: {money(sv)}/day, "
                         f"{'SUPPORTED' if run['supported'] else 'not supported'} on test days")
        elif star is not None:
            lines.append("a* is the current age")
    if stress_run is not None:
        table = json.loads(stress_run["results"])["table"].get("current", {})
        worst = min(((n, r["per_day"]) for n, r in table.items()
                     if "error" not in r and n != "feed gate off"),
                    key=lambda x: x[1], default=None)
        if worst:
            lines.append(f"worst stress: {worst[0]} {money(worst[1])}/day")
    if check is not None and check.agreement is not None:
        lines.append(f"paper check {check.agreement:.0%} of {check.compared} trades")
    return lines


def build(db: sqlite3.Connection, out_dir: Path, now: datetime | None = None,
          days: float = 7.0) -> Report:
    """Writes the report for the window ending now and returns it."""
    db.row_factory = sqlite3.Row
    now = now or datetime.now(UTC)
    until = now.isoformat(timespec="milliseconds")
    since = (now - timedelta(days=days)).isoformat(timespec="milliseconds")
    run, surv, stress_run = (latest(db, "search_runs"), latest(db, "survival_runs"),
                             latest(db, "stress_runs"))
    db.row_factory = None
    day: list[search.AgeRow] = []
    if run is not None:
        day = search.search(db, (now - timedelta(days=1)).isoformat(timespec="milliseconds"),
                            until, search.SearchConfig(bootstrap=300),
                            current=run["current_age"]).full
    episodes = load_episodes(db, since, until)
    check = check_summary(db, episodes, since, until)
    db.row_factory = sqlite3.Row
    title = f"research {now.astimezone():%b %-d}"
    lines = headline(run, stress_run, check)
    body = [f"<h1>Research report, {now.astimezone():%A %B %-d, %Y}</h1>"
            f"<p class='sub'>Window {since[:16]} to {until[:16]} UTC. Money is per recorded day "
            "(hours the recorder was on), leaving out trades entered under 3 minutes before "
            "close.</p>"]
    if run is not None:
        rows = {r["age"]: r for r in json.loads(run["curve"])}
        cur, star = run["current_age"], run["a_star"]
        tiles = [(money(rows.get(cur, {}).get("v")) + "/day", f"current entry {cur:.2f} s")]
        if star is not None:
            tiles.append((money(rows.get(star, {}).get("v")) + "/day",
                          f"a* {star:.2f} s (training days)"))
        if day:
            dv = next((r.v for r in day if abs(r.age - cur) < 1e-9), None)
            tiles.append((money(dv) + "/day", "current, last 24 h"))
        tiles.append((f"{run['hours']:.0f} h", "recorded in the window"))
        body.append("<div class='tiles'>" + "".join(
            f"<div class='tile'><b>{html.escape(v)}</b><span>{html.escape(k)}</span></div>"
            for v, k in tiles) + "</div>")
        cls = "ok" if run["supported"] else "no"
        overlap = run["test_overlap_h"] or 0
        body.append(f"<p class='verdict'><b class='{cls}'>"
                    f"{'Supported' if run['supported'] else 'Not supported'}</b>: "
                    f"{html.escape(verdict_text(run['verdict']))}"
                    + (f" ({overlap:.1f} h of the test window were tested before.)"
                       if overlap else "") + "</p>")
        v_svg, d_svg = search_charts(run, day)
        body += ["<h2>Entry age</h2>", v_svg, d_svg]
    if surv is not None:
        body += ["<h2>Survival</h2>", survival_chart(surv)]
    if stress_run is not None:
        body += ["<h2>Stress tests</h2>", stress_table(stress_run)]
    body.append("<h2>Replay against paper trades</h2>")
    if check.compared:
        body.append(f"<p>The replay, timed like each paper trade, agreed on "
                    f"{check.agreement:.0%} of {check.compared} trades.</p>"
                    "<table class='num'><tr><th>trader</th><th>trades</th><th>paper $</th>"
                    "<th>replay $</th></tr>" + "".join(
                        f"<tr><td>{n}</td><td>{k}</td><td>{money(p)}</td><td>{money(r)}</td></tr>"
                        for n, k, p, r in check.traders) + "</table>")
        if check.mismatches:
            body.append("<details><summary>Disagreements</summary><ul>" + "".join(
                f"<li>{html.escape(m)}</li>" for m in check.mismatches) + "</ul></details>")
    else:
        body.append("<p>No paper trades with a recorded episode in the window.</p>")
    body.append("<h2>Data health</h2><table>" + "".join(
        f"<tr><td>{html.escape(k)}</td><td>{html.escape(v)}</td></tr>"
        for k, v in health(db, episodes, since)) + "</table>")
    db.row_factory = None
    page = (f"<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>"
            f"<meta name='viewport' content='width=device-width,initial-scale=1'>"
            f"<title>{html.escape(title)}</title><style>{CSS}</style></head>"
            f"<body class='viz-root'><main>{''.join(body)}</main><script>{JS}</script>"
            "</body></html>")
    path = out_dir / f"{now.astimezone():%Y-%m-%d}" / "index.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(page)
    return Report(path, title, lines)
