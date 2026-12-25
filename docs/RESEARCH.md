# Research box (design)

The Mac mini pulls the server's recorded data every night and keeps all of it. It replays recorded
15-minute episodes under different entry strategies, fits survival curves, searches entry thresholds,
stress-tests current profitability and, later, trains a model that scores entries. It never trades and
never runs the monitor. The server stays the only machine that trades, collects and probes latency.

This builds the research half of [SURVIVAL.md](SURVIVAL.md) (step 4, "research runs") and replaces its
`survival/research.py` plan: research runs on the mini, against a local copy, and never inside the
monitor.

Nothing here changes a trading setting automatically. Reports recommend; you decide.

## 1. Status and decisions

| Date (UTC) | Decision |
|---|---|
| 2026-12-16 | Mini stopped as a trading host (too slow: PM feed lag p95 150-310 ms). |
| 2026-12-18 | Mac-era data deleted from the server and the mini. Server tape from 2026-12-17 10:06 UTC on is the only replay-grade data. A backup from just before the purge is on the server: `data/backups/pre-mac-purge-20261218T020951Z.db.gz`. |
| 2026-12-18 | Mini becomes the research box. It keeps everything it pulls. |
| 2026-12-19 | Step 1 (`research-pull`) built; the launchd job `com.moneymaker.research` runs `research-nightly` at 07:00 Pacific on the mini. |
| 2026-12-19 | Step 2 (`replay-engine`) built: `moneymaker replay`. Paper check on the first 7-day window: 95 of 96 paper trades agree, replayed net $41.97 against paper's $41.90. |
| 2026-12-20 | Step 5 (`recorder-counters`) built, not deployed: running book-message counts on `pair_ticks`, the `pair_marks` / `mark_pairs` tables (migration 8), `SURVIVAL_MARK_MS`. Needs a server deploy and a `survival-bench` run after a day. |
| 2026-12-19 | Step 4 (`research-report`) built on top of step 3 (not yet merged): `research-report [--notify]`, last step of `research-nightly`. Pages: summary tiles, verdict, `V(a)` with 90% band and the last 24 h, difference from current, survival by opener, stress tables, replay vs paper for both traders, data health. With the feed gate, `V(a)` is $0 past about 0.46 s: entries that late almost all fell while the PM feed was behind. |
| 2026-12-19 | Step 3 (`research-search`) built: `research-survival`, `research-search`, `research-stress`, all run by `research-nightly` (about 15 s). Then adjusted to the lag-cooldown gate (feed gate in the replay, fill lag from gate-open new messages). Result with both: 0.15 s makes $10.68/day (22 trades); ages 0.01-0.08 s look $2-24/day better over the week, but a* = 0.04 s chosen on the oldest 70% is **not supported** on the newest 30% (-$3.34 to +$5.04/day). At 0.15 s the gate holds 91 episodes and costs about $1.60/day in replay (an upper bound); PM lag p99 now costs 41% instead of all of it, and nothing else over 15%. |
| 2026-12-19 03:03 | Server `SURVIVAL_SHORT_SAMPLE` 0.10 -> 0.30 (episodes shorter than `SURVIVAL_KEEP_MIN_S` = 0.10 s). Old `.env` saved as `/home/moneymaker/env.bak-20261218`. |
| 2026-12-21 19:25 | Server `PM_FEE_THETA` 0.095 (market `feeCoefficient`) -> 0.0695, the rate real API fills were charged (docs/LIVE.md). Paper edges and $/day step up slightly from here; compare across this time with care. `AUTO_TRADING=dry-run` from the same restart; paper and shadow unchanged. Old `.env`: `/home/moneymaker/env.bak-20261221-dryrun`. |
| 2026-12-24 | Market speed as model features (`moneymaker/speed.py`), not a rule. From the 250 ms `pair_marks` (the tape only holds ~50 ms before an entry): `k_vol_2s`, `k_vol_5s`, `pm_vol_2s`, `pm_vol_5s` (realized volatility of each venue's YES mid), `k_adverse_1s`, `pm_adverse_1s` (how far the side about to be bought rose in 1 s), `gap_move_2s` (how far the venues moved apart). Dec 21-24, live rule, new-server latency jitter, 20 seeds: none predicts the next 200 ms Kalshi move (Spearman 0.16 on Dec 21-23, -0.05 on Dec 23-24); fills in the fastest fifth by `pm_vol_2s` or `k_vol_5s` made about -$0.01 each in both halves against +$0.26 for the rest (one-sided AUC ~0.6). No rule applied only when fast (wait until calm, a 3 or 6 c edge, wait 0.15 or 0.5 s) beat the live rule's $4.28/day by more than seed noise (+/- $0.2), nor cut one-sided trades. Thin: 92 filled episodes, 13 one-sided. The metrics are now `DecisionState` columns (so in `replay_results`) and in every live trade's `detail.speed`. |
| - | Output: an HTML report with charts on the mini, plus a headline on the mini's own ntfy topic. |
| - | Distance from strike and volatility start as stand-ins computed from the books; a spot price feed comes only if they turn out to predict anything (section 4.3). |
| - | ML comes after a lookup policy and a few weeks of data; it is advisory until you decide otherwise. |

Findings that shaped the design (2026-12-17 server tape, 15.6 h, 488 recorded episodes):

- 97.5% of episodes end before 0.15 s and 92% before 0.10 s. Crosses opened by a PM update survive
  about 7x longer than crosses opened by Kalshi (S(0.15) 0.13 vs 0.019).
- Replay, with the PM fill corrected for feed lag, at probed latency (PM 70 / Kalshi 15 ms): $/day
  peaks at an entry age of 0.02-0.05 s (about $20-24/day against $8/day at the current 0.15 s; at
  0.02 s the 90% range of the gain is +$5.6 to +$14.7). 9-19 trades per age, so this is thin.
- Delaying the hedge leg, the Kalshi limit and its retry allowance made no difference. The PM `edge`
  limit beats `planned`. Each 15-minute window's profit sits 3-15 minutes before close.
- The replay matched 23 of 25 real paper trades on outcome, and planned edges matched to the cent.

## 2. Data flow

```
server (Ashburn)                         mini (research box)
matches.db  --(nightly, over ssh)-->  data/research.db   (append-only copy, everything kept)
                                           |
                                           +-> features  (data/research.db: feature_rows)
                                           +-> replays, survival fits, threshold search, stress tests
                                           +-> data/reports/YYYY-MM-DD/index.html + chart PNGs
                                           +-> ntfy headline (+ main chart image)
```

### 2.1 Pull (`moneymaker research-pull`)

- No server deploy is needed. Over `ssh ashburn` the mini sends `research/export_script.py` (standard
  library only) to the server's `python3`, run as `moneymaker`. It opens `matches.db` read-only and
  copies every pulled table's new rows into a scratch database inside **one read transaction**, so all
  tables come from the same moment. The scratch file is streamed back gzipped over the same ssh
  connection and deleted on the server; the mini merges it in one transaction.
- The cursor is the mini's own highest `id` per table (and newest `updated_at` for the updated
  tables), so there is no cursor state to lose or get out of step.
- **Append tables** (merged by `id` with `INSERT OR IGNORE`): `pair_ticks`, `episode_recordings`,
  `opportunities`, `episode_paths`, `pair_snapshots`, `collector_sessions`, `collector_session_ends`,
  `paper_trades`, `paper_trades_shadow`, `latency_probes`, `monitor_heartbeats`, `survival_fits`,
  `survival_predictions`.
  Autoincrement ids are handed out under SQLite's single write lock, so commit order is id order and
  a cursor never skips a row that commits later.
- **Upsert tables** (rows change after insert): `matches` (key `kalshi_id, pm_id`) and `markets` (key
  `venue, market_id`), pulled where `updated_at` is at or past the mini's newest; `paper_settlements`
  (key `trade_id`, no timestamp to follow, a few hundred rows) is pulled whole every time.
- Not pulled: `embeddings`, `classifications`, `observations`, `trades` (live, empty), `episode_ticks`
  (empty since the per-pair tape).
- **Check after each pull:** in the same snapshot the server reports, per append table, its row count
  and lowest and highest id. The mini must hold exactly that many rows in that id range, and no id above
  the server's highest (ids going backwards means the server's database was replaced, and new rows would
  be skipped). Rows the server pruned stay on the mini below the range, so the check survives pruning.
  Any mismatch fails the run. `research-pull --check` runs only the check, counting the server's rows up
  to the ids the mini holds. Every run is logged in `research_pulls`; the second failed run in a row
  sends an urgent ntfy.
- Tables and indexes are created from the server's schema on first sight. A column the server added is
  added on the mini before merging.
- **Server pruning (not built yet; off by default when it is):** `RESEARCH_PRUNE_SERVER_DAYS` (0 = off). When set, after a
  verified pull the mini asks the server to delete `pair_ticks` rows that are both older than that many
  days and at or below the verified cursor. Batches of 5,000, as in the 2026-12-18 purge.
- Needs: `~/.ssh/moneymaker-ashburn` with no passphrase (true today), and the mini's home IP allowed by
  the server's firewall group. If the home IP changes, the pull fails and alerts.

Measured: the first pull (2026-12-19, about 2 days of server data after the purge) was 48 MB
compressed, took 28 s and made an 870 MB `research.db`; most of it is `markets` (470k rows, pulled once,
then only changes) and `pair_ticks`. Expected growth about 170 MB/day of tape at the 30% sample. The
mini has about 410 GB free.

### 2.2 Sampling weights

Episodes shorter than `keep_min_s` are kept only when a hash of their uid falls in `short_sample`
(`survival/recorder.py: sampled`). Each kept short episode carries the weight `1 / short_sample` of its
session (read from `collector_sessions.config`); everything else weighs 1. Every count, sum and fit
uses these weights. Skipped episodes still have their `episode_recordings` rows (duration and end
reason), so survival curves use all episodes unweighted, and replay uses only taped ones, weighted.

## 3. Replay engine

### 3.1 Timing model

Times are server receive times (`received_at`). Entering at the first taped state at or after age `a`
(decision time `td`):

| Step | Ack / next send | Book it fills against |
|---|---|---|
| PM IOC | `td + L_pm` | tape at `td + L_pm/2 + lag_pm` |
| Kalshi IOC (each attempt) | previous + `L_k` | tape at send + `L_k/2 + lag_k` |
| PM unwind | previous + `L_pm` | tape at send + `L_pm/2 + lag_pm` |

`L_*` are order round trips. `lag_*` is the feed lag: how far our view of a book trails the exchange,
measured on the tape as `received_at - exchange_at` of each newly stamped message (a state that repeats
a venue's last stamp because the other venue moved is not counted: its difference is how long the venue
was quiet). Over Dec 17-19: PM median 33 ms, p90 104 ms, p99 1.2 s; Kalshi 7 ms; the monitor's own
heartbeat median is 44 ms. (Until 2026-12-19 every state was counted, which gave PM 85 ms and made early
entries look worse.) The paper trader fills at the ack time against the live view, which flatters early
entries. The replay's `--fill-model paper` reproduces that for the paper-trade check;
`lagged` uses the table above.

`exchange` (the default since 2026-12-22, and what the nightly search and stress use) fills the PM IOC
against PM's book as it stood on PM's own clock when the order arrived (`td + L_pm/2`): the latest
taped state whose `pm_exchange_at` is at or before then, however late it was received
(`Tape.pm_at_exchange`, looking up to 2 s ahead). PM's feed falls ~400 ms behind in sharp moves, so a
book PM had already repriced looks fillable under `lagged`; on the 14 live orders of 2026-12-22 with a
tape, `exchange` called fill/no-fill right on 9 and `lagged` on 7, and over Dec 15-22 it cut replay
profit from $12.14 to $8.24 a day. It still cannot see races lost to other traders in the same few ms,
so it remains optimistic. Kalshi legs fill as `lagged`.

**PM fill delay** (`research/calibrate.py`, `moneymaker research-calibrate`, first step of
`research-nightly` after the pull). Live PM legs fill far less than `exchange` predicts: of the 196 live
attempts of Dec 22-24 with a tape, 9 filled, and `exchange` at each attempt's own send-to-book time
predicted 56. Faster traders take a stale quote inside PM's ~100 ms feed batches before our order
reaches it. The fix is one number: the order meets PM's book `pm_fill_delay` after it arrived. The
calibration replays every live buy with a book time and a tape at 0-200 ms in 10 ms steps, counting
mid-window and last-3-minute entries apart, and keeps the smallest delay whose predicted fills live
cannot reject in either (within 1.645 Poisson standard deviations). The live `trades` table is pulled for
this. Dec 22-24: **70 ms**, predicting 5 mid-window fills (live 2) and 9 late (live 7), against 33 and 23
at 0 ms. Past ~70 ms the curve is flat. It fixes the totals, not which attempts fill: the 2 mid-window
live fills are not among the predicted ones at any delay. `replay`, `research-search` and
`research-stress` use the newest calibration by default (`--pm-fill-delay calibrated`, or a number of
ms; 0 when none is stored), and their summaries print it. Paper's PM clock check takes the same delay
from `PAPER_PM_FILL_DELAY_MS` (default 0, set by hand).

**The 1 c wait** (`PAPER_WAIT_MIN_EDGE`, live since 2026-12-24 20:53 UTC). `FixedAge` and
`AgeSchedule` take `min_cents`: past its age an episode enters at the first state whose net edge is
at least that (1 c, the executor's minimum), however late in the episode, as the live trader does;
such a rule looks until the episode ends instead of stopping at `--max-age`. `current_entry` reads
`paper_wait_min_edge` from the newest session, so `research-search` replays every age with the
current rule's wait (`--wait-cents N` overrides, 0 turns it off) and `research-stress` gives a* or
`--age` the same wait, so the two differ only in age; their summaries say so. `replay --wait-cents 1`
replays one rule with it. Dec 17-24 (70 ms PM fill delay, 10 contracts), 0.04 s / 0.15 s in the last
2 min: without the wait 6,399 entries (most refused as under 1 c) and $7.20/day outside the last 3
min; with it 2,645 entries, $7.50/day, one-sided trades 4 -> 1 and unwind loss $1.97 -> $0.07. In
stress it was ahead in every scenario (p99 latency $3.51 vs $3.10, one-sided 6 vs 13; worst hour
-$0.51 vs -$1.90; profitable up to a 450 ms PM round trip vs 375 ms). The search with the wait keeps
0.04 s ($7.45/day): a* 0.07 s on the training days is not supported on the test days.

With 70 ms, Dec 17-24 at probe latency: the current rule (0.05 s, 0.15 s in the last 2 min) makes
$3.69/day instead of $11.33, `sched 0.02/0.15@120` drops from $21.56 to $3.09, fixed 0.02 s from
$56.30 to $0.17, and late-only entries lose. Best: 0.04 s waiting for a 1 c edge, 0.15 s in the last
2 min, $4.48/day (+$0.10 to +$1.51 over current, 90%).

`--max-pm-book-ms N` refuses entries while the PM book is older than N ms on PM's clock (outcome
`pm_stale`). Tested 2026-12-22 at 60-200 ms: every setting earned less than no gate (80 ms: $1.56 a day
against $8.24), because a quiet PM book looks as old as a late one and no-fills cost nothing, so the
live trader does not use it.

**Feed gate** (`research/feedgate.py`, on by default; `--no-feed-gate` turns it off). Live, the paper
trader refuses while a feed's newest message was read over its lag limit (PM 400, Kalshi 150 ms), and
for a cooldown after each breach (3 x the run's worst breach, 0.3-2 s; `monitor.FeedCooldown`). The
replay runs the taped messages through the same `FeedCooldown` and, like the live trader, skips the
states it holds and tries the next one; an episode with no entry because of it is `feed_behind`. The
fill lag quantiles are then taken over messages read while the gate was open (PM median 32 ms, p90 81,
p99 172), since a trade the gate lets through cannot meet the others. Limits of the rebuild: the tape
only covers recorded episodes, and silence cannot be seen, so it holds at most as often as live
(about 10% of the first 2 s of recorded episodes).

Latency comes from one of:
- `probe`: each trade draws from the `latency_probes.samples_ms` of the nearest probe run (the default);
- `fixed`: given numbers;
- `quantile`: a probe quantile (p50, p90 or p99), for stress tests.

The latency used is stored on every result.

### 3.2 Execution rules (same as `executor.py` and `paper.py`)

1. Price the decision state with the monitor's `price_pair` at half depth (detection minimum 0.2¢).
2. Size: `min(edge contracts, max_contracts)`, rounded down. Refuse when the planned edge is below
   `min_edge` per contract.
3. PM leg: IOC at the plan's price, or with `leg1_limit=edge` the highest PM price that still leaves
   `min_edge` after fees, plus an optional `leg1_extra`. It fills at most `depth_fraction` of each level.
4. Kalshi leg: sized to the PM fill. Attempt 0 is at break-even plus `hedge_extra`; up to `retries`
   more at break-even plus `retry_allow`.
5. Unwind: PM IOC at `bid - unwind_slip`, rounded down to the tick. Anything still open is marked at
   the PM bid then and flagged `stuck`.
6. Fees come from the pair snapshot's fee parameters (`pair_snapshots.fees`). Kalshi fees round up to
   $0.0001, PM fees are banker's-rounded to the cent.

Our orders never take liquidity off the tape (as in paper trading). Fills see only the 5 recorded
levels; a fill that needs more is flagged `depth_limited`.

### 3.3 Strategies

A strategy sees one decision state and returns either `skip` or an order plan (PM limit, Kalshi
limits, size). It is called at every taped state of an episode, in order, until it enters once; each
episode trades at most once.

```python
class Strategy(Protocol):
    name: str
    def decide(self, s: DecisionState) -> Entry | None: ...
```

`DecisionState` (`research/replay.py`) carries the feature columns of section 4.1 that exist so
far: volatility is missing until `pair_marks`, and update counts are the taped book changes in the last
100 ms (at most one per 10 ms), until the recorder counters arrive. Built-in strategies:

- `fixed_age(a)`: enter at the first state at or after age `a`; the paper trader's rule.
- `age_edge(a, min_cents)`: also require a minimum net edge.
- `lookup(table)`: the dynamic policy of section 6.
- `model(path, threshold)`: the ML score of section 7.

Every run gets a `replay_runs` row with the strategy, its parameters, the fill and latency models,
the data window, the code version and the dataset cutoff (`max(pair_ticks.id)`), and one
`replay_results` row per episode.

### 3.4 Check against real paper trades

Each run first replays every real paper trade in its window (main and shadow traders) at the trade's
own decision time, with `--fill-model paper`, its planned size (`planned`) and the round trips the
paper simulator drew for it (the `leg1` and `leg2_0` send and ack times in its journal `timings`). It
reports how many outcomes agree and how far nets differ. With at least 10 trades compared and below 85%
agreement the run is marked `check_failed` and its summary says so. Paper trades from times without
tape (recorder off) are counted as `no tape` and left out of the agreement.

## 4. Features and labels

### 4.1 Feature rows (`feature_rows`)

One row per taped episode per grid age (0.00-1.00 s, step 0.01 s) at which the episode is still alive
and recorded, plus the outcome of entering then. The decision state is the first taped state at or
after that age.

| Group | Columns |
|---|---|
| Keys | `episode_uid`, `age_s`, `session_uid`, `weight`, `kalshi_id`, `pm_id`, `close_at`, `block` (close time) |
| Edge | `net_cents` (per contract, half depth), `contracts` (available at >= min edge), `net_usd_at_10`, `direction`, `opener` (venue whose update opened the cross) |
| Depth | `k_top_size`, `pm_top_size`, `k_depth_5`, `pm_depth_5` (contracts within the edge's price range), `k_spread`, `pm_spread` |
| Freshness | `k_quote_age_ms`, `pm_quote_age_ms` (time since that book last changed), `k_feed_lag_ms`, `pm_feed_lag_ms` (received minus exchange time) |
| Activity | `k_updates_100ms`, `pm_updates_100ms` (new recorder counters, section 5; until then the number of taped states, marked `approx`) |
| Trajectory | `open_cents`, `peak_cents`, `cents_change_50ms`, `cents_change_100ms`, `ms_since_peak`, `states_since_open` |
| Market | `seconds_to_close`, `minutes_into_window`, `k_mid`, `pm_mid`, `strike_distance` (`abs(k_mid - 0.5)`, stand-in), `asset`, `hour_utc` |
| Speed | `k_vol_2s`, `k_vol_5s`, `pm_vol_2s`, `pm_vol_5s`, `k_adverse_1s`, `pm_adverse_1s`, `gap_move_2s` from the pair's `pair_marks` (`moneymaker/speed.py`; the same numbers live trades journal as `detail.speed`); None without marks (before 2026-12-21 07:03 UTC) |
| Execution | `lat_pm_ms`, `lat_k_ms`, `fill_lag_pm_ms` used for the label |

Only information available at decision time goes in a feature. Episode duration, end reason and
anything after `td` are labels or keys, never features. Episode uid is a key for grouping, not a
feature.

### 4.2 Replay result rows (`replay_results`)

One row per episode per replay run (section 3.3): the episode's state when the strategy entered, the
execution assumptions, and the outcome. It carries the same market columns as a feature row, taken at
the entry moment, plus:

| Column | Meaning |
|---|---|
| `run_id`, `episode_uid`, `weight` | keys and the sampling weight |
| `entered`, `age_s` | whether and at what age the strategy entered |
| `lat_pm_ms`, `lat_k_ms`, `fill_lag_pm_ms` | latency and feed lag used |
| `pm_limit`, `k_limit` | order limits sent |
| `pm_fill_price`, `k_fill_price` | average fill prices |
| `paper_trade_id` | the real paper trade on the same episode, if any |

and the labels of 4.3. Episodes where the strategy never entered keep a row with `entered = 0`, so
totals per day and the not-alive counts come from the same table.

### 4.3 Labels (same row, one set per latency scenario)

`outcome` (`no_fill`, `hedged`, `partial`, `unwound`, `refused`), `leg1_contracts`, `leg2_contracts`,
`contracts_completed`, `both_filled`, `one_sided`, `locked_net`, `unwind_loss`, `profit`, `stuck`,
`depth_limited`.

Two scenarios are stored by default: `probe` (draws as in 3.1) and `p90` (probe p90 latency, feed lag
p90).

### 4.4 Distance from strike and volatility

The 15-minute markets pay on whether the asset ends above its price at the window's start (the strike).
A contract's mid is the market's estimate of that chance, so `abs(mid - 0.5)` stands in for distance
from strike. The spread of mid changes stands in for volatility.

A spot price feed (for example Coinbase's public ticker) is worth adding to the server recorder only if
those stand-ins predict survival or fill outcomes. It would add true volatility, true distance from
strike and which venue is stale relative to spot. To test that, check whether adding them improves the
held-out Brier score of the both-legs-fill model, or splits survival curves apart by more than their
confidence intervals.

## 5. Server recorder additions

Small changes to `survival/recorder.py` and `monitor.py`, deployed to the server:

1. **Update counters (built):** every `pair_ticks` row gets `k_updates` and `pm_updates`, each book's
   message count so far in the session (`Monitor.book_updates`). Stored as running counts rather than
   per-row deltas: coalesced or dropped states cannot make them wrong, and the updates between any two
   rows, or a row and a mark, are a difference. That gives updates in the last 100 ms exactly, even with
   the 10 ms cap, including before an episode opens (from the nearest mark).
2. **`pair_marks` (built):** for every watched pair settling within 15 minutes, every
   `SURVIVAL_MARK_MS` (250), a row with both books' best bid and ask with sizes, sync flags and the same
   running counts. Taken only while recording is active, so `survival-bench`'s on/off comparison
   includes its cost. Kept narrow: the pair is a number into `mark_pairs` (session and both ids), time
   is integer ms (`at_ms`), prices integer thousandths (`*_mil`), sizes integer hundredths of a contract
   (`*_size_c`). Measured: 68 bytes a row with its index, about 1 M rows and 71 MB a day for three pairs
   (text ids and times were 306 bytes, 317 MB a day). `mark()` costs about 5 us for six pairs and the
   counter 0.04 us a message. It covers the time between episodes, which the tape does not, so
   volatility, update rate and drift before an episode opens can be measured. A spot price column
   joins it if section 4.4 says so. `research-pull` copies `mark_pairs` and `pair_marks`.
3. `SURVIVAL_SHORT_SAMPLE=0.30` (done 2026-12-19).

None of this touches trading. `survival-bench` must still pass (at most 50 µs added to the p99 of
`book_us` and 1 ms to the p99 of loop lag).

## 6. Threshold search and policy

### 6.1 Entry age search (`moneymaker research-search`)

- Grid: ages 0.00-1.00 s in steps of 0.01 s, strategy `fixed_age`, on a rolling 7-day window. The last
  24 h are scored separately to check for drift.
- `V(a)` = weighted profit per day. `V_low` / `V_high` count every `unknown` outcome as the p95
  unwind loss / the median traded profit, as in SURVIVAL.md §2.4.
- **Uncertainty:** a block bootstrap with 2,000 repetitions, one block per market close time (the BTC,
  ETH and SOL windows that close together are correlated), giving `V_lo(a)` and `V_hi(a)` (5th and 95th
  percentiles). The same is computed for `V(a) - V(current)`.
- **Stable choice:** `a*` maximizes the lowest `V_lo` within +-`RESEARCH_SMOOTH_S` (default 0.03 s, so
  7 grid points) around it. A single spike surrounded by worse ages loses to a slightly lower, flat
  region. The report shows the whole curve so you can see the neighbourhood.
- **Support:** a recommendation counts as supported only if, on the most recent 30% of recorded time
  (not used to choose `a*`), the 5th percentile of `V(a*) - V(current)` is above 0 under both `V` and
  `V_low`. The split is by recorder-on minutes (heartbeats), not wall time. Each run stores
  `test_overlap_h`, the hours of its test window that earlier searches already tested on: nightly
  rolling windows overlap, so a verdict whose test hours were mostly seen before is weaker evidence.
- **Current age:** the paper trader's `paper_min_signal_age_s` from the newest collector session
  (`--current` overrides). It is always on the grid. Trades entered under 3 minutes before close are
  left out unless `--include-late`.
- **Implementation:** one replay pass per age over every episode with a shared edge cache and the same
  latency draws per episode (`research/search.py`); a 7-day window takes about 6 s. Bootstrap
  repetitions are multinomial block counts times per-block sums, so they cost one matrix product.
- **Next shadow age:** the report proposes `PAPER_SHADOW_MIN_SIGNAL_AGE_S = a*` when `a*` differs from
  the paper trader's age, so the next live test runs where the replay says to look.

The same search runs on a second grid for each strategy parameter worth tuning (`min_edge`,
`leg1_extra`, `max_contracts`), one at a time.

### 6.2 Lookup policy (after about 2 weeks of data)

Cells: age band (0-0.03, 0.03-0.06, 0.06-0.10, 0.10-0.20, 0.20-1.0 s) x net edge band (1-2, 2-5, 5+¢)
x opener (`kalshi`, `pm`) x minutes to close (0-3, 3-10, 10-15). Enter in a cell when its bootstrap
`V_lo` per trade is above 0 and it has at least 30 weighted traded rows; cells below that inherit from
the coarser cell without minutes to close, then without opener. It is fitted on the training days and
scored on the test days with `strategy=lookup`.

## 7. Stress tests (`moneymaker research-stress`)

Each scenario replays the current paper settings (entry age, `edge` limit, 10 contracts) and the
recommended `a*` over the 7-day window, and reports $/day, the hedge rate, the unwind rate and the
worst single trade:

| Scenario | Change |
|---|---|
| Probe p90 / p99 latency | `L_pm`, `L_k` at that quantile |
| Cold connection | `L_*` = the probe's `idle_ms` |
| Feed gate off | entries allowed while a feed is behind (optimistic: the fill lag stays the gate-off median while the real lag was over the limit) |
| PM feed lag p90 / p99 | `lag_pm` at that quantile of gate-open messages |
| Thinner books | `depth_fraction` 0.25 and 0.10 |
| Top level gone | the hedge leg's best level removed (someone else took it) |
| Fees +20% | both venues |
| Worst unwind | every one-sided fill sold at the worst bid seen within 2 s |
| Worst days | the 5th-percentile day and hour from the block bootstrap |

It also reports the breakeven latency (the highest fixed PM round trip from 25 to 600 ms, with Kalshi
at its probe median, at which `V > 0`), the worst UTC day and hour of the base run, and the peak capital
in use (a hedged pair's cost held until its market closes). `cold connection` uses the median of the
probes' `idle_ms` (an order after 150 s without one). Built in `research/stress.py`; about 4 s.

## 8. Model (after 3-4 weeks and at least 300 traded rows, 30 of them one-sided)

- Targets: `both_filled` (classifier), `profit` (regression) and `one_sided` (classifier). Score:
  expected profit = P(both) x locked net + P(one-sided) x expected unwind loss.
- Baseline: logistic regression on the features of section 4.1. Candidate: gradient-boosted trees
  (LightGBM, added as an optional `research` extra; inference is microseconds).
- Splits: chronological, grouped by close-time block; train on the oldest 70% of days and test on the
  rest. No episode or block appears in both.
- Bar: a model is reported as useful only when, on the test days, `strategy=model` beats both
  `fixed_age(a*)` and `lookup` in profit per day at bootstrap p5, under `probe` and `p90` latency.
- Each model is saved with its feature list, training window, metrics and code version under
  `data/models/`. Live use on the server is a separate future decision: it needs an inference budget,
  a deploy path and a fallback to the fixed age.

## 9. Reports and notifications

- `moneymaker research-report` writes `data/reports/YYYY-MM-DD/index.html` (`RESEARCH_REPORTS_DIR`;
  self-contained: inline SVG charts with a hover read-out and a table view each, light and dark, no
  outside files or new dependencies) and keeps them all. Built in `research/report.py`; about 8 s:
  - survival curves (all episodes, and by opener and edge band) with confidence bands;
  - `V(a)` 0-1 s with its 90% band, the chosen `a*` and its smoothing window, current settings marked;
  - the 7-day curve against the last 24 h;
  - the stress table;
  - the paper-trade check;
  - replayed against real paper results for both traders (main and shadow);
  - data health: pull status, rows per table, short-sample share, feed lag.
- ntfy (the mini's own `NTFY_TOPIC`) as the last nightly step, a few minutes after 07:00 Pacific:
  current age and its $/day, `a*` and its $/day and whether supported, the worst stress result (other
  than `feed gate off`), and the paper-check agreement. Pull failures are urgent. No image yet: the
  report's charts are SVG, and a phone preview needs a PNG, which would need a plotting dependency.
- I can publish any report as a page when you want to share one.

## 10. Code layout, commands and jobs

```
src/moneymaker/research/
  pull.py       ssh export, merge, check, optional server prune
  db.py         research.db schema and migrations (feature_rows, replay_runs, replay_results, ...)
  tape.py       loads episodes, weights and per-pair tapes; book state at any time
  latency.py    probe samples, quantiles
  replay.py     pricing, decision-state features, timing model, execution rules, outcomes
  strategies.py fixed_age, age_edge (lookup, model later)
  check.py      the paper-trade check
  runs.py       a run over a window: summary, replay_runs / replay_results
  search.py     profit matrix, bootstrap, smoothing, support; search_runs
  stress.py     scenarios, breakeven latency, worst periods, peak capital; stress_runs
  survival.py   Kaplan-Meier fits per stratum from opportunities; survival_runs
  feedgate.py   the paper trader's lag gate and cooldown rebuilt from the tape
  report.py     the HTML report (inline SVG charts) and the phone headline
  features.py   feature_rows builder
  search.py     grid search, bootstrap, smoothing, support rule
  stress.py     scenarios
  report.py     HTML, charts (matplotlib), ntfy text
  policy.py     lookup policy
  model.py      training and evaluation (later)
```

| Command | Does |
|---|---|
| `moneymaker research-pull [--check]` | pull and verify; `--check` only compares counts (built) |
| `moneymaker replay --strategy fixed_age --age 0.05 [--days 7] [--latency probe\|p90\|70,15] [--fill-model exchange\|lagged\|paper] [--max-pm-book-ms N] [--wait-cents 1]` | one replay run, printed summary, stored in `replay_runs` / `replay_results` (built; see `--help` for the price and size options) |
| `moneymaker research-features [--days N]` | build or extend `feature_rows` |
| `moneymaker research-survival [--days 7]` | Kaplan-Meier curves per stratum of the 15-minute up/down series (built) |
| `moneymaker research-calibrate [--days 7] [--no-save]` | fits the PM fill delay on live attempts, stored in `calibration_runs` (built) |
| `moneymaker research-search [--days 7] [--pm-fill-delay calibrated\|MS] [--wait-cents N]` | grid search and support (built) |
| `moneymaker research-stress [--age A]` | stress table for the current age and a* (built) |
| `moneymaker research-report [--send]` | HTML report, optional ntfy |
| `moneymaker research-report [--notify]` | the HTML report from the newest stored runs; `--notify` sends the headline (built) |
| `moneymaker research-nightly` | pull, then features, search, stress and report, in order (today: pull, calibrate, survival, search, stress, report with headline) |

The launchd job `com.moneymaker.research` runs `research-nightly` at 07:00 Pacific.
`scripts/install_launchd.sh {install|uninstall|status|render DIR}` manages it; it is the only job the
script knows, since the monitor and its jobs run on the server. Logs go to `data/logs/research-YYYY-MM-DD.log`.

Settings (`config.py`, all `RESEARCH_*`): `RESEARCH_DB` (`data/research.db`), `RESEARCH_SSH_HOST`
(`ashburn`), `RESEARCH_SERVER_DB`, `RESEARCH_SERVER_USER` (`moneymaker`), `RESEARCH_WINDOW_DAYS` (7), `RESEARCH_SMOOTH_S` (0.03),
`RESEARCH_BOOTSTRAP` (2000), `RESEARCH_PRUNE_SERVER_DAYS` (0).

## 11. Rollout

Each step is its own branch with tests, merged before the next starts.

1. **`research-pull`:** schema copy, export over ssh, merge, check, cursor table, alerts, launchd
   `research` mode. Done when two nightly pulls run unattended and both checks pass.
2. **`replay-engine`:** `tape.py`, `latency.py`, `replay.py`, `strategies.py` (`fixed_age`, `age_edge`),
   `replay_runs` / `replay_results`, `moneymaker replay`, and the paper-trade check. Done when the paper
   check agrees on at least 85% of trades, and tests pin the timing model, fees, unwind and weights on
   hand-built tapes.
3. **`research-search`:** survival fits from `research.db`, the 0-1 s grid, bootstrap, smoothing,
   support rule and the stress scenarios.
4. **`research-report`:** HTML with charts, ntfy headline with an image, `research-nightly`.
5. **`recorder-counters`** (server): update counters on `pair_ticks`, the `pair_marks` table,
   `survival-bench` re-run. Can run in parallel with 2-4.
6. **`feature-rows`:** the feature table with both label scenarios.
7. **`lookup-policy`:** about 2 weeks after step 5 is deployed.
8. **`entry-model`:** after 3-4 weeks and the data bar in section 8.
