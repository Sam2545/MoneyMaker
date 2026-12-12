# Survival engine (design, not yet implemented)

A passive research engine that studies how long 15-minute opportunity episodes live and finds
the entry age `a*` that maximizes expected profit per episode, `V(a)`. It places no orders and
never changes the paper trader, which keeps trading every horizon class at
`PAPER_MIN_SIGNAL_AGE_S = 2`.

## 1. Timing

The executor sends the PM leg first and the Kalshi leg only after the PM ack
(`executor.py:212-236`). The engine uses its own measured per-order latencies, not the paper
simulator's 300 ms per order:

- `SURVIVAL_PM_LATENCY_MS = 250`
- `SURVIVAL_KALSHI_LATENCY_MS = 100`

These are the median order round trips from `test-order --repeat 10` (2026-12-12, laptop:
PM 232 ms, Kalshi 86 ms), rounded up to the next 50 ms.
Entering at age `a`:

| Time | What happens |
|---|---|
| `a` | decision |
| `a + 0.25` | PM IOC fills against the PM book at that moment |
| `a + 0.35` | Kalshi IOC fills against the Kalshi book at that moment |
| `a + 0.60` | unwind of any unhedged PM contracts, if the Kalshi leg missed |

Below, `l1 = pm`, `l2 = pm + kalshi` and `l3 = 2 * pm + kalshi` (in seconds). Each research
run also reports `V(a)` at the slowest measured round trips, rounded up the same way (PM 400 ms,
Kalshi 200 ms), as a stress case. The paper trader waits `PAPER_PM_LATENCY_MS = 200` then
`PAPER_KALSHI_LATENCY_MS = 100`, so its 0.30 s per pair is 0.05 s faster than the engine's
`l2 = 0.35`; compare the two with that in mind.

## 2. Statistics

### 2.1 End reasons

An episode is a *termination* when the opportunity itself ended, and *censored* when only our
view of it ended.

| end_reason | Kind | Detected in |
|---|---|---|
| `edge_gone` (net <= 0) | termination | `Monitor.evaluate` |
| `depth_gone` (contracts < 1) | termination | `Monitor.evaluate` |
| `market_closed` | termination | `evaluate`, `sweep`, `set_pairs` (pair dropped because it closed) |
| `book_unsynced` | censored | `evaluate`, `sweep` |
| `price_error` | censored | `evaluate` |
| `pair_removed` (dropped for any reason other than closing) | censored | `set_pairs` |
| `shutdown` | censored | `close_all` |

Episodes recorded before this change have `end_reason = NULL` and are left out of fits.
Market suspension shows up as an unsynced book or a closed market today. It gets its own
termination reason once a venue status message for it is wired in.

### 2.2 Kaplan-Meier on a 0.01 s grid

For each stratum, on grid points `t = 0.00, 0.01, ..., a_max + l3`:

```
S(t) = Π over termination ages t_i <= t of (1 - d_i / n_i)
```

`n_i` (at risk) and `d_i` (terminations) are stored at every grid point, not only in total. A
grid point with `n_at_risk < SURVIVAL_MIN_AT_RISK` (default 30) is marked unreliable, and
predictions there fall back to the parent stratum.

Strata (one dimension at a time; never the full cross product until the data supports it):

| Stratum key | Values | Parent |
|---|---|---|
| `all` | every 15-min episode | none |
| `edge` | `1-2c`, `2-5c`, `5c+` (net cents per contract at open) | `all` |
| `left` | `0-5m`, `5-10m`, `10m+` (time to the earlier close at open) | `all` |
| `asset` | `btc`, `eth`, `sol`, `xrp`, ... | `all` |
| `opener` | `kalshi`, `pm` (venue whose update opened the cross) | `all` |

### 2.3 Conditional survival

```
C_L(a) = S(a + L) / S(a)        for L = l1 (PM leg) and L = l2 (both legs)
```

### 2.4 Objective V(a)

**Baseline (survival only).** With `G` the mean locked net per hedged trade and `U` the mean
unwind loss:

```
V0(a) = S(a + l2) * G - (S(a) - S(a + l2)) * U
```

This assumes that surviving means a full hedge and dying means an unwind, which is not always
true. For example, the PM IOC may simply not fill (cost 0), or the edge may survive but thinner.
`G` and `U` also come from 2 s paper trades and may not hold at other ages. It is reported only
as a cross-check.

**Primary (replay).** For every 15-min episode `e` and every candidate age `a`, replay the
executor against the recorded books (`episode_ticks`) and classify the outcome:

| Outcome | When | Profit |
|---|---|---|
| `not_alive` | the episode terminated before `a` | 0 (known) |
| `traded` | alive at `a`, and the books were recorded validly through `a + l3` | replayed profit |
| `unknown` | censored before `a`, or the recording is incomplete, invalid or truncated before `a + l3` | none (excluded from V) |

For `traded`:

1. Size as the paper trader would at `a`: the smaller of the edge's contracts and the per-trade
   cap.
2. PM leg: fill against the recorded PM levels at `a + l1`, at most half of each level (the paper
   simulator's `depth_fraction`), at prices no worse than the planned price.
3. Kalshi leg: fill the PM-filled amount against the recorded Kalshi levels at `a + l2`, using
   the executor's break-even price plus its hedge allowance.
4. Unwind what is left at the recorded PM bids at `a + l3`.
5. Profit = locked net on hedged contracts minus the unwind loss, with fees from the shared fee
   model.

Fills never use liquidity beyond the recorded levels (`SURVIVAL_BOOK_DEPTH`, section 3.3). An
order needing more than the recorded depth fills only what was recorded, and the row is flagged
`depth_limited`.

```
V(a)      = Σ profit over traded / (N_not_alive + N_traded)      per observable episode
V_low(a)  = same, with every unknown counted as the p95 unwind loss
V_high(a) = same, with every unknown counted as the median traded profit
```

`V(a)` assumes unknown outcomes look like observed ones. `V_low` and `V_high` show how much
missing data could move it. A threshold is supported only if the conclusion holds under
`V_low`.

### 2.5 Metrics per candidate age

Every research run stores, for each `a`:

- `eligible`: alive or of unknown state at `a`
- `observable` (`not_alive + traded`) and `unknown`
- first-leg fill rate, and hedge completion rate given a first-leg fill
- partial-fill rate (either leg)
- unwind frequency, and unwind loss mean, p95 and max
- `depth_limited` rate
- total contracts traded, and total and peak concurrent capital
- `V`, `V_low`, `V_high`, `V0`, `C_l1`, `C_l2`, and `V` under the stress latencies

### 2.6 Search grid

- The Kaplan-Meier curves are stored on the 0.01 s grid.
- The threshold search first scores ages 0.00, 0.10, ..., `a_max`, then refines to 0.01 s within
  ±0.10 s of the three best coarse points.
- **Stable choice:** `a*` is the age that maximizes the lowest `V_lo` within ±0.10 s of it
  (`V_lo` is defined in 2.7), not the single highest grid point. An isolated spike loses to a
  slightly lower but flat region.

### 2.7 Uncertainty and validation

- **Profit matrix, computed once:** replay fills `P[e, a]` and outcome codes for every episode
  and grid age, once per run. For each bootstrap block `b`, the run stores the profit sum, the
  observable count and the unknown count per age. Each bootstrap repetition resamples blocks
  with replacement and adds up those block totals, so the simulator never reruns per
  repetition.
- **Blocks:** the primary block is every episode on markets that close at the same time, which
  groups the correlated BTC/ETH/SOL/XRP crosses. Each run also reports results with 1-hour and
  1-day blocks. If the intervals widen a lot with bigger blocks, correlation runs longer than
  15 minutes, and the widest interval is used.
- **Intervals:** 2,000 repetitions give the 5th and 95th percentiles of `V(a)`, a central 90%
  interval `[V_lo(a), V_hi(a)]`. The same is computed for `C_L(a)` and for
  `V(a) − V(2.00)`.
- **Chronological validation:** fit on the earliest 70% of days and test on the rest. The test
  period is used once. Each run stores its test window, and a later run must test on data after
  every earlier test window, or it is marked `test_reused` and cannot count as support.
- **Support rule:** a threshold is supported only when, on the unseen test period, the 5th
  percentile of `V(a*) − V(2.00)` is above 0, under both `V` and `V_low`.
- **No automatic changes:** the engine never changes `PAPER_MIN_SIGNAL_AGE_S` or any other
  trading setting; you set it from a research run.

## 3. Recording

### 3.1 Sessions and ordering

- Each monitor process start writes a `collector_sessions` row with a new `session_uid`, the git
  commit and the survival settings.
- A clean stop writes a `collector_session_ends` row.
- At startup, any session with no end row is marked crashed. Its episodes that never got an
  `opportunities` row are `incomplete`, as is any episode whose ticks fall in a lost write
  buffer.
- Every tick has a `seq` counter that only goes up within its session, so ordering never depends
  on equal timestamps.
- Each session also stores its pairs' metadata when they are first seen (`pair_snapshots`):
  status, template, routing, close times and fee parameters. Replay therefore uses the pair as it
  was, not as it is now.

### 3.2 End reasons

As in 2.1, with `censored` stored on the episode.

- `opportunities.record_status` is `recorded` or `not_recorded`. An episode is not recorded
  when it isn't a 15-min pair, the recorder was off, or it opened while the recorder was off.
  Recording never starts mid-episode.
- How complete a recording is goes in `episode_recordings.status`, written once the post window
  ends:
  - `complete`
  - `truncated`: hit `SURVIVAL_RECORD_S`
  - `skipped`: ended within `SURVIVAL_KEEP_MIN_S` and not in the `SURVIVAL_SHORT_SAMPLE`;
    its ticks are not kept (unless a kept episode on the same pair covers them)
  - `overflow`: ticks dropped
  - `incomplete`: shutdown or pause during the window
- A recorded episode with no `episode_recordings` row (crash, or a lost write) counts as
  incomplete.

### 3.3 Ticks

- One row whenever either leg's `synced` flag or top levels change, or the edge does, for both
  the `live` and `post` phases. Sequence numbers and timestamps alone don't create a row, but
  are stored on each one.
- Each leg stores its top `SURVIVAL_BOOK_DEPTH` levels (default 5) of YES bids and YES asks,
  which cover both buy and unwind on either side. It also stores its `synced` flag, sequence
  number, exchange time and quote age.
- An episode's window runs from open to `min(end + SURVIVAL_POST_S, open + SURVIVAL_RECORD_S)`:
  - `SURVIVAL_RECORD_AGE_S = 30.0` (the recorder's own cap; the engine's
    `SURVIVAL_MAX_AGE_S = 5.0` still bounds candidate entries and the fit)
  - `SURVIVAL_POST_S = l3 + 2.0` (both legs and the unwind, plus recovery)
  - `SURVIVAL_RECORD_S = SURVIVAL_RECORD_AGE_S + SURVIVAL_POST_S`
- Ticks are taped per pair in `pair_ticks`, not per episode: when windows on one pair overlap
  (short episodes often reopen within the post window), each book state is one row. An
  episode's rows are the pair's rows with `received_at` from its `started_at` to its
  `recorded_until`. A tick is also taken when an episode opens, so every window starts with a
  row. `episode_ticks` holds the rows from before this change, one copy per episode.
- Ticks wait in memory until every episode whose window covers them has finished, then are
  written if any of those episodes is kept. An episode is kept when it lasted at least
  `SURVIVAL_KEEP_MIN_S` (0.25 s, the PM leg), or when a hash of its uid falls in
  `SURVIVAL_SHORT_SAMPLE` (10%). `episode_recordings.ticks` counts the ticks in its window,
  written or not. Measured before this change, 95% of rows were post-window rows of
  sub-0.25 s episodes and each state was written about ten times.
- A pair's tape holds at most one row per `SURVIVAL_TICK_MS` (10 ms) slot: a later state in
  the same slot, under the same covering episodes, replaces the held one and keeps its `seq`.
  The states at an episode's open and close are pinned and never replaced. The 15-minute BTC
  books change about 3,000 times a second, so without the cap a kept episode's window was
  over 10,000 rows; 10 ms matches the survival fit's 0.01 s grid. `0` turns the cap off.

### 3.4 Bounded queue

- The event loop appends ticks to bounded in-memory buffers (`SURVIVAL_QUEUE_MAX`, default
  50,000 rows across ticks waiting for a decision and ticks waiting to be written).
- A writer thread with its own SQLite connection (WAL) drains the queue every second in one
  transaction.
- When the queue is full, new ticks are dropped and counted, and the episode is marked
  `overflow`. The counts go into the heartbeat (`survival_dropped`, `survival_queue`).

## 4. Schema

### 4.1 Migrations

`MatchStore` only has `_add_missing_columns` (nullable TEXT). Add ordered migrations keyed by
`PRAGMA user_version`, each run once in a transaction. The Supabase side is idempotent SQL
appended to `deploy/supabase/schema.sql`.

### 4.2 Local SQLite

Migration 1 (rollout step 1, episode metadata):

```sql
ALTER TABLE opportunities ADD COLUMN episode_uid TEXT;
ALTER TABLE opportunities ADD COLUMN session_uid TEXT;
ALTER TABLE opportunities ADD COLUMN end_reason TEXT;
ALTER TABLE opportunities ADD COLUMN censored INTEGER;
ALTER TABLE opportunities ADD COLUMN horizon TEXT;
ALTER TABLE opportunities ADD COLUMN seconds_to_close REAL;
ALTER TABLE opportunities ADD COLUMN open_cents REAL;
ALTER TABLE opportunities ADD COLUMN open_contracts REAL;
ALTER TABLE opportunities ADD COLUMN record_status TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS opportunities_uid ON opportunities (episode_uid);
CREATE INDEX IF NOT EXISTS opportunities_horizon ON opportunities (horizon, started_at);

CREATE TABLE IF NOT EXISTS collector_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL UNIQUE,
    started_at TEXT NOT NULL,
    code_version TEXT,
    config TEXT NOT NULL                -- JSON of every survival setting
);
CREATE TABLE IF NOT EXISTS collector_session_ends (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL UNIQUE,
    ended_at TEXT NOT NULL,
    status TEXT NOT NULL,               -- clean | crashed (written at the next start)
    ticks INTEGER, dropped INTEGER
);
```

Migration 2 (rollout step 2, ticks):

```sql
CREATE TABLE IF NOT EXISTS pair_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL,
    kalshi_id TEXT NOT NULL, pm_id TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    status TEXT, template TEXT, asset TEXT, routed TEXT,
    kalshi_close TEXT, pm_close TEXT,
    fees TEXT                           -- JSON of the fee parameters in use
);
CREATE UNIQUE INDEX IF NOT EXISTS pair_snapshots_key
    ON pair_snapshots (session_uid, kalshi_id, pm_id);

CREATE TABLE IF NOT EXISTS episode_ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL,
    seq INTEGER NOT NULL,
    episode_uid TEXT NOT NULL,
    received_at TEXT NOT NULL,
    offset_ms REAL NOT NULL,
    phase TEXT NOT NULL,                -- live | post
    trigger TEXT,                       -- kalshi | pm
    direction TEXT,
    net_cents REAL,
    contracts REAL,
    k_synced INTEGER NOT NULL, pm_synced INTEGER NOT NULL,
    k_seq INTEGER, pm_seq INTEGER,
    k_bids TEXT NOT NULL, k_asks TEXT NOT NULL,   -- JSON [[price, size], ...] YES side, best first
    pm_bids TEXT NOT NULL, pm_asks TEXT NOT NULL,
    k_exchange_at TEXT, pm_exchange_at TEXT,
    k_age_ms REAL, pm_age_ms REAL
);
CREATE INDEX IF NOT EXISTS episode_ticks_uid ON episode_ticks (episode_uid, seq);

-- Migration 4: one tape per pair; replaces episode_ticks for new rows.
CREATE TABLE IF NOT EXISTS pair_ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kalshi_id TEXT NOT NULL, pm_id TEXT NOT NULL,
    received_at TEXT NOT NULL,
    trigger TEXT, direction TEXT, net_cents REAL, contracts REAL,
    k_synced INTEGER NOT NULL, pm_synced INTEGER NOT NULL,
    k_seq INTEGER, pm_seq INTEGER,
    k_bids TEXT NOT NULL, k_asks TEXT NOT NULL,
    pm_bids TEXT NOT NULL, pm_asks TEXT NOT NULL,
    k_exchange_at TEXT, pm_exchange_at TEXT,
    k_age_ms REAL, pm_age_ms REAL
);
CREATE INDEX IF NOT EXISTS pair_ticks_pair ON pair_ticks (kalshi_id, pm_id, received_at);

CREATE TABLE IF NOT EXISTS episode_recordings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    episode_uid TEXT NOT NULL UNIQUE,
    session_uid TEXT NOT NULL,
    kalshi_id TEXT NOT NULL, pm_id TEXT NOT NULL,
    started_at TEXT NOT NULL, ended_at TEXT, end_reason TEXT,
    recorded_until TEXT NOT NULL,
    status TEXT NOT NULL,               -- complete | truncated | overflow | incomplete | skipped
    ticks INTEGER NOT NULL, dropped INTEGER NOT NULL
);

-- One row per heartbeat minute, for the on/off overhead benchmark.
CREATE TABLE IF NOT EXISTS monitor_heartbeats (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT, at TEXT NOT NULL,
    survival_active INTEGER NOT NULL, updates INTEGER NOT NULL,
    book_us_p50 REAL, book_us_p95 REAL, book_us_p99 REAL,
    loop_lag_ms_p95 REAL, loop_lag_ms_p99 REAL,
    survival_us_p95 REAL, survival_us_p99 REAL, survival_dropped INTEGER
);
```

Step 2 tables stay local; none of them sync to Supabase until storage is measured.

Migration 3 (rollout step 3, fits and predictions):

- `survival_fits`: one row per refit and stratum, with `fit_uid`, the window, `n_episodes`,
  `n_terminated`, `n_censored`, `n_open` (episodes still open at fit time, included as censored
  at their current age) and `curve`. `curve` holds the per-interval at-risk, termination and
  censoring counts on the 0.01 s grid, from which `S`, `C` and Greenwood errors are rebuilt.
- `survival_predictions`: one row per open 15-min episode, sample age and horizon, written only
  once resolved. Each row has:
  - `fit_uid`, `predicted_at`, `sample_age_s`, the actual `age_s`, and `horizon_s` (`l1` or
    `l2`)
  - `all_c`, `all_se` and `all_at_risk` from the all-episode curve
  - for each dimension, the stratum used and its `C`: `all` when the group has fewer than
    `SURVIVAL_MIN_AT_RISK` at risk anywhere from `a` to `a + L`
  - `entry_cents` and `entry_contracts`, plus `arrival_cents` (the edge when the horizon
    passed, if it survived)
  - `outcome`: `survived`, `terminated`, `censored`, or `unknown` (shutdown or pause while
    pending)

Fits are computed hourly (`SURVIVAL_REFIT_MIN = 60`) in a worker thread over the last
`SURVIVAL_FIT_DAYS` (7) of closed 15-min episodes. The sample ages are 0.0-1.0 s every 0.1 s,
then 1.5, 2, 3, 4 and 5 s. When updates skip sample ages, only the latest one reached is
predicted, at the actual age, so a prediction never relies on knowing the episode survived
past an earlier sample. `moneymaker survival` prints the latest fit per stratum and calibration
(predicted against observed survival in bins of `C`, plus Brier scores per dimension).

Migration 4 (rollout step 4) adds `threshold_research_runs`, with:

- `config` (JSON of every setting) and `dataset_cutoff` (the highest episode and tick ids used)
- `code_version`, and the train and test windows
- `test_reused`
- block results for each block size
- the per-age metrics of 2.5 as JSON
- `a_star`, `supported` and the chosen region

### 4.3 Supabase

- Same tables in schema `moneymaker`, with `timestamptz`, `jsonb` and
  `add column if not exists` for `opportunities`.
- RLS on every table. `mm_writer` gets only insert on the new tables, and every table is copied
  by local id with `ON CONFLICT DO NOTHING`, as today.
- New `mm_analyst` role with SELECT only. It is used from the laptop and never stored on the
  mini.
- Local `episode_ticks` rows are pruned only when `id <= sync cursor` and they are older than
  14 days.
- Tick sync stays off until storage is measured (section 6).

## 5. Integration points

| File | Change |
|---|---|
| `opportunities.py` | `Episode` gains `uid`, `end_reason`, `censored`, `horizon`, `seconds_to_close`, `open_cents`, `open_contracts`, `record_status`. `EpisodeTracker.update` and `close` take a `reason`. |
| `monitor.py` `evaluate` | Works out the end reason when the edge is not live. Calls `on_evaluate` listeners with the pair, edge, both books, trigger and time. |
| `monitor.py` `sweep`, `set_pairs`, shutdown | Pass `market_closed`, `book_unsynced`, `pair_removed` or `shutdown`. |
| `monitor.py` listeners | `on_edge` becomes a list. `attach_paper_trader` appends to it with no other change. `attach_survival_engine` adds `on_evaluate` and `on_close`. The engine is enabled by `SURVIVAL_ENGINE=on`. |
| `monitor.py` heartbeat | Adds `book_us_p95` / `book_us_p99`, `survival_us_p95` / `survival_us_p99`, `survival_queue`, `survival_dropped` and `survival_write_ms`. |
| `survival/recorder.py` | The session, the bounded queue and the writer thread. |
| `survival/km.py`, `strata.py`, `engine.py` | Fits and predictions (step 3). |
| `survival/research.py` | Replay, profit matrix, bootstrap and validation (step 4). Its own process, never inside the monitor. |
| `matching/store.py` | Versioned migrations. |
| `sync.py`, `deploy/supabase/schema.sql` | New tables and columns. |
| `execution/*` | No change. |

## 6. Rollout

1. **Episode metadata:** end reasons, `censored`, horizon, open edge, `episode_uid` and sessions.
   No other behavior change.
2. **Passive tick recording** behind `SURVIVAL_ENGINE=on` (or `alternate`), local only:
   - **Overhead benchmark:** `SURVIVAL_ENGINE=alternate` switches recording on and off every
     `SURVIVAL_ALTERNATE_MIN` (60) minutes, and every heartbeat minute is stored in
     `monitor_heartbeats`. After a day, `moneymaker survival-bench --hours 24` compares the
     p50, p95 and p99 of `book_us` and `loop_lag_ms`. The engine passes if it adds at most
     50 µs to the p99 of `book_us` and at most 1 ms to the p99 of loop lag, with at least 30
     minutes of each mode.
   - **Storage:** after a day, `moneymaker survival-storage` reports local bytes per table,
     indexes included, from SQLite `dbstat`. Load a 10,000-row sample into a scratch Supabase table and measure
     `pg_total_relation_size` to get Postgres bytes per row, `jsonb` and indexes included.
     Project 30 days, then decide on tick sync and retention.
3. Fits and predictions, then calibration. Built; runs with the recorder under
   `SURVIVAL_ENGINE`, and `survival-bench` measures both together.
4. Research runs once at least 7 days of complete tick data exist. You decide whether any
   trading setting changes.
