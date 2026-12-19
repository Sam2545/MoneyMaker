# MoneyMaker

Cross-venue prediction-market arbitrage between Kalshi and Polymarket US. The design and
roadmap are in [docs/DESIGN.md](docs/DESIGN.md). Phase 1 (market data) is implemented.

## Setup

```bash
uv sync
cp .env.example .env   # add Kalshi key ID + PEM path; Polymarket US key ID + secret
```

## Usage

```bash
uv run moneymaker markets kalshi --limit 20
uv run moneymaker book polymarket_us <slug>
uv run moneymaker stream kalshi <ticker> [<ticker> ...]       # needs Kalshi keys
uv run moneymaker stream polymarket_us <slug> [<slug> ...]    # WS with keys, REST polling without
uv run moneymaker portfolio kalshi [--days 7]                # balance, positions, orders, fills (read-only)
uv run moneymaker portfolio polymarket_us [--days 7]         # same for Polymarket US
```

## Matching (Phase 2)

```bash
uv run moneymaker match --scope crypto            # find, classify, price; writes data/match_runs/*.jsonl
uv run moneymaker match --scope crypto --no-jev   # candidates + pricing only
uv run moneymaker review                          # approve / reject pairs interactively
uv run moneymaker review --status auto_approved   # audit pairs auto-approved from your templates
uv run moneymaker match-templates --scope crypto  # approve + price new template instances, no AI
```

## Opportunity monitor

```bash
uv run moneymaker monitor --scope crypto --match "btc|bitcoin|eth|sol|xrp"   # needs both venues' keys
uv run moneymaker opportunities --hours 24        # summary of recorded episodes
uv run moneymaker opportunities --min-seconds 5 --merge-gap 60   # stricter filter, tighter merge
uv run moneymaker opportunities --all             # include merged episodes of any length
```

The monitor reruns `match-templates` every 5 minutes (`--refresh-min`), streams both legs of every
approved pair and records each fee-adjusted opportunity episode in the `opportunities` table, with
daily summaries in `data/logs/opportunities-YYYY-MM-DD.{json,md}`; see DESIGN.md §5.4.

`opportunities` prints aligned plain-text tables: headline counts, duration buckets, per asset
and per template, the top 10 episodes by max $, the 5 longest, and a timing section: how many
crosses were never live on both venues at once, and each venue's feed delay. Episodes of the same pair and
direction that restart within `--merge-gap` seconds (default 120) count as one, and merged
episodes shorter than `--min-seconds` (default 2) are hidden unless `--all` is given.

While it runs, the monitor keeps each venue's order connection open: httpx never drops an idle
connection, and when a venue's order client has had no request for `KEEPALIVE_S` seconds
(default 30; 0 turns it off) it sends one cheap signed read (Kalshi: one resting order, PM US:
the balance on the order host `api.polymarket.us`). Kalshi closes a connection idle for 60 to
120 s, and a new one adds about 100 to 250 ms to the next order. Failed reads are logged and
retried 5 s later.

Pairs whose rules match a template you already approved (same wording with only asset, strike
and dates differing) are stored as `auto_approved` when deterministic checks agree; see
DESIGN.md §4.4.

Needs `TYPESAFE_API_KEY` for Jev and `GEMINI_API_KEY` for `gemini-embedding-2` embeddings (falls
back to a local model without it; set `EMBEDDING_MODEL` to use an OpenRouter model instead). Scopes: crypto, economics, politics, sports, culture, climate, tech.

## Venue checks (real orders, 1 contract)

Order placement is off unless `LIVE_TRADING=true` is set (in `.env` or the shell). These
commands place a single contract and ask you to type the market id before sending.
`KALSHI_ENV=demo` sends Kalshi orders to its demo exchange with demo keys.

```bash
LIVE_TRADING=true uv run moneymaker test-order kalshi <ticker> yes 0.05            # rests, then cancels
LIVE_TRADING=true uv run moneymaker test-order kalshi <ticker> yes 0.55 --mode take # IOC; prints fee rate
LIVE_TRADING=true uv run moneymaker probe-pm-short <slug>                           # PM short price terms
LIVE_TRADING=true uv run moneymaker test-order polymarket_us <slug> yes 0.05
```

- `rest` refuses a price that would trade now, waits `--wait` seconds and cancels; any failure
  still cancels, or prints the order id to cancel by hand.
- `take` sends an IOC that may fill and prints the fee coefficient implied by the fill, to
  compare with the fee model (Kalshi 0.07 x series multiplier, PM `feeCoefficient`).
- Every run ends with a latency table: a first (cold, with connection setup) and a warm
  balance read, then each order and cancel round trip. Kalshi orders also show the time to and
  from the exchange's own timestamp (both include clock offset). `--repeat N` (rest mode, up to
  10) places and cancels N orders one at a time for more samples at no cost.
- `probe-pm-short` rests a 1-contract `BUY_SHORT` at a price that cannot fill whether PM reads it
  in YES or NO terms (needs a market whose best YES bid is below about 0.40), sees which book
  level it joins, and cancels it. PM NO-side orders are refused until `PM_SHORT_PRICE_VERIFIED=true`
  is set, which you should do only after a `yes_terms` verdict.
- After a filled `take` on a 15-minute market, `moneymaker portfolio <venue>` after it settles
  shows how long the payout took to become spendable.

## Latency probe (real orders, hourly, nothing fills)

`moneymaker latency-probe` (the hourly `com.moneymaker.latency` agent, the only scheduled job
with `LIVE_TRADING=true`) places 10 resting 1-contract $0.01 buys per venue, one at a time,
in a long-dated market, on whichever side has the dearer best ask (at least $0.05), and
cancels each. Each venue is probed separately. It stores one row per
venue in `latency_probes` (median, mean and max order round trip) with the median rounded up to
the next 50 ms. On each refresh the monitor sets that venue's paper delay from its newest row
under 6 hours old; otherwise it keeps the `PAPER_*_LATENCY_MS` settings, and the status ping
shows whether the delay was probed or came from settings. Only a cancel that fails sends a
phone alert (urgent); other failures are logged and the venue keeps its previous delay.

Those 10 orders go back to back, so they only time a warm connection. The probe then waits
until each venue has placed no order for 150 s (longer than Kalshi keeps an idle connection),
with the keep-alive running, and places one more order per venue, both venues waiting at once.
Its round trip and whether it had to open a new connection go in the same row (`idle_ms`,
`idle_new_connection`) and are printed after the summary; they are not part of the median or
the paper delay. This adds about 2.5 minutes to each run.

## Fee check (real orders, up to 10 contracts)

```bash
LIVE_TRADING=true uv run moneymaker fee-check kalshi <ticker> yes 0.52                        # 1 contract
LIVE_TRADING=true uv run moneymaker fee-check polymarket_us <slug> yes 0.52 --contracts 10 --round-trip
```

Fees are charged per order and rounded, so one contract shows the rounding rule but not always
the rate. Kalshi charges `0.07 x series multiplier x C x p(1-p)` rounded up to $0.0001 for
direct members (to the cent otherwise), so one contract near 0.50 is enough. PM US charges
`theta x C x p(1-p)` banker's-rounded to the cent, and the docs give theta 0.0695 for API orders
against the market's `feeCoefficient` (0.095 on 15-minute crypto) and 0.11 in the app, which one
contract cannot tell apart, so use 10 near 0.50; `--round-trip` sells them straight back, costing
the spread plus two fees (about $0.50) instead of a $5 bet on the outcome.

Each fill prints every rule's predicted fee next to the fee charged and marks the match; results
are appended to `data/logs/fee-checks.jsonl`. Set the matching values in `.env`
(`PM_FEE_THETA=0.0695`, `KALSHI_FEE_QUANTUM=0.0001`), then `FEES_VERIFIED=true`; `trade-pair`
refuses to run until then. The defaults are the higher documented fees, so an unverified model
can only understate edges, never overstate them.

## Pilot trading (both legs, hand-triggered)

```bash
LIVE_TRADING=true uv run moneymaker trade-pair <kalshi_ticker> <pm_slug> [--contracts 5]
uv run moneymaker halt [--reason "..."]     # HALT file + cancel every resting order
uv run moneymaker resume                    # remove the HALT file
```

`trade-pair` prices the stored pair from fresh books, waits 2 s and prices it again, and only
continues if the same direction is still profitable. It sizes to the smallest of book depth,
`--contracts`, the pilot limits and each venue's free cash, shows the plan and asks you to type
the Kalshi ticker. The executor then buys the PM US leg first with an IOC, sizes the Kalshi leg
to what actually filled at the break-even price, retries it twice allowing up to 3¢/contract
loss, and sells back whatever is still unhedged. Every trade goes to the `trades` table.

Pilot limits (`execution/risk.py`): hand-approved pairs (`approved_equivalent`) only, at most
5 contracts and $10 per trade, a first leg no larger than the $5 unhedged cap, edges of at least
1¢/contract, and a $10 daily loss limit. Reaching the loss limit, leaving contracts unhedged, or
any order whose outcome cannot be confirmed writes `data/HALT`, which blocks new trades until
you check `moneymaker portfolio` on both venues and run `resume`. Cancels work even with
`LIVE_TRADING` off, so `halt` always works.

## Kalshi shards

Kalshi splits markets across exchange shards with separate cash; crypto trades on shard 2.
`uv run moneymaker portfolio kalshi` shows cash per shard.

```bash
uv run moneymaker kalshi-transfer 9.93                 # shard 0 -> shard 2 (crypto)
uv run moneymaker kalshi-transfer 5 --from 2 --to 0    # and back
```

It moves cash only between shards of your own Kalshi account, refuses more than the source
shard holds, asks you to type the amount, and waits for the transfer to complete. The trading
bot cannot call it. It needs a Kalshi key with transfer permission; a key restricted to
`read` + `write::trade` will be refused, so keep using the website if you switch to one.

## Paper trading (automatic, simulated fills)

```bash
AUTO_TRADING=paper uv run moneymaker monitor --scope crypto --match "btc|bitcoin|eth|sol|xrp"
uv run moneymaker trades --paper --hours 24
```

With `AUTO_TRADING=paper` (in `.env` for the launchd monitor) the monitor hands every live edge
to the executor once its episode has lasted `PAPER_MIN_SIGNAL_AGE_S` (default 2 s), at most once
per episode and one trade at a time per market. Orders go to simulated venues that wait
`PAPER_PM_LATENCY_MS` (default 200) or `PAPER_KALSHI_LATENCY_MS` (default 100), the measured
`test-order` medians rounded up to 50 ms, and then fill against the live book as it is at that moment,
using at most half of each level, with fees from the same model as the monitor. Hand-approved
and auto-approved pairs trade, at up to 10 contracts, $20 per pair and a $10 first leg, under
the pilot limits otherwise. Nothing is sent to either
exchange. Trades go to the `paper_trades` table, and paper halts write `data/HALT.paper`, which
never blocks live trading. Simulated cash starts at `PAPER_CASH` ($1,000 per venue). When a
market closes, its simulated position is released and its cost credited back, so cash and the
$25-per-venue open-position limit only reflect markets still trading; profit is measured from
the journal (locked net and unwind losses), not from simulated settlement.

Trades are classed by the time left until the earlier of the two markets' close times,
because that is how long their capital is locked: 15min (up to 30 min), hourly (2 h), daily
(36 h), weekly (8 days) and long (beyond, or unknown). Each class has its own per-venue
budget, $50 / $35 / $25 / $15, and long-dated pairs are not traded but still recorded. A
market takes at most 5 trades and $50 at least 30 s apart in the 15min class, and 2 trades
and $20 in hourly and 3 and $30 in daily and weekly, at least 60 s apart. Anything a budget or cap blocks is journaled as `refused` with its
reason and expected profit, so `trades --paper` shows per class what was traded, its net, and
what the limits gave up (`execution/horizons.py`).

Paper trades are refused while either feed is behind: its newest message was read more than
`PAPER_MAX_PM_FEED_LAG_MS` / `PAPER_MAX_KALSHI_FEED_LAG_MS` after the exchange stamped it, or
it has sent no book update for `PAPER_MAX_PM_SILENCE_MS` (default 500) /
`PAPER_MAX_KALSHI_SILENCE_MS` (default 0, off). A stalled feed sends nothing, so its last
message still looks on time; only the silence check catches it before the backlog arrives.

A feed that just recovered often breaches again: in the server's PM lag (Dec 17-19), 42% of
on-time messages in the first 0.25 s after a breach were followed by another breach within
1 s, 18% at 1-2 s and none after 2 s. So after any breach the feed stays counted as behind
for `PAPER_FEED_COOLDOWN_FACTOR` (default 3) × the worst breach of the run, at least
`PAPER_FEED_COOLDOWN_MIN_MS` (300) and at most `PAPER_FEED_COOLDOWN_MAX_MS` (2000): a
260 ms lag holds about 0.8 s, anything past about 670 ms the full 2 s. Breaches within 5 s
of each other are one run. A silent gap counts by its length, except one across a change of
watched markets (a 15-minute rollover). Refusals read `pm feed settling: … ms left after …`;
the heartbeat's `feed_breaches` counts breaches since start, and factor 0 turns the hold off.
Feed-behind refusals, like stale-book ones, are left out of the refused expected total.

The Polymarket US book feed is read over `PM_WS_CONNECTIONS` sockets (default 2), the second
opened `PM_WS_STAGGER_S` (default 3) seconds after the first. Polymarket batches updates per
socket, so each socket misses some states the other gets, and each is first about half the
time: in an 8-hour test the merged feed saw a state 11 ms sooner on average, and 50–90 ms
sooner at the 90th–99th percentile. Every socket keeps its own books; the monitor gets one
shared book per market, which takes a socket's state only if its `transactTime` (nanoseconds)
is newer than the one applied. Duplicates and late older states are dropped, so feed lag, gaps
and silence count each state once. One socket reconnecting leaves the shared books alone; they
go unsynced only while every socket is down. The heartbeat logs `pm_ws_first` (states each
socket delivered first, `A:n B:m`) and `pm_ws_dropped`. Set `PM_WS_CONNECTIONS=1` for one socket.

To compare two entry ages on the same signals, set `PAPER_SHADOW_MIN_SIGNAL_AGE_S` (0, off, by
default). A second paper trader then gets every edge right after the first and enters at that
age instead, with its own simulated cash, budgets and caps, journal (`paper_trades_shadow`) and
halt file (`data/HALT.shadow`). Simulated orders only read the books, so neither trader changes
what the other fills. The status adds one `shadow at ... s entry` line with its trades and
net since restart, and `trades --shadow --hours N` prints its full summary. Shadow trades are
not settled or copied to Supabase; compare the two by journal net.

`trades --paper` prints trades by status, net profit (locked on hedged contracts minus unwind
losses) against what the signals expected, second-leg completion (the go-live bar is 90%) and
median acknowledgement times.

Each heartbeat also reports processing cost for the last minute: `loop_lag_ms_max` and
`loop_lag_ms_p99` (how late a 10 ms probe woke up, which is delay added to any order sent then),
`cpu_ms` (all CPU used), `book_ms` / `book_us_avg` / `book_ms_max` (time handling book updates,
pricing included; `cpu_ms` minus `book_ms` is mostly stream decoding). Each 5-minute refresh logs
`monitor.refresh_timing` with every step in milliseconds and `blocking_ms`, the steps that hold
the event loop (`fetch_ms` is mostly network waiting and does not).

## Survival recording (research only)

```bash
SURVIVAL_ENGINE=on uv run moneymaker monitor --scope crypto --match "btc|bitcoin|eth|sol|xrp"
uv run moneymaker survival-bench --hours 24      # monitor cost with recording on vs off
uv run moneymaker survival-storage               # rows and bytes of the recording tables
uv run moneymaker survival --days 7              # latest fit per group and prediction calibration
```

With `SURVIVAL_ENGINE=on`, the monitor records the top `SURVIVAL_BOOK_DEPTH` (5) levels of both
books for every 15-minute episode, from its open until 2.6 s after it ends (at most
`SURVIVAL_RECORD_AGE_S` (30) s plus 2.6 s), into `pair_ticks`, for the threshold research in
[docs/SURVIVAL.md](docs/SURVIVAL.md). Each pair's book states are written once even when its
episodes overlap. Episodes that end within `SURVIVAL_KEEP_MIN_S` (0.25 s) keep their rows only
for a `SURVIVAL_SHORT_SAMPLE` (10%) sample; the rest are listed in `episode_recordings` as
`skipped`. A pair keeps at most one row per `SURVIVAL_TICK_MS` (10 ms) slot, the latest state
in it, plus the states at each episode's open and close. Rows recorded before the per-pair
tape are in `episode_ticks`, one copy per episode. It also
refits Kaplan-Meier survival curves of 15-minute episodes every hour and, for each open one at
fixed ages, records the predicted chance it lasts the PM leg (0.25 s) and both legs (0.35 s)
next to what actually happened.
`alternate` switches recording on and off every `SURVIVAL_ALTERNATE_MIN` (60) minutes, so
`survival-bench` can compare the two. Rows go through a bounded queue to a writer thread with
its own SQLite connection, and none of this changes what the monitor or paper trader do. The
recording tables stay local and are not copied to Supabase.

## Research box (Mac mini)

The mini no longer trades. It pulls the server's recorded data every night and keeps all of it, for
replays, survival fits, threshold searches and reports ([docs/RESEARCH.md](docs/RESEARCH.md)).

```bash
uv run moneymaker research-pull            # copy the server's new rows into data/research.db and check
uv run moneymaker research-pull --check    # only compare the local copy with the server's row counts
scripts/install_launchd.sh research install   # nightly job at 07:00 (research-nightly); research status / uninstall
```

```bash
uv run moneymaker replay --age 0.05                     # replay the last 7 days entering at 0.05 s
uv run moneymaker replay --age 0.05 --latency p90 --fill-lag p90   # pessimistic timing
uv run moneymaker replay --strategy age_edge --age 0.03 --min-cents 2 --leg1-extra-cents 1
```

`replay` runs every recorded 15-minute episode in the window through the executor's rules (PM leg,
Kalshi hedge at break-even with two +3¢ retries, unwind at bid − 5¢, half of each level), with latency
drawn from the hourly probes and the PM fill read where the order met the book (send + half the round
trip + the taped feed lag; `--fill-model paper` reads it at the ack, as paper trading does). It first
replays the window's real paper trades with their own latencies and prints how many agree, then prints
trades, hedge rate, one-sided fills, net and $/day, with and without the last 3 minutes before close,
and stores the run in `replay_runs` / `replay_results`. Short episodes kept only for a sample count
1 / sample share.

```bash
uv run moneymaker research-survival        # share of 15-minute episodes still open at each age
uv run moneymaker research-search          # $/day at every entry age 0-1 s, 90% ranges, a*, test verdict
uv run moneymaker research-stress          # current age and a* under slow orders, lagging feeds, thin books...
```

`research-search` replays the last `RESEARCH_WINDOW_DAYS` (7) at every age from 0.00 to 1.00 s and
shows $/recorded day with a 90% range from resampling whole market-close windows, and the same for the
difference from the paper trader's current age. It picks a* on the oldest 70% of recorded time as the
age whose worst nearby 5th percentile (within ±`RESEARCH_SMOOTH_S`, 0.03 s) is highest, and calls it
supported only if it still beats the current age at the 5th percentile on the newest 30%.
`research-nightly` runs pull, survival, search, stress and `research-report`, stores each in
`research.db`, writes `data/reports/YYYY-MM-DD/index.html` (open it in a browser; charts show values
on hover) and sends a short headline by ntfy. `uv run moneymaker research-report` rebuilds today's page
from the stored runs.

The pull runs `src/moneymaker/research/export_script.py` on the server over `ssh $RESEARCH_SSH_HOST`
(default `ashburn`, key without passphrase), as `RESEARCH_SERVER_USER`, reading
`RESEARCH_SERVER_DB` in one read transaction; nothing is deployed there. After merging, the mini must
hold exactly the server's row count in each table's id range, or the run fails; two failed runs in a
row send an urgent ntfy. Runs are logged in the `research_pulls` table.

## Online copy (Supabase)

`moneymaker sync` copies new episodes, paper and live trades, and each status summary to a
Supabase Postgres database; the launchd job `com.moneymaker.sync` runs it every 5 minutes and
does nothing until `SUPABASE_DB_URL` is set. The mini's SQLite database stays the source of
truth: rows copy by local id with inserts that skip rows already there, so a failed or repeated
run never loses or duplicates anything, and three failed runs in a row send an urgent ntfy alert.

One-time setup:
1. Supabase → Account → Security: turn on two-factor login.
2. Make a password for the writer account on the mini:
   `python3 -c "import secrets; print(secrets.token_urlsafe(32))"`.
3. Supabase → SQL Editor: paste `deploy/supabase/schema.sql`, replace
   `REPLACE_WITH_A_LONG_RANDOM_PASSWORD` with that password **in the editor only**, and run it.
   It creates the private `moneymaker` schema (not served by Supabase's auto-generated API),
   the tables with row-level security, and `mm_writer`, which can only insert rows.
4. Supabase → **Connect** → Session pooler: copy the connection string, change the username
   from `postgres.<ref>` to `mm_writer.<ref>`, and put the writer password in place of
   `[YOUR-DATABASE-PASSWORD]`. Add it to the mini's `.env` as `SUPABASE_DB_URL=...` (never to
   git or chat).
5. On the mini: `uv run moneymaker sync --check` (should say it connected over TLS), then
   `uv run moneymaker sync` for the first copy and `scripts/install_launchd.sh install`.

After pulling a version that adds tables or columns, rerun `deploy/supabase/schema.sql` in the
SQL editor (it only adds what is missing) before restarting the monitor and sync, or the sync
fails on the new columns until you do.

Browse it from any computer in Supabase's Table Editor: pick schema `moneymaker`. The database
accepts logins from any IP, so the writer password and your Supabase login are what protect it.

## Running on a Mac mini

The Mac mini is the main host. It runs three LaunchAgents, started at login:
`com.moneymaker.monitor` (restarted if it exits), `com.moneymaker.backup` (nightly snapshot) and
`com.moneymaker.healthcheck` (heartbeat check every minute). AI discovery is **not** scheduled:
run `uv run moneymaker match --scope crypto --match "btc|bitcoin|eth|sol|xrp"` by hand when you
want to look for new templates, then `moneymaker review` to grade them; the monitor picks up new
approvals at its next refresh.

**One main copy of `data/matches.db`.** Once the mini runs, it holds the main database: grade
pairs (`review`) and run `match` there, locally or over SSH. Do not keep writing a separate
`data/matches.db` on the laptop; the two would diverge with no way to merge them.

1. **Keep it awake and running.** System Settings → Energy: turn on *Prevent automatic sleeping
   when the display is off* and *Start up automatically after a power failure* (or
   `sudo pmset -a sleep 0 disksleep 0 autorestart 1`). Turn on automatic login for the user that
   runs the agents (System Settings → Users & Groups), since LaunchAgents only start in a
   logged-in session. Use wired ethernet, and put the mini on a UPS before it trades.
2. **No surprise reboots.** System Settings → General → Software Update → Automatic Updates:
   turn off *Install macOS updates* (keep security responses and system files on if you like)
   and install updates yourself when nothing is running.
3. **FileVault.** With FileVault on, automatic login is disabled and the mini waits at the unlock
   screen after every reboot, so the agents stay down until someone logs in. Either keep
   FileVault on and log in after reboots (use `sudo fdesetup authrestart` for planned restarts),
   or turn it off and accept that the keys below sit unencrypted on disk.
4. **Remote access (optional).** To grade pairs or pull backups from the laptop, turn on
   System Settings → General → Sharing → *Remote Login* for your user only, with key-based SSH.
   Keep it reachable on your home network or over [Tailscale](https://tailscale.com); do not
   forward port 22 on your router.
5. **Install.** Install [uv](https://docs.astral.sh/uv/) (it lands in `~/.local/bin`), clone the
   repo to `~/personal/MoneyMaker` and run `uv sync`. Copy these from your laptop, which are not
   in git:
   - `.env` (API keys; add `MONITOR_PING_URL`, see step 8), `chmod 600`,
   - `secrets/kalshi.pem` (`chmod 600`),
   - `data/matches.db`, your decisions and templates. Copy a consistent snapshot with
     `sqlite3 data/matches.db ".backup /tmp/matches.db"` and move that file, not the live
     `-wal` / `-shm` files.
6. **Start.** `scripts/install_launchd.sh install` writes the three plists to
   `~/Library/LaunchAgents` with this repo's path and starts them with
   `launchctl bootstrap gui/$UID`. `scripts/install_launchd.sh render DIR` only writes them to
   DIR for inspection.
7. **Backups.** `com.moneymaker.backup` snapshots `data/matches.db` at 03:17 into
   `data/backups/matches-<UTC>.db.gz`, checks each with `pragma integrity_check` and keeps the
   newest 14. These stay on the mini, so copy one off it regularly from the laptop:
   `scripts/pull_backup.sh --mac you@<mini>.local` snapshots, copies and verifies it into
   `data/backups/`. To restore, `scripts/install_launchd.sh uninstall`, `gunzip -c` the snapshot
   over `data/matches.db`, delete any `matches.db-wal` / `-shm`, and install again.
8. **Liveness alerts.** The monitor writes `data/monitor.heartbeat` every minute and
   `com.moneymaker.healthcheck` GETs `MONITOR_PING_URL` from `.env` only while that heartbeat is
   under 3 minutes old. Point it at a dead-man's-switch check (for example a free
   [healthchecks.io](https://healthchecks.io) check with a 1-minute period and a few minutes'
   grace) so you are emailed when pings stop, whether the monitor wedged, crashed, or the mini
   lost power or network. Each ping is a `POST` carrying `data/status.txt`, which the monitor
   rewrites every 5 minutes: today's opportunity episodes and, with `AUTO_TRADING=paper`, the
   last 24 hours of paper trades (count by status, net vs expected, second-leg completion, and
   one line per capital class).
   Open the check on healthchecks.io and click an entry under **Events** to read it.
   **Phone updates.** Install the free [ntfy](https://ntfy.sh) app, make up a long random topic
   (e.g. from `python3 -c "import secrets; print('mm-' + secrets.token_urlsafe(18))"`), subscribe
   to it in the app, and add `NTFY_TOPIC=<that topic>` to `.env`. Anyone who knows the topic
   can read it, so treat it as a password; messages hold only counts and profits. Then
   `uv run moneymaker notify-test` sends a test and, after `scripts/install_launchd.sh install`,
   the monitor pushes the status summary (opportunities, paper trades, worst event-loop delay)
   once at start and every `NOTIFY_EVERY_HOURS` (default 2), followed by that interval's
   trades, best net first (up to 15, kept under ntfy's 4 KB limit): average fill prices, the
   per-contract edge after fees, contracts traded against those available, and net against
   expected. It also sends an urgent alert whenever
   `data/HALT` or `data/HALT.paper` appears. At 8am local time the `com.moneymaker.daily` agent
   sends the 24-hour summary (`moneymaker daily-report`, add `--send` to push it): settled
   profit, locked against expected, each capital class, refusals by reason, feed and latency
   probe health, and up to three suggestions.
9. **Check.** `scripts/install_launchd.sh status` shows each agent's state, the heartbeat age
   and the newest snapshots. Logs go to `data/logs/monitor-YYYY-MM-DD.log` and
   `data/logs/launchd-<job>.log`, daily summaries to
   `data/logs/opportunities-YYYY-MM-DD.{json,md}`, and `uv run moneymaker opportunities` prints
   the last 24 hours.
10. **Update.** `git pull && uv sync && scripts/install_launchd.sh install` restarts the agents
    on the new code. `scripts/install_launchd.sh uninstall` stops and removes them.

`scripts/run_job.sh <command> [args...]` runs any `moneymaker` command the same way the agent does,
appending to `data/logs/<command>-YYYY-MM-DD.log`.

## Running on a VPS (Oracle Cloud Always Free)

An alternative to the Mac mini; run only one of the two.

The monitor runs as the systemd service `moneymaker-monitor` under a dedicated `moneymaker` user,
starts at boot without anyone logging in and restarts 30 s after it exits. Its output goes to
journald; daily summaries still go to `data/logs/opportunities-YYYY-MM-DD.{json,md}`. AI
discovery (`moneymaker match`) is not scheduled, as on the Mac mini.

**One main copy of `data/matches.db`.** Once the VM runs, it holds the main database: grade pairs
(`review`) and run `match` there over SSH. Do not keep writing a separate `data/matches.db` on the
laptop; the two would diverge with no way to merge them.

1. **Create the VM.** Sign up with **US East (Ashburn)** as the home region (Always Free resources
   only exist in the home region). Compute → Instances → Create instance: image **Canonical Ubuntu
   24.04** (aarch64), shape **VM.Standard.A1.Flex** with **2 OCPU / 12 GB** (inside the free
   4 OCPU / 24 GB), a public subnet with a public IPv4 address, and paste your SSH public key
   (`~/.ssh/id_ed25519.pub`). If A1 reports *Out of host capacity*, retry later or in another
   availability domain, or fall back to the AMD **VM.Standard.E2.1.Micro** (x86_64, 1 GB RAM; add a
   swap file before `uv sync`). Oracle may reclaim Always Free instances that stay nearly idle for 7
   days; upgrading the account to Pay As You Go (still free within the limits) avoids that.
2. **Lock it down.** Log in with `ssh ubuntu@<public-ip>`.
   - In the VCN's security list (Networking → Virtual cloud networks → subnet → security list),
     restrict the TCP 22 ingress rule's source from `0.0.0.0/0` to `<your-ip>/32`, or install
     [Tailscale](https://tailscale.com/kb/1031/install-linux) and remove the port 22 rule
     altogether. Add no other ingress rules: the monitor only makes outbound connections.
   - Keys only. This is a manual step: keep a second SSH session open while you do it, and test a
     fresh login before closing it, or you can lock yourself out. Create
     `/etc/ssh/sshd_config.d/99-hardening.conf` with
     ```
     PasswordAuthentication no
     KbdInteractiveAuthentication no
     PermitRootLogin no
     ```
     then `sudo sshd -t && sudo systemctl reload ssh`.
   - Security updates: `sudo apt install unattended-upgrades && sudo dpkg-reconfigure -plow
     unattended-upgrades` (enabled by default on Ubuntu cloud images; this confirms it).
   - Optional: `sudo timedatectl set-timezone America/New_York` so the daily files roll over at
     local midnight rather than UTC.
3. **Get the code onto the VM.** Either way, `setup_vps.sh` places it at
   `/home/moneymaker/MoneyMaker`.
   - *Deploy key* (lets `update` run `git pull`): copy just the script, then install from the SSH
     URL. The first run creates `/home/moneymaker/.ssh/id_ed25519` and prints its public key; add it
     on GitHub under the repo's Settings → Deploy keys with write access **off**, then rerun the
     same command.
     ```bash
     scp scripts/setup_vps.sh ubuntu@<ip>:
     ssh ubuntu@<ip> sudo bash setup_vps.sh install git@github.com:<you>/MoneyMaker.git
     ```
   - *rsync from the laptop* (no GitHub access from the VM):
     ```bash
     rsync -a --exclude .venv --exclude data --exclude .env --exclude secrets ./ ubuntu@<ip>:MoneyMaker/
     ssh ubuntu@<ip> sudo MoneyMaker/scripts/setup_vps.sh install MoneyMaker --move
     ```
     Without `--move` the checkout is copied instead.

   `install` installs git, curl, sqlite3 and rsync, creates the `moneymaker` user, installs uv for
   it, runs `uv sync`, creates `data/logs` and `secrets` (mode 700), writes
   `/etc/systemd/system/moneymaker-monitor.service` and enables it. It starts the service only
   once `.env` exists. It is safe to rerun. To change the monitor arguments, run it as
   `sudo MONITOR_ARGS='--scope crypto --match btc|eth' scripts/setup_vps.sh install`, or add an
   `Environment="MONITOR_ARGS=..."` override with `sudo systemctl edit moneymaker-monitor`.
4. **Copy the files that are not in git.** From the laptop, with a consistent database snapshot:
   ```bash
   sqlite3 data/matches.db ".backup /tmp/matches.db"
   scp .env secrets/kalshi.pem /tmp/matches.db ubuntu@<ip>:
   ```
   Then on the VM (stop the service first if it is already running):
   ```bash
   R=/home/moneymaker/MoneyMaker
   sudo install -m 600 -o moneymaker -g moneymaker ~/.env $R/.env
   sudo install -m 600 -o moneymaker -g moneymaker ~/kalshi.pem $R/secrets/kalshi.pem
   sudo install -m 600 -o moneymaker -g moneymaker ~/matches.db $R/data/matches.db
   rm ~/.env ~/kalshi.pem ~/matches.db
   sudo $R/scripts/setup_vps.sh restart
   ```
   Keep `KALSHI_PRIVATE_KEY_PATH=./secrets/kalshi.pem` in `.env`; the service runs from the repo.
5. **Operate it** (`S=/home/moneymaker/MoneyMaker/scripts/setup_vps.sh`):
   - `sudo $S status`: service state, timers, heartbeat age, recent snapshots and the last 20
     journal lines; `sudo $S logs` follows them.
   - Opportunities and grading, as the service user:
     ```bash
     sudo -u moneymaker -H bash -lc 'cd ~/MoneyMaker && uv run moneymaker opportunities --hours 24'
     sudo -u moneymaker -H bash -lc 'cd ~/MoneyMaker && uv run moneymaker review'
     ```
     From the laptop, prefix with `ssh -t ubuntu@<ip>`.
   - `sudo $S update` runs `git pull`, `uv sync` and restarts; with the rsync setup, rsync the
     laptop checkout to `~/MoneyMaker` again and run `sudo $S update ~/MoneyMaker` (keeps `.env`,
     `secrets`, `data` and `.venv`).
   - `sudo $S restart`; `sudo systemctl stop moneymaker-monitor` stops it until the next boot;
     `sudo $S uninstall` stops, disables and removes the units but keeps the repo and data.
6. **Backups.** `moneymaker-backup.timer` snapshots `data/matches.db` nightly at about 03:17 into
   `data/backups/matches-<UTC>.db.gz`, checks each snapshot with `pragma integrity_check` and
   keeps the newest 14 (`MONEYMAKER_BACKUP_KEEP` via `sudo systemctl edit moneymaker-backup`).
   `sudo $S backup` takes one now. These stay on the VM, so also copy one off it regularly
   from the laptop: `scripts/pull_backup.sh ubuntu@<ip>` snapshots, copies and verifies it into
   `data/backups/`. To restore, stop the service, `gunzip -c` the snapshot over
   `data/matches.db` as the `moneymaker` user, delete any `matches.db-wal` / `-shm`, and restart.
7. **Liveness alerts.** The monitor writes `data/monitor.heartbeat` every minute.
   `moneymaker-healthcheck.timer` runs `scripts/healthcheck.sh` every minute, which GETs
   `MONITOR_PING_URL` from `.env` only while the heartbeat is under 3 minutes old and the
   service is active. Point it at a dead-man's-switch check (for example a free
   [healthchecks.io](https://healthchecks.io) check with a 1-minute period and a few minutes'
   grace) so you are emailed when pings stop, whether the monitor wedged, crashed or the VM
   disappeared. Without `MONITOR_PING_URL` the check still runs and logs, but nothing alerts.

## Tests

```bash
uv run pytest && uv run ruff check src tests
```
