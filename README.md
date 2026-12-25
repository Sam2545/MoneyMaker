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

The monitor reruns `match-templates` at each 15-minute rollover and every 15 minutes (`--match-min`), streams both legs of every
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

`moneymaker latency-probe` (the server's hourly `moneymaker-probe` timer, the only scheduled job
with `LIVE_TRADING=true`) places 10 resting 1-contract $0.01 buys per venue, one at a time,
in a long-dated market, on whichever side has the dearer best ask (at least $0.05), and
cancels each. Each venue is probed separately. It stores one row per
venue in `latency_probes` (median, mean and max order round trip) with the median rounded up to
the next 50 ms. On each refresh the monitor sets that venue's paper delay from its newest row
under 6 hours old; otherwise it keeps the `PAPER_*_LATENCY_MS` settings, and the status ping
shows whether the delay was probed or came from settings. Only a cancel that fails sends a
phone alert (urgent); other failures are logged and the venue keeps its previous delay.

Paper delays follow the live bot's own orders, recomputed on every refresh
(`latency_probe.paper_delays`). Each live order records when it was sent, when the venue says it
acted on it (`legN_book`, from the execution time in the venue's reply) and when the reply
arrived, in the `trades` table's `detail.timings`. A paper order fills against the book at its
book moment and answers at its reply moment, so the second leg starts when it really would.
Polymarket can publish a move a few hundred milliseconds after it happened, so the book paper
has at its book moment may already be out of date on Polymarket's side. For
`PAPER_PM_CLOCK_CHECK_S` (2 s) after each Polymarket buy, paper keeps the latest book state
Polymarket stamped at or before the order arrived, including updates that reach us late, then
refills the order against it (`PAPER_PM_FILL_DELAY_MS` later than that, if set: the PM fill delay
`research-calibrate` fits on live attempts; default 0). A trade that check would not have filled is
rewritten as a no fill
(a partial one is scaled down), with the check and what paper first recorded in `detail.pm_clock`.
The live buys of the last 7 days that carry a book time count (unwinds are sells and are left
out; orders before 2026-12-22's move to Polymarket's /v2 endpoint have none and drop out). With
20 or more for a venue, paper draws (book, reply) pairs from the newest 200. With fewer, it
draws replies from the recent probe times plus a gap (live median minus 7-day probe median once
there are 5 live orders, otherwise 0) and fills a return time before each reply (live median of
reply minus book, otherwise 35 ms for Polymarket and 8 ms for Kalshi). The
`monitor.paper_latency_samples` log line gives the source, gap, return time and live count.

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

With `AUTO_TRADING=paper` (in the server's `.env`) the monitor hands every live edge
to the executor once its episode has lasted `PAPER_MIN_SIGNAL_AGE_S` (default 2 s), at most once
per episode and one trade at a time per market. With `PAPER_WAIT_MIN_EDGE=true` (paper and live)
an edge past its entry age but under the 1 c minimum is passed over without using up its
episode, which trades if it later reaches 1 c; otherwise it is sent, refused and the episode is
spent (745 live refusals Dec 22-24). Orders go to simulated venues that wait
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

The Polymarket US book feed is read over `PM_WS_CONNECTIONS` sockets (default 6), each opened
`PM_WS_STAGGER_S` (default 3) seconds after the one before. Reconnects keep that spacing: every
connect takes the next slot at least `PM_WS_STAGGER_S` after the last, so when Polymarket restarts
a server and drops several sockets in the same second (code 1001, "server shutting down"; 35 drops
over Dec 21-24, often two at once), the first reconnects after its backoff and the rest follow
3 s apart instead of all reconnecting together. Polymarket batches updates per
socket, so each socket misses some states the other gets, and each is first about half the
time: in an 8-hour test the merged feed saw a state 11 ms sooner on average, and 50–90 ms
sooner at the 90th–99th percentile. Every socket keeps its own books; the monitor gets one
shared book per market, which takes a socket's state only if its `transactTime` (nanoseconds)
is newer than the one applied. Duplicates and late older states are dropped, so feed lag, gaps
and silence count each state once. One socket reconnecting leaves the shared books alone; they
go unsynced only while every socket is down. The heartbeat logs `pm_ws_first` (states each
socket delivered first, `A:n B:m`) and `pm_ws_dropped`. Set `PM_WS_CONNECTIONS=1` for one socket.
On 2026-12-24 (two runs, 6 and 8 sockets, ~21k states) sockets fell into groups that each got a
different ~57% of Polymarket's states, apparently separate backends. Time until a state at least
as new as each one arrived, median / p99: 1 socket 112-117 / 238-259 ms, 2 sockets 94-98 /
208-220, 4 sockets 78-85 / 186-202, 6 sockets 74-80 / 177-194, 8 sockets 76 / 188 (measured from
the mini, so only the differences carry over). Hence 6; the duplicates cost little to drop.

Kalshi's book feed can come from a relay, `moneymaker kalshi-relay` (unit
`moneymaker-kalshi-relay`, on the system CPUs). It reads Kalshi over `KALSHI_RELAY_CONNECTIONS`
(default 6) connections with picows, follows per market whichever connection is freshest, and
hands each change once to the monitor and live trader over a Unix socket
(`KALSHI_RELAY_SOCKET`, `data/kalshi-relay.sock`); `KALSHI_WS_CLIENT=relay` reads it. A change
goes as Kalshi's own delta when the reader's book can take it, otherwise as the whole book
(13 of 56k messages in a 30 s check). A new market set starts beside the old one and is served
once one connection has every market, so a rollover never leaves a kept market without a book.
While the relay is down or silent for 3 s, a reader falls back to one direct connection and
switches back once the relay has all its markets again; stopping the relay never stops trading.
Why a separate process: in the trading process 6 connections stalled the loop 10-34 ms, 15
times in 2 minutes, because the websocket library spends about 35 µs on each message, 6 times
over. In a server benchmark (2-minute runs, alternated) a reader on one direct connection used
8.6-8.7% of a core with loop delays up to 9-10 ms; a relay reader used 3.4-4.0% with none over
5.2 ms, and a hand-over took a median 41 µs. Over 6 connections the share of moments with the
freshest connection more than 150 ms behind falls from 1.22% on one connection to 0.59% (a
4.8M-message recording, averaged over connection choices). The default, `websockets`, reads one
direct connection (`KALSHI_WS_CONNECTIONS` more in-process, not recommended). On the server
both traders read the relay since 2026-12-25 05:15 UTC (a `kalshi-relay.conf` drop-in on each
unit). In the first half hour the live loop's worst minute was 5 ms (1 connection: 10-19 ms),
with no stalls, and relay and direct books agreed in all 11k settled comparisons.

To compare two entry ages on the same signals, set `PAPER_SHADOW_MIN_SIGNAL_AGE_S` (0, off, by
default). A second paper trader then gets every edge right after the first and enters at that
age instead, with its own simulated cash, budgets and caps, journal (`paper_trades_shadow`) and
halt file (`data/HALT.shadow`). Simulated orders only read the books, so neither trader changes
what the other fills. The status adds one `shadow at ... s entry` line with its trades and
net since restart, and `trades --shadow --hours N` prints its full summary. Shadow trades are
not settled; compare the two by journal net.

`trades --paper` prints trades by status, net profit (locked on hedged contracts minus unwind
losses) against what the signals expected, second-leg completion (the go-live bar is 90%) and
median acknowledgement times.

Each heartbeat also reports processing cost for the last minute: `loop_lag_ms_max` and
`loop_lag_ms_p99` (how late a 10 ms probe woke up, which is delay added to any order sent then),
`cpu_ms` (all CPU used), `book_ms` / `book_us_avg` / `book_ms_max` (time handling book updates,
pricing included; `cpu_ms` minus `book_ms` is mostly stream decoding). Each refresh logs
`monitor.refresh_timing` with every step in milliseconds, each step's worst event loop stall
(`*_lag_ms`), the time it waited for live trades (`wait_*_ms`), and `blocking_ms`, the steps that
hold the event loop (`fetch_ms` is mostly network waiting). Each trade's journal `timings` hold
`start_delay` (edge seen to trade start) and `loop_lag_max` (worst stall while it ran). Survival
refits run in a separate low-priority process, so they no longer stall the loop. The live and
dry-run journals write refusals and no fills on a thread and only rows that filled on the loop.
Polymarket allows 5 requests a second (burst 5) for orders and reads together; reads leave 2 of
them for orders, and an order goes ahead of reads waiting, so a position check (3 reads) never
delays one. Settlement's
database work and the dry-run cash recount run on worker threads (`settle_paper_ms`,
`settle_live_ms`, `recount_ms`), the daily summary and phone status file are timed apart
(`summary_ms`, `status_ms`), and the monitor lowers Python's thread switch interval to 1 ms so
a worker thread hands the interpreter back to the event loop within about a millisecond.

## Live trading (stages, docs/LIVE.md)

`AUTO_TRADING=dry-run` runs a live trader beside the paper trader. It makes the paper trader's
decisions against the real balances and positions, and builds and signs each real order but only
logs it. `AUTO_TRADING=live` sends real orders, up to three trades at once, under the `LIVE_*` limits.
Both check the venues' positions against the bot's fills every 30 s and halt on a difference. They
alert the phone after every trade with each venue's cash left, on every halt, when a venue's cash limits trades, and when its cash will run out
within 5 days.

```bash
uv run moneymaker trades --dry --hours 6 --twins    # dry-run trades beside their paper twins
uv run moneymaker trades --hours 24 --twins         # live trades beside their paper twins
```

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
its own SQLite connection, and none of this changes what the monitor or paper trader do.

## Research box (Mac mini)

The mini no longer trades. It pulls the server's recorded data every night and keeps all of it, for
replays, survival fits, threshold searches and reports ([docs/RESEARCH.md](docs/RESEARCH.md)).

```bash
uv run moneymaker research-pull            # copy the server's new rows into data/research.db and check
uv run moneymaker research-pull --check    # only compare the local copy with the server's row counts
scripts/install_launchd.sh install   # nightly job at 07:00 (research-nightly); also status / uninstall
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
uv run moneymaker research-calibrate       # PM fill delay that makes the replay fill as often as live
uv run moneymaker research-survival        # share of 15-minute episodes still open at each age
uv run moneymaker research-search          # $/day at every entry age 0-1 s, 90% ranges, a*, test verdict
uv run moneymaker research-stress          # current age and a* under slow orders, lagging feeds, thin books...
```

`research-search` replays the last `RESEARCH_WINDOW_DAYS` (7) at every age from 0.00 to 1.00 s and
shows $/recorded day with a 90% range from resampling whole market-close windows, and the same for the
difference from the paper trader's current age. It picks a* on the oldest 70% of recorded time as the
age whose worst nearby 5th percentile (within ±`RESEARCH_SMOOTH_S`, 0.03 s) is highest, and calls it
supported only if it still beats the current age at the 5th percentile on the newest 30%.
`research-nightly` runs pull, calibrate, survival, search, stress and `research-report`, stores each in
`research.db`, writes `data/reports/YYYY-MM-DD/index.html` (open it in a browser; charts show values
on hover) and sends a short headline by ntfy. `uv run moneymaker research-report` rebuilds today's page
from the stored runs.

The pull runs `src/moneymaker/research/export_script.py` on the server over `ssh $RESEARCH_SSH_HOST`
(default `ashburn`, key without passphrase), as `RESEARCH_SERVER_USER`, reading
`RESEARCH_SERVER_DB` in one read transaction; nothing is deployed there. After merging, the mini must
hold exactly the server's row count in each table's id range, or the run fails; two failed runs in a
row send an urgent ntfy. Runs are logged in the `research_pulls` table.

`scripts/run_job.sh <command> [args...]` runs any `moneymaker` command the way the nightly job does,
appending to `data/logs/<command>-YYYY-MM-DD.log`.

## Running on the server (VPS)

The server runs the monitor and every scheduled job; the Mac mini only does research (above).
The steps below use Oracle Cloud Always Free as the example host.

The monitor runs as the systemd service `moneymaker-monitor` under a dedicated `moneymaker` user,
starts at boot without anyone logging in and restarts 30 s after it exits. Its output goes to
journald; daily summaries still go to `data/logs/opportunities-YYYY-MM-DD.{json,md}`. AI
discovery is not scheduled: run `uv run moneymaker match --scope crypto --match "btc|bitcoin|eth|sol|xrp"`
by hand when you want to look for new templates, then `moneymaker review` to grade them; the
monitor picks up new approvals at its next refresh.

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
   it, runs `uv sync`, creates `data/logs` and `secrets` (mode 700), writes the monitor service
   and the backup, healthcheck, probe and daily timers from `deploy/` to `/etc/systemd/system`
   and enables them. It starts them only once `.env` exists. It is safe to rerun. To change the monitor arguments, run it as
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
   Each ping is a `POST` carrying `data/status.txt`, which the monitor rewrites every 5 minutes:
   today's opportunity episodes and, with `AUTO_TRADING=paper`, the last 24 hours of paper
   trades. Open the check on healthchecks.io and click an entry under **Events** to read it.
8. **Phone updates.** Install the free [ntfy](https://ntfy.sh) app, make up a long random topic
   (e.g. from `python3 -c "import secrets; print('mm-' + secrets.token_urlsafe(18))"`), subscribe
   to it in the app, and add `NTFY_TOPIC=<that topic>` to `.env`. Anyone who knows the topic
   can read it, so treat it as a password; messages hold only counts and profits.
   `uv run moneymaker notify-test` sends a test. The monitor pushes the status summary once at
   start and every `NOTIFY_EVERY_HOURS` (default 2), followed by that interval's trades, best
   net first (up to 15, kept under ntfy's 4 KB limit), and an urgent alert whenever `data/HALT`
   or `data/HALT.paper` appears. `moneymaker-daily.timer` sends the 24-hour summary
   (`moneymaker daily-report --send`) at 8am Pacific: settled profit, locked against expected,
   each capital class, refusals by reason, feed and latency probe health, and up to three
   suggestions.
9. **Order probe.** `moneymaker-probe.timer` runs `moneymaker latency-probe --orders 10` every
   hour with `LIVE_TRADING=true` set in that unit only (see Latency probe above). Read its
   results with `sudo journalctl -u moneymaker-probe -n 20`.

## Tests

```bash
uv run pytest && uv run ruff check src tests
```
