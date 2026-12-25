# Live trading (plan and design)

The live trader is the paper trader with real orders. It makes the same decisions on the same edges
(entry age, late-window age, feed gate, minimum edge), sends them through the executor
([DESIGN.md](DESIGN.md) §7.1) and runs beside the paper trader, so every live trade has a paper twin
to compare against. It is built in `execution/live.py` and attached by `attach_live_trader` in
`monitor.py`.

Nothing here moves money between accounts. The bot tells you when to.

## 1. Status and decisions

| Date (UTC) | Decision |
|---|---|
| 2026-12-21 | Start real-money trading in stages (section 2), stage 0 first. |
| 2026-12-22 | Stage 1 exit counts filled trades (25-30), not all attempts: live fills about 3 times in 10 hours, most attempts are no-fills that move no money, and 100 trades would take weeks. Live is compared with paper after its PM clock check. The stage 2 `.env` is written out in section 8 and not applied. |
| 2026-12-21 | Keep a short dry-run (a few hours) before stage 1. Paper already shows the decisions; dry-run checks what paper never runs: real order bodies and signing, sizing against real balances, and the position check against the real accounts. |
| 2026-12-21 | Phone alerts when a venue's cash runs low. Over Dec 15-21 paper, Kalshi lost about $7/day at 10 contracts while PM gained about $19/day (Kalshi usually holds the cheap side, which usually loses), so cash drifts one way, not randomly. |
| 2026-12-21 | Fees: real fills since Dec 3 match PM theta 0.0695 (API orders) and Kalshi 0.07 at $0.0001 rounding. Set `PM_FEE_THETA=0.0695`, `FEES_VERIFIED=true` at deploy (section 5). |
| 2026-12-21 19:25 | Stage 0 dry-run deployed on the server: `AUTO_TRADING=dry-run`, `LIVE_MAX_CONTRACTS=10`, `LIVE_MAX_PAIR_NOTIONAL=20`, `LIVE_MAX_UNHEDGED_NOTIONAL=10` (paper's sizes; the $5 default unhedged cap would refuse most 10-contract first legs), `PM_FEE_THETA=0.0695`, `FEES_VERIFIED=true`. Virtual cash starts from the real balances (Kalshi $9.90, PM $16.18). Old `.env`: `/home/moneymaker/env.bak-20261221-dryrun`. |
| 2026-12-21 | Trades run in parallel, up to 3 at once. Over Dec 15-21, paper trades that began within 1.5 s of another attempt made $34.35 of paper's $73.42 (41 of 117 fills): BTC, ETH and SOL often gap on the same tick, and one trade at a time would miss most of them. Unhedged exposure is now summed across trades in flight, and dry-run keeps in-flight trades' cash reservations. |
| 2026-12-21 | Dry-run's virtual cash carries across restarts from `DRY_RUN_SINCE` (server: 19:51:34 UTC, when $150 Kalshi / $75 PM was set), so deploys no longer drop its trades or their settlement payouts. |
| 2026-12-24 | Stage 1's live-against-paper bar counts only trades since the move to the c7i.xlarge server (01:36 UTC), compared per contract since paper trades 10 and live 5: before it, stalls and slower order sends made live worse for reasons the new server removed. First reading, 01:36-22:13 UTC: live +$1.71 on 8 fills (6 hedged, 2 unwound) against paper +$40.39 on 74 at twice the size, about 8%; on the 38 twinned signals $0.16 against $3.79. Nearly all the gap is PM fills paper gets and live does not (live 0.4 fills/hour, paper 3.6); where both filled, live did as well. Paper's PM fill model is being recalibrated on live attempts, so the bar is read against the recalibrated paper. |
| 2026-12-24 | Added `HEDGE_RULE=cheaper` (default stays `fixed`, not deployed): Kalshi retries may hedge up to what selling the PM leg back would lose now, capped at `HEDGE_MAX_LOSS_CAP` (10¢), instead of a fixed 3¢. On the 4 live unwinds with recorded books (Dec 22-23), Kalshi had moved 6-12¢ before the second leg arrived; the rule would have hedged most of them, for about -$1.13 against -$1.35 unwound. It applies to paper too, so twins stay comparable. Each retry's allowance is journaled as `notes.leg2_N_allow`. |
| 2026-12-24 | The live process samples its watched pairs' top of book every 250 ms (`speed.SpeedTape`, on its main loop tick) and journals each trade with the market speed at its decision time as `detail.speed` (`moneymaker/speed.py`: volatility of each venue's YES mid over 2 and 5 s, the 1 s move against each leg, how far the venues moved apart over 2 s). It is worked out in the journal step, after the orders, and changes no decision: it is a feature for a model (docs/RESEARCH.md section 1). Refusals and no fills get it too; paper trades do not. |
| - | Legs stay sequential, PM first (memory: legs-stay-sequential). |
| - | Live entries follow the paper settings: `PAPER_MIN_SIGNAL_AGE_S` (0.04 s since Dec 21) with `PAPER_LATE_MIN_SIGNAL_AGE_S` (0.15 s) in the last `PAPER_LATE_WINDOW_S` (300 s). |
| - | `PAPER_WAIT_MIN_EDGE` (paper and live, default off): an edge under the 1 c minimum no longer uses up its episode. With the calibrated replay (70 ms PM fill delay, Dec 17-24), 0.04 s waiting for 1 c with 0.15 s in the last 120 s makes $4.48/day against $3.69 for the current 0.05/0.15@120 (+$0.10 to +$1.51, 90%). |

## 2. Stages

| Stage | What | Limits | Move on when |
|---|---|---|---|
| 0. Prep | Build dry-run and live modes, position check, slow-venue pause, balance alerts, `trades --twins`. Verify fees. Run `AUTO_TRADING=dry-run` for a few hours. Fund both accounts. | none sent | Dry-run decisions match paper's, no false position-check halts, sizing binds where expected |
| 1. Small live | `AUTO_TRADING=live`, `LIVE_TRADE_CAP=5` per reviewed session | 1-5 contracts, $10/pair, $5 unhedged, $10/day loss | 25-30 filled trades (no-fills move no money and do not count); fees to the cent; no position mismatches; at least one Kalshi hedge priced on a tapered (0.1¢) market's fine steps; live earns at least about 70% of PM-clock-checked paper per trade on the same signals, counted from the move to the c7i.xlarge server (2026-12-24 01:36 UTC) only, per contract (paper trades 10, live 5) |
| 2. Paper size | 10 contracts | 10 | Live keeps pace with paper for a week |
| 3. Size ladder | 25, 50, 100 contracts; measure fill shortfall against the replay's depth model | rising | $/extra contract stops growing |

The replay (Dec 14-21, 0.15 s entry, last 3 min excluded) scales almost linearly with size: about
$11/day at 10 contracts, $28 at 25, $52 at 50, $95 at 100, or $10/$23/$35/$50 if only 10% of visible
depth fills. It assumes nobody else takes the liquidity. Only stage 3 answers that.

## 3. Modes

`AUTO_TRADING`:

| Value | Paper trader | Live trader | Orders sent | Journal | Halt file |
|---|---|---|---|---|---|
| `off` | no | no | none | - | - |
| `paper` | yes | no | none | `paper_trades` | `data/HALT.paper` |
| `dry-run` | yes | yes, simulated fills | none: built, signed, logged (`live.dry_order`) | `dry_trades` | `data/HALT.dry` |
| `live` | yes | yes | real | `trades` | `data/HALT` |

The monitor refuses to start in `live` without `LIVE_TRADING=true`, `FEES_VERIFIED=true`,
`PM_SHORT_PRICE_VERIFIED=true`, both venues' keys and `NTFY_TOPIC`. It refuses `dry-run` with
`LIVE_TRADING=true`, so a dry-run can never send.

### Dry-run cash

Dry-run spends nothing real, so it keeps **virtual cash** per venue to behave as live would when money
runs out on one side. Each venue starts at `DRY_RUN_KALSHI_CASH` / `DRY_RUN_PM_CASH`, or at the real
balance when those are unset. Every dry-run trade takes its legs' cost and fees from it as soon as it
fills, and adds back anything it unwound. When the markets settle, the venue whose side won is credited
$1 per contract, at the monitor's settlement run, within minutes of close. Sizing, the cash alerts, the
status line and each trade alert's "cash left" all use the virtual cash. Positions stay tied up until
settlement and Kalshi drains the way it would live, so a dry-run long enough, or sized large enough,
runs a venue dry: trades get cut, then refused, and the urgent cash alert fires.

Real balance changes, such as your deposits, still flow in when the starting amounts are unset.
With `DRY_RUN_SINCE` set (an ISO time, UTC if no zone is given), the virtual cash carries across
restarts: each start replays every dry-run trade and settlement since that time onto the start
amounts. Without it, a monitor restart starts the virtual cash again from the start amounts or the
real balances.

### Two processes

With `LIVE_PROCESS=true` the trader runs on its own (`moneymaker-live`, `moneymaker live-trader`)
and the monitor keeps paper trading, research and a live desk that reports on it. The monitor's
other work (episode writes, paper traders, the survival engine, status files) stalled its event
loop past 100 ms about 40 times a day, and any trade in a stall waited for it.

| Live process (`live-trader`, CPU 1) | Monitor's desk (CPU 0) |
|---|---|
| order books, edges, entry rule, feed gate | every phone alert, with paper and cash lines |
| orders, hedge retries, unwinds | Halt and Resume buttons |
| risk limits, trade cap, slow-venue pause, HALT on a breach | balance watch, settlement, status lines |
| position check and balance reads every 30 s | "live process down" alert after 60 s of silence |
| its own template matcher (on a thread), finding each new pair | |
| writes its own trades | |

They share no memory, only files under `data/` and the database (`execution/bridge.py`): the
live process writes `live.state.json` twice a second and `live.check.json` after each position
check, and posts its alerts to `live_events`; the desk writes `live.desk.json` (its heartbeat)
and `live.resume` on a phone Resume. Any `HALT` stops every trade at once, whichever side wrote
it. Removing `HALT` by hand does not resume a halt the live process set itself (as before, when
it needed a restart); the phone Resume does.

The live process needs the monitor only to be alive. If the desk's heartbeat stops, it keeps
trading for 10 minutes (a monitor restart or crash), then pauses until the monitor is back, so it
never trades for long without alerts or a working Halt button.

`moneymaker live-desk` runs the desk alone, and `live-trader --mode dry-run
--no-position-check` a dry run, for testing beside a monitor that still trades.

## 4. Safety

- **Up to three trades at once** (`LIVE_MAX_IN_FLIGHT`), each on its own markets; each trade's legs
  stay sequential. Their first legs together may hold at most `LIVE_MAX_OPEN_UNHEDGED_NOTIONAL` unhedged
  (default: the per-trade cap times trades in flight), counted from the moment each trade is cleared.
  An edge that arrives when all slots are busy is skipped and can still trade once one frees.
- **Limits** (`LIVE_*` in `.env`): contracts, pair notional, venue notional, unhedged notional, daily
  loss, and `LIVE_TRADE_CAP`, which halts after that many trades whose first leg filled since start
  (orders that filled nothing do not count).
- **Position check** (`Reconciler`, every `LIVE_RECONCILE_S` = 30 s). It reads both venues' balances,
  positions and resting orders. In the watched 15-minute markets, positions must equal what the
  bot's own fills say. Any resting order there is wrong, because the bot only sends IOC orders.
  A difference seen on two checks in a row halts trading and sends an urgent alert. Markets
  outside the watched set (your manual sports trades) are ignored. **Do not trade the watched
  15-minute crypto markets by hand while the bot is live.** Positions are compared only until the
  pair's window ends (its earlier close: a PM 15-minute market lists its close 30 minutes after the
  window), since both venues may clear a position within seconds of close. On restart the bot reloads
  what it holds from the last 6 hours of its journal. A trade that filled anything is written and
  committed before trading goes on; refusals and no fills (nearly every row) are written by a
  thread a few milliseconds later, so their commits never hold the event loop, and one lost in a
  crash changes no position. No trades start until the first check has
  passed, or while the last one is older than `LIVE_RECONCILE_STALE_S` (120 s). A check that
  overlaps a trade is thrown away.
- **Balances.** In live, sizing uses the position check's balance reads (in dry-run, the virtual cash): Kalshi cash on the shard the
  watched markets trade on (the least-funded one if several), PM buying power, minus reservations
  and the 10% buffer.
- **Slow-venue pause.** Entries stop after a venue's last `LIVE_SLOW_WINDOW` (5) order round
  trips within 5 minutes have a p90 above `LIVE_MAX_ACK_MS` (1000 ms), or after it rejects an
  order for latency (including Polymarket's "Order Processing Max Delay Exceeded"). After
  `LIVE_SLOW_PAUSE_S` (30 s) the bot times three signed reads on that venue's order host (the
  keep-alive read: about 18 ms on Kalshi and 28 ms on Polymarket when healthy). If all three are
  under `LIVE_HEALTH_CHECK_MS` (300 ms), entries resume; otherwise it waits twice as long, up to
  `LIVE_SLOW_PAUSE_MAX_S` (300 s), and checks again. For 5 minutes after resuming, one order
  slower than `LIVE_MAX_ACK_MS` pauses again at once, starting at double the last wait. A read
  is not an order, so a slow matching engine behind a fast gateway shows only on the next real
  order, which is what probation catches. Logs: `live.slow_venue_pause`,
  `live.slow_venue_still_slow`, `live.slow_venue_resume`.
- **Existing gates** from the paper trader: the feed lag and silence gate with its cooldown, the event
  loop start delay, book age.
- **Executor halts** (DESIGN.md §7.1): an order whose outcome cannot be resolved, contracts left
  unhedged, the daily loss limit.

Every halt writes the halt file, and the phone gets an urgent alert at once (live and dry-run halts
send it as they are written; other halt files are noticed within a minute). To resume, find
out why, fix it, and tap **Resume** on that alert, or delete the file and restart the monitor. The
first good position check after a restart sends the resume alert.

**Phone buttons** (`execution/control.py`, on when `NTFY_CONTROL_TOPIC` and `CONTROL_TOKEN` are
set). The live halt alert has a **Resume** button; the 2-hourly status update and the resume alert
have **Halt**. A button posts `resume:<token>` or `halt:<token>` to the control topic, which the
trader streams; only the right token, sent in the last 5 minutes and not seen before, acts. Halt
writes the halt file ("halted from the phone"). Resume deletes it and clears the halt without a
restart, and the trade cap counts again from zero, as after a restart. Resume refuses, with an
alert saying why, while the last position check is missing, stale or shows a difference, or a
trade left contracts unhedged this session (check both accounts, then restart). Logs:
`control.halted`, `control.resumed`, `control.resume_refused`, `control.ignored`.

## 5. Alerts

The trader's own alerts (trade, cash and position check) go to `NTFY_TRADES_TOPIC` when it is set, so
they can be followed or muted apart from the status; otherwise they share `NTFY_TOPIC`. The status
always uses `NTFY_TOPIC`. The live or dry-run trader's halt alert (with Resume) and the resume alert
(with Halt) go to both topics, so the buttons are wherever you look.

| Alert | When | Urgent |
|---|---|---|
| Trade | Every trade that bought anything, in live and dry-run, as soon as it ends. It shows what filled at what price, fees and net, and each venue's cash left, read fresh from both venues (Kalshi on the trade's shard). If that read fails, it uses the last position check minus the trade's spend, marked "estimated". In dry-run it shows the virtual cash. The read runs beside trading and never delays the next trade. A first leg that did not fill sends a short no-fill alert instead (the order, its limit, the venue's answer time), not urgent. Both show when the trade was tried ("at 8:06:03 AM PT") and what paper did on the same signal ("paper: filled 5 ct +$0.30", "paper: no fill", "paper: refused", "paper: no attempt"), as it stands after its PM clock check; they wait up to 4 s for paper, so they arrive about 2 s after the trade | when it did not end hedged |
| Halted | Any halt file appears | yes |
| Resume refused | Resume was tapped but a position check is missing, stale or differs, or contracts are unhedged; says which | no |
| Trading resumed | Trading was stopped and can trade again: the first good position check after a start, a halt file removed, position checks current again after going stale, or a slow-venue pause ending. Says why it was stopped. Not sent for feed-lag holds or a difference being checked again, which last seconds. Log: `live.resumed` | no |
| Positions do not match | Position check halts | yes |
| Cash is limiting trades | A trade was cut below the book and limits, or refused, by a venue's cash; at most hourly per venue | yes |
| Cash low in ~N days | A venue's free cash, at its drain rate from settled trades over `LIVE_DRAIN_DAYS` (3), funds full-size trades for under `LIVE_BALANCE_ALERT_DAYS` (5) days; at most every 12 h per venue. Says how much to top up and what the other venue could release | no |

The drain rate comes from the bot's own settled trades (payouts minus costs per venue), so deposits
and withdrawals don't distort it. The 2-hourly status also shows each venue's free cash, drift per
day and days left. Five days covers a PM ACH withdrawal (3-4 business days).

## 6. Checking results

```bash
uv run moneymaker trades --hours 24 --twins          # live, each trade beside its paper twin
uv run moneymaker trades --dry --hours 6 --twins     # dry-run
```

A twin is the paper trade on the same pair decided in the same monitor call. Things to compare:
fill counts (`filled PM/Kalshi`), net, and fees, which must match the fee model to the cent.

## 7. Deploying stage 0 (server)

1. Deploy the code (ASHBURN.md, "Update its code").
2. `.env`: `PM_FEE_THETA=0.0695`, `FEES_VERIFIED=true`, `AUTO_TRADING=dry-run`. Paper's fee model
   changes with the first, so paper edges rise slightly from then on.
3. Watch a few hours: `journalctl -u moneymaker-monitor | grep -E "live\."`, `trades --dry --twins`.
   Expect decisions to match paper. Expect sizes to be cut by cash while the accounts hold about $26.
   Expect no `live.reconcile_mismatch`.
4. Stage 1 is a separate decision: fund the accounts, set `LIVE_TRADING=true`, `AUTO_TRADING=live`,
   `LIVE_TRADE_CAP=5`.

## 8. Moving to stage 2 (server, not applied)

Only once stage 1's exit criteria hold. On the server, back up `.env`
(`sudo cp /home/moneymaker/MoneyMaker/.env /home/moneymaker/env.bak-$(date +%Y%m%d)-stage1`), then
change these lines in it:

```
LIVE_MAX_CONTRACTS=10
LIVE_MAX_PAIR_NOTIONAL=20
LIVE_MAX_UNHEDGED_NOTIONAL=10
LIVE_MAX_VENUE_NOTIONAL=80
LIVE_MAX_DAILY_LOSS=20
LIVE_TRADE_CAP=0
```

| Setting | Stage 1 | Stage 2 | Why |
|---|---|---|---|
| `LIVE_MAX_CONTRACTS` | 5 | 10 | the stage's point; paper's size |
| `LIVE_MAX_PAIR_NOTIONAL` | 10 | 20 | a 10-contract pair costs up to about $10-$20 |
| `LIVE_MAX_UNHEDGED_NOTIONAL` | 5 | 10 | a 10-contract first leg costs up to $10; $5 would refuse most of them |
| `LIVE_MAX_VENUE_NOTIONAL` | 50 (default) | 80 | 3 trades in flight plus positions held to settlement, with each venue holding about $105 |
| `LIVE_MAX_DAILY_LOSS` | 10 (default) | 20 | scales with size: one failed hedge at 10 contracts costs about $5-6 |
| `LIVE_TRADE_CAP` | 5 | 0 | no cap once stage 1 trades were reviewed |

The open-unhedged limit follows by itself (unhedged x `LIVE_MAX_IN_FLIGHT` = $30). Everything else
stays: entry ages, the feed gate (`PAPER_MAX_PM_FEED_LAG_MS=250`), PM first, 3 trades in flight.
Real orders come from `moneymaker-live` (section 3, Two processes), so restart that, with no trade in
flight (`in_flight` 0 in `data/live.state.json`): `sudo systemctl restart moneymaker-live`. Then check
its `monitor.live_trading` log line shows `max_contracts=10` and `trade_cap=0`
(`sudo journalctl -u moneymaker-live -o cat | grep monitor.live_trading | tail -1`).

Expect more partial fills (the Kalshi leg follows what PM filled), about $11/day in the replay against
about $8 at 5 contracts, and twice stage 1's loss when a hedge fails. Move on to stage 3 when live keeps
pace with PM-clock-checked paper per trade for a week (`trades --twins`, and each alert's paper line).

