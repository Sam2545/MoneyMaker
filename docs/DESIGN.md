# MoneyMaker — Cross-Venue Prediction Market Arbitrage

Status: draft v0.1 (2026-11-02). Phase 1 is implemented and the later phases are designed here.

## 1. Goal and the core trade

The bot buys complementary outcomes of the *same* binary event on Kalshi and Polymarket US whenever
their combined cost, including all fees and slippage, is below the $1.00 settlement payout.

```
Buy YES on venue A at a   +   Buy NO on venue B at b
Payout at settlement: exactly $1.00 per pair (one leg always wins)
Locked edge per pair = 1 − a − b − fee_A(a) − fee_B(b)
```

The trade is only riskless if three things hold:

1. **Equivalence.** Both contracts settle on the same outcome. If their resolution rules diverge,
   both legs can lose, so a wrong match costs up to the full $1 per pair. This is the largest risk
   in the system and it is why matching is semantic, conservative and human-reviewed (§4).
2. **Execution.** Both legs fill. Until the second leg fills, the position is a naked directional bet (§7).
3. **Settlement and solvency.** Both venues pay out on time. Capital is tied up until resolution, so
   the true return is `edge / capital × 365 / days_to_resolution` (§5.3).

Design principle: **Jev handles semantic reasoning, deterministic code handles money, and a
risk-controlled executor handles orders.** The model never computes a price, size or fee, and it
never places an order.

## 2. Architecture

```
            ┌────────────── Phase 1 ───────────────┐
 Kalshi ───►│ KalshiClient (REST + WS, RSA-PSS)    │──┐
            │                                      │  │  normalized Market + OrderBook
 Poly US ──►│ PolymarketUSClient (REST + WS)       │──┤
            └──────────────────────────────────────┘  │
                                                      ▼
   ┌──────────────┐   candidate pairs   ┌────────────────────┐  approved pairs  ┌──────────────┐
   │ Embedding    │────────────────────►│ Jev equivalence    │─────────────────►│ MatchStore   │
   │ retrieval    │                     │ classifier + rules │ (+human review)  │ (Postgres)   │
   └──────────────┘                     └────────────────────┘                  └──────┬───────┘
                                                                                       │
            live books (in-process, mirrored to Redis) ─────────────────────────────┐  │
                                                                                    ▼  ▼
                                                                         ┌─────────────────────┐
                                                                         │ Arb engine          │
                                                                         │ (fees, depth, size) │
                                                                         └─────────┬───────────┘
                                                                                   │ Opportunity
                                                         ┌─────────────────────────┼───────────┐
                                                         ▼                         ▼           ▼
                                                   Paper executor          Live executor   Dashboard
                                                   (Phase 4)               + RiskManager   (Next.js)
                                                                           (Phase 5)
```

Process model: a single asyncio process owns the WebSocket connections and the in-memory books,
because the arb engine must read both books with sub-millisecond latency and no network hop.
Redis receives a throttled mirror of book tops and opportunities for the dashboard. It is not on
the hot path. Postgres stores durable state: markets, matches, opportunities, orders, fills,
positions and the P&L ledger.

## 3. Phase 1 — market data (implemented)

### 3.1 Normalized model (`src/moneymaker/models.py`, `orderbook.py`)

- `Market`: venue, venue id, event id, title, YES label, full rules text, close and expiration
  times, status, tick size. The raw venue payload is kept for auditing matches.
- `OrderBook`: a mutable L2 book stored in **YES-perspective**, with all prices as `Decimal`
  dollars in [0, 1]:
  - `yes_bids`: bids to buy YES
  - `yes_asks`: offers to sell YES. A NO bid at `p` is equivalent to a YES ask at `1 − p`.
  - `buy_levels(Side.NO)` derives the NO-buyer's ladder as `1 − yes_bid`.
  - `walk(side, size, limit)` simulates a marketable buy across levels and returns the VWAP and
    worst price. The arb engine uses it for depth-aware sizing.
- Every price, size and fee uses `Decimal`, never `float`.

### 3.2 Venue adapters (`src/moneymaker/venues/`)

All adapters implement the `VenueClient` protocol (`list_markets`, `get_orderbook`,
`stream_orderbooks`). The API details are in §3.3 and §3.4.

Stream behavior that is common to both adapters:
- On connect, the stream subscribes and rebuilds each book from the venue's snapshot.
- It applies deltas in order. On a sequence gap it drops the book and resubscribes, or refetches the snapshot.
- On a disconnect it reconnects with exponential backoff plus jitter, capped at
  `reconnect_max_backoff_s`. Every book is marked **stale** until its snapshot is reloaded.
- Each book carries `updated_ts`. The arb engine ignores any book older than `max_book_age_ms`.


### 3.3 Kalshi (verified against docs.kalshi.com, 2026-11-02)

| Item | Value |
|---|---|
| REST | `https://external-api.kalshi.com/trade-api/v2` (demo: `external-api.demo.kalshi.co`) |
| WS | `wss://external-api-ws.kalshi.com/trade-api/ws/v2`. Auth is required, even for market data |
| Auth | Headers `KALSHI-ACCESS-KEY/-TIMESTAMP(ms)/-SIGNATURE`. Signs `ts + METHOD + /trade-api/v2/path`, with no query string. The key is RSA-PSS SHA-256 (salt = digest length) or Ed25519; the adapter detects which |
| Markets | `GET /markets?status=open&mve_filter=exclude&limit=1000`, cursor-paged. Prices are `*_dollars` strings, quantities `*_fp`. The tick grid comes from `price_ranges` |
| Book | `GET /markets/{t}/orderbook` returns `orderbook_fp.{yes_dollars,no_dollars}`: **bids only**, ascending. A NO bid at p maps to a YES ask at 1−p |
| WS book | `orderbook_delta` channel. Each market gets an `orderbook_snapshot` (keys `yes_dollars_fp`/`no_dollars_fp`), then deltas (`price_dollars`, `delta_fp`, `side`). `seq` is contiguous **per subscription (sid)**, not per market |
| Gap handling | Phase 1 reconnects and resubscribes, which refreshes every snapshot. Phase 6 can switch to `update_subscription{action:get_snapshot}` |
| Limits | Basic tier: reads 200 tokens/s (about 20 GETs/s, burst 600 tokens); writes 100 tokens/s (about 10 orders/s); 429 has no Retry-After header |
| Fees | Set per series: `fee_type` ∈ {quadratic, quadratic_with_maker_fees, flat, …} plus `fee_multiplier`, with event-level overrides. Base taker formula is commonly `0.07·C·P·(1−P)`. **Unverified:** the fee-schedule PDF couldn't be fetched, and fees accrue to $0.000001 with a separate rounding fee. See §5.2 |

### 3.4 Polymarket US (verified against docs.polymarket.us and the `polymarket-us` SDK v2.4.1)

| Item | Value |
|---|---|
| Public REST | `https://gateway.polymarket.us`: markets, events, book and BBO, with no key |
| Auth REST / WS | `https://api.polymarket.us` and `wss://api.polymarket.us/v1/ws/markets`. **Market-data WS needs a key** |
| Auth | Headers `X-PM-Access-Key/-Timestamp(ms)/-Signature`. Ed25519 over `ts + METHOD + path` with no query string; the base64 secret's first 32 bytes are the seed; ±30 s clock window |
| Markets | `GET /v1/markets?active=true&closed=false&limit&offset`, offset-paged. Fields: `slug` (id), `question` + `title`, `description` (rules), `endDate`, `orderPriceMinTickSize` (often 0.001), `feeCoefficient`, `marketSides[]` |
| Book | `GET /v1/markets/{slug}/book` returns `marketData.{bids,offers}` with levels `{px:{value}, qty}`. **One instrument per market (YES)**; NO = 1 − YES. Prices are dollar strings |
| WS book | Subscribe `{subscribe:{requestId, subscriptionType:"SUBSCRIPTION_TYPE_MARKET_DATA", marketSlugs}}`. Every `marketData` message is a **full snapshot** with no seq numbers, so the adapter replaces the whole book each time. Heartbeats arrive as `{heartbeat:{}}`; a 30 s silence triggers a reconnect |
| No-key fallback | `poll_orderbooks` cycles through REST `/book` within the shared 25 req/s per-IP budget (client uses 20/s). That is fine for tens of markets, not hundreds |
| Fees | Taker `Θ·C·p·(1−p)` with Θ = `feeCoefficient` (0.0695 by default), banker's-rounded to $0.01. Maker rebates by volume tier; tier 1 gets none. No per-contract cap |
| Orders | `POST /v2/orders` (default, `PM_ORDER_API=v2`): `marketSlug, side (BID/ASK), price{value,currency}, quantity, time_in_force` on the YES book, so a NO buy is a YES ASK at 1 minus the NO price; it waits up to 5 s for an IOC outcome and replies `pending: true` when it could not read it (treated as unknown). Measured 2026-12-22, an IOC buy reaches the book a median 14 ms after sending versus 51 ms on `POST /v1/orders` (`marketSlug, type, price, quantity, tif, intent`, `synchronousExecution`), which stays as the fallback and for `probe-pm-short`. Cancels use `/v1/order/{id}/cancel` for both |

### 3.5 Phase 1 CLI

```
uv run moneymaker markets {kalshi|polymarket_us} [--limit N]
uv run moneymaker book    {kalshi|polymarket_us} <market_id> [--depth N]
uv run moneymaker stream  {kalshi|polymarket_us} <market_id> [<market_id> ...]
```

## 4. Phase 2 — matching (implemented: `moneymaker match` / `moneymaker review`)

Matching is the main source of loss. A false positive turns a riskless arb into two correlated
losing bets, so the pipeline is tuned for **precision**: missing a match only costs opportunity.
**Nothing is tradable until a human approves it, or it matches a template the human approved
(§4.4).**

```
fetch (scoped) → candidates (embeddings + shape checks) → Jev (cached) → routing → pricing → report
                                                                              ↓
                                                         moneymaker review → your decisions
```

### 4.1 Fetch and scope (`matching/pipeline.py`)

`--scope` maps to PM US `categories[]` and Kalshi series categories, e.g. `crypto` →
(`crypto`, `Crypto`). Kalshi markets are fetched per series, which also yields each series'
`fee_multiplier` for the fee model. Only `OPEN` markets are kept. Every market's snapshot is saved
to the store so the review screen works offline.

### 4.2 Candidate search (`matching/candidates.py`, `embed.py`, `extract.py`)

1. **Settle-date window:** Kalshi markets whose expiration (or close) is within ±30 days of the
   PM market's. The window is wide because PM `endDate` is sometimes a placeholder (e.g. the 2026
   BTC year-end ranges carry 2027-01-15).
2. **Semantic search:** `title + yes_label + first 300 chars of rules` is embedded. For each PM
   market, up to 300 Kalshi neighbours are scanned in cosine order and the first **5 that pass the
   shape checks** below are kept, so the right rung of a strike ladder isn't lost to its siblings.
   - `EMBEDDING_MODEL` (default `gemini-embedding-2`) picks the model. `gemini-*` models use the
     Gemini API (`GEMINI_API_KEY`), 100 texts per batch, 768 dimensions, with the
     `task: sentence similarity` prefix (`gemini-embedding-001` uses `task_type`
     `SEMANTIC_SIMILARITY`). Provider-prefixed models (e.g. `qwen/qwen3-embedding-8b`) use
     OpenRouter (`OPENROUTER_API_KEY`). OpenRouter's free Nemotron endpoint was rejecting batches
     on 2026-11-05.
   - Without the key, or if the remote model fails mid-run, the whole run uses local
     `BAAI/bge-small-en-v1.5` via fastembed.
   - Vectors are cached in SQLite per (text hash, model), so each market is embedded once per model.
3. **Shape checks (deterministic):** the strike structure of both titles is parsed:
   - range vs range must match exactly; range vs threshold is rejected;
   - same-direction thresholds at different strikes become **implication candidates** (the lower
     up-strike / higher down-strike is the broader market);
   - plain titles with disjoint strike numbers are rejected;
   - an "X vs Y" matchup must share a participant with the other market.
   - rules that average the settlement price differently (simple average vs trimmed mean) are
     rejected, by user decision on 2026-11-06.

### 4.3 Classification (`matching/jev.py`)

One `POST https://api.typesafe.ai/v1/systemone` per pair (Bearer `TYPESAFE_API_KEY`), model pinned
to `jev-1.14.0` (`TYPESAFE_MODEL`). `state` holds both markets (Kalshi = `market_a`): title, YES
outcome, rules (≤ 6k chars), close and expiration times. Questions (`PROMPT_VERSION = 3`). Listed dates are labelled as possible placeholders, and the
rules text is authoritative for timing:

| id | type | question |
|---|---|---|
| `same_event` / `same_event_swapped` | noul | same subject, outcome/range and settlement moment? Source and method differences ignored (both orders) |
| `polarity` / `polarity_swapped` | choice | which outcome of B is A's YES: `same` / `inverted` / `neither` (both orders; edge cases left to `divergence`) |
| `same_source` | noul | same or equivalent resolution source? |
| `deadline` | choice | `identical` / `A_window_longer` / `B_window_longer` / `incompatible` |
| `divergence` | noul | any plausible scenario where they resolve inconsistently? |
| `divergence_kind` | choice | `cutoff_time`, `resolution_source`, `data_revision`, `postponement`, `overtime`, `tie_handling`, `threshold_boundary`, `measurement_definition`, `announced_vs_occurs`, `early_resolution`, `scope`, `void_or_refund`, `other`, `none` |

Answers are cached by (pair, inputs hash, model, prompt version). The inputs hash covers
everything Jev sees, so an edited market is reclassified automatically. Cost is about $0.0001/pair.

### 4.4 Routing (`matching/routing.py`, thresholds in `matching/thresholds.toml`)

| Status | When |
|---|---|
| `rejected` | `same_event < 0.25`, or `P(polarity = neither) ≥ 0.80` (shape-check rejects never reach Jev) |
| `uncertain` | swap test disagrees; `measurement_definition` / `scope` ≥ 0.50; any approve gate missed; all implication candidates |
| `pending_review` | every gate passes: `same_event ≥ 0.97`, polarity ≥ 0.98 and not `neither`, `divergence ≤ 0.03`, `same_source ≥ 0.90`, `deadline = identical` ≥ 0.95, `S = same_event × p(polarity) × (1 − divergence) ≥ 0.95` |
| `auto_approved` | an `uncertain` / `pending_review` pair with no user decision that matches a user-approved template and passes the template checks below; stored as an equivalent with the template's polarity |
| `approved_equivalent` / `approved_implication` | **only** set by `moneymaker review` |
| `suspended` | an approved pair whose inputs hash changed; back in the review queue |
| `unclassified` | no Jev key, Jev error, or `--jev-limit` reached |

Divergence kinds ≥ 0.15 are listed as flags on the pair. Expected next steps: calibrate the
thresholds against ≥ 200 labelled pairs (target ≥ 99.5% precision in the approve band), and add
code-level checks for `cutoff_time` / `threshold_boundary`.

**Template auto-approval (`matching/autoapprove.py`, `[auto]` in `thresholds.toml`).** A rules
*fingerprint* is the lowercased rules text with URLs, asset names (`<asset>`), CF index names and
codes such as `BRTI` / `ETHUSD_RTI` (`<index>`), month and weekday names, ET/EST/EDT (`<tz>`),
and every number or clock time (`#`) masked. A *template* is a (Kalshi fingerprint, PM
fingerprint) pair; each run builds the map from the user's `approved_equivalent` decisions,
recording the approved polarity, the count and the lowest Jev `same_event` among them. A user
rejection with the same fingerprints (other than bulk `rule:` rejections) or a second polarity
marks the template conflicted. Because assets are masked, an ETH pair inherits an approved BTC
template. A pair is auto-approved only when all of these hold:

- the template is known, not conflicted and has ≥ `min_examples` approvals;
- the shape check is `ok` (not an implication) and both rules name the same assets;
- the UTC settlement instants parsed from both rules (`5 PM EST on Nov 6, 2026`,
  `Dec 31, 2026 at 11:59 PM ET`, ...) are equal and non-empty, so an 11:59 PM vs midnight
  pair is refused;
- `settlement_method` (simple vs trimmed) is equal;
- Jev polarity equals the template's, `polarity_p ≥ polarity_min`, and
  `same_event ≥ max(same_event_floor, template minimum − same_event_margin)`.

User decisions always win: pairs with any user decision are never auto-approved, and a review
decision overwrites `auto_approved`.

### 4.5 Pricing and report

Every non-rejected pair is priced from REST books (`edge.py`, `fees.py`): both directions for
equivalents, only the safe direction for implications, and, for `unclassified` pairs, only when
both YES labels match (labelled unverified). Sizing walks both ladders, uses ≤ 50% of each level,
and stops before a marginal contract earns < 0.2¢. Each priced pair is stored as an
`observation`, and the run writes `data/match_runs/<run>-<scope>.jsonl`.

### 4.6 Review (`matching/review.py`)

`moneymaker review [--status S] [--limit N]` walks the queue (default `pending_review`,
`suspended`, `unclassified`), highest latest edge first. Each screen shows both markets' titles,
YES outcomes, times and rules, Jev scores and flags, the routing reasons, and the latest edge.
Keys: **e** equivalent (confirm polarity), **i** implication (confirm the broader side),
**r** reject, **u** uncertain, **s** skip, **v** full rules, **q** quit. Decisions are saved
immediately and survive reruns unless the market changes.

### 4.7 Store (`data/matches.db`, SQLite, gitignored)

`embeddings`, `markets` (snapshots), `classifications` (Jev answers), `matches` (status, relation,
polarity, direction, scores, flags, reasons, decided_by, note), `observations` (edge per run),
`opportunities` (monitor episodes, §5.4).

### 4.8 Template matcher without AI (`matching/templates.py`, `moneymaker match-templates`)

Once templates exist, new instances of them (the next hour, day or week, other assets) are
matched deterministically, with **no embedding, Gemini, OpenRouter or Jev calls**. The AI
pipeline (`moneymaker match`) is then only needed, run manually, to discover new templates.

1. **Fetch.** Only Kalshi series that can carry a usable template's Kalshi fingerprint are
   fetched: the series of stored snapshots with such a fingerprint, plus the series of every
   user-approved pair. When no series is known, with `--full`, and every 6 hours inside the
   monitor, every in-scope series is fetched and the series set is rebuilt. PM US is one
   category-filtered listing. A crypto refresh is about 40 Kalshi and 15 PM requests.
2. **Index.** Kalshi markets with a usable fingerprint are grouped by (`rules_assets`,
   `settlement_instants`). Each PM market with a usable PM fingerprint looks up its own key, so
   only markets with the same asset and identical instants are compared.
3. **Match.** A pair needs `compare(describe(k), describe(p)).result == "ok"` and a known,
   non-conflicted (Kalshi, PM) fingerprint template; `AutoApprover.check(require_jev=False)`
   then repeats every template check except the Jev-score gates. Instant equality is strict,
   so the yearly `KXBTCMAXY` template (11:59 PM Dec 31 vs midnight) stays refused.
4. **Store.** Passing pairs become `auto_approved` with the reason "template match (no AI)".
   Rows decided by the user, and `suspended` rows, are never changed, except that a
   user-approved pair whose inputs hash changed is suspended, as in the pipeline.
5. **Price.** Both venues' books come from WebSocket snapshots (REST without keys). PM US
   allows 10 subscriptions of 50 markets per connection, so larger sets are sharded across
   connections. Every priced pair is stored as an observation.

User-approved implications (`relation = implication`) are priced only in their safe direction,
like routed implication candidates.

## 5. Phase 3 — arbitrage engine (deterministic)

### 5.1 Opportunity

For an approved pair with polarity `same`, there are two directions:

- **D1:** buy YES on Kalshi + buy NO on PM US. Equivalently, buy Kalshi's YES ask and sell PM's YES bid.
- **D2:** buy NO on Kalshi + buy YES on PM US.

(Polarity `inverted` swaps PM's sides.) On every book update for either leg, the engine walks
both ladders level by level and finds the largest size `C` whose *marginal* contract still clears
the threshold:

```
edge(C) = C − cost_A(C) − cost_B(C) − fee_A(C) − fee_B(C)
trade if  edge(C)/C ≥ min_edge_per_contract  and  edge(C) ≥ min_edge_dollars
```

Then it clamps `C` by: each venue's minimum quantity and tick, the free balance on each venue,
per-pair and per-event position limits, and a depth haircut (use ≤ 50% of visible size at the
last level touched). Books must be `synced` and younger than `max_book_age_ms` (start at 1500 ms).

### 5.2 Fees

The fee model is a per-venue function `fee(venue, market, price, contracts, role)`.

- PM US: `Θ·C·p·(1−p)`, banker's-rounded to $0.01 per order, with Θ taken from `feeCoefficient`.
- Kalshi: `mult·0.07·C·p·(1−p)`, using the series' `fee_type`/`fee_multiplier`, rounded up
  (conservative). The docs (2026-12-02) say direct members are charged to $0.0001 with
  overpayment rebated, not to the cent; `KALSHI_FEE_QUANTUM` selects it. PM US documents
  Θ = 0.0695 flat for API orders (0.11 app tier 1), against the market `feeCoefficient` the
  model used; `PM_FEE_THETA` selects it. `moneymaker fee-check` decides both, and `trade-pair`
  refuses to run until `FEES_VERIFIED=true`. **Gate before Phase 5:** reconcile the modelled fees against the actual
  fills from paper or small live trades, to the cent.

Fees are quadratic and peak at p = 0.5, which sets the bar for every trade. Near the midpoint
both legs together cost about **3.5¢ per pair**:

| Kalshi YES | PM NO | Gross | Kalshi fee | PM fee | Net / contract |
|---|---|---|---|---|---|
| 0.45 | 0.52 | 3.0¢ | 1.73¢ | 1.73¢ | **−0.47¢** ✗ |
| 0.45 | 0.50 | 5.0¢ | 1.73¢ | 1.74¢ | **+1.53¢** ✓ |
| 0.10 | 0.87 | 3.0¢ | 0.63¢ | 0.79¢ | **+1.58¢** ✓ |

These are per-contract figures at 100-lot sizes. At small sizes, per-order rounding to the cent
makes it worse: a 1-contract order at p = 0.5 pays 2¢ on each venue. Most visible "arbs" of 1–3¢ near the midpoint are fee mirages. The engine must never alert on
gross spread alone.

### 5.3 Capital efficiency

Capital is locked on **both** venues until settlement, and the two balances can't be netted. The engine
ranks opportunities by annualized return `net_edge / capital_locked × 365 / days_to_settle` and
enforces `min_annualized_return` (for example 15%), so it doesn't tie up capital for months to earn 1¢.

### 5.4 Live opportunity monitor (`monitor.py`, `opportunities.py`, `moneymaker monitor`)

The monitor runs the template matcher (§4.8) without REST pricing when a watched market closes
(to find its successor) and otherwise every `--match-min` minutes (default 15); every
`--refresh-min` minutes (default 5) it settles trades and rewrites the summary. While a live or
dry-run trade is in flight, each refresh step that runs on the event loop waits for it to end
(up to 10 s), so no refresh work lands between a trade's orders. It then watches every `approved_equivalent`, `auto_approved` and
`approved_implication` pair whose markets are both open in that fetch (and match `--match`) and
whose close times have not passed. Implications are priced only in their safe direction.

- Both legs stream over the venue WebSocket adapters, one consumer per venue. A consumer is
  restarted only when its market set changes, and after any unexpected stream error; the
  adapters themselves reconnect and resync on disconnects.
- Every update to a book recomputes each pair that uses it with `price_pair` / `best_edge`
  and `min_edge_per_contract = 0.2¢`, but only when both books are synced. Books are not
  age-gated: a quiet Kalshi book is current until its next delta.
- **Episodes.** An episode opens when the edge sizes ≥ 1 contract with net > 0 and closes on
  the first update where it does not, or when a book loses sync, the pair is dropped, a market
  closes, or the monitor stops (so episodes open at shutdown are cut at the stop time). Each
  closed episode is a row in `opportunities`: pair, direction label, asset, template, start,
  end, duration, max ¢/contract, max contracts, max net $, and capital and annualized return at
  the max-net update.
- **Leg timing.** Each episode stores the leg whose update opened it (`open_leg`), that
  update's exchange and receive times, the other leg's book times at that moment, and the leg
  and times of the update that closed it (none for sweeps, dropped pairs and shutdown). Kalshi
  exchange times come from delta `ts_ms`, PM US from snapshot `transactTime`. The report's
  timing section counts episodes closed by the other venue whose closing update has an earlier
  exchange time than the opening one: the two prices were never live at once, so the cross was
  only visible because one feed lagged. It also prints the median exchange-time window and
  each venue's feed delay (receive minus exchange time, including clock offset).
- `data/logs/opportunities-YYYY-MM-DD.{json,md}` summarize episodes that started on that local
  date. Today's files are rewritten after every refresh and at shutdown, and the previous day's
  at midnight. `moneymaker opportunities [--hours 24] [--merge-gap 120] [--min-seconds 2]
  [--all]` prints the same summary from the table as aligned plain text.
- **Summary.** The stored rows are untouched; the summary layer merges consecutive episodes of
  the same pair and direction whose next start is within `--merge-gap` seconds of the previous
  end (start to end, maxima of each max field, `merged` = raw episodes folded in), then keeps
  merged episodes lasting at least `--min-seconds`. The report shows raw, merged and kept
  counts with kept total and median max-net $, duration buckets over all merged episodes,
  kept / all counts and kept $ per asset and per template, the top 10 kept episodes by max $
  and the 5 longest. The JSON keeps the raw-row keys (`episodes`, `total_net`, `median_net`,
  `by_asset`, `by_template`, `durations`, `top`) and adds `merged_*` and `filtered_*` keys; the
  `.md` wraps the plain-text report in a code block.
- A `monitor.heartbeat` line every minute (also written as a timestamp to `data/monitor.heartbeat`) logs pairs, synced books, open and closed episodes,
  book updates in the last minute and pricing errors. A failing pair is logged and skipped.

## 6. Phase 4 — paper trading

- The paper executor uses the live books with the same code path as live, swapping in a
  `SimulatedVenue` executor.
- **Latency injection:** a signal fills against the book *as it is N ms later* (N taken from the
  measured order round-trip, starting at 300 ms), not the book that produced the signal. This is
  what reveals whether opportunities survive.
- The simulator also models partial fills, a second leg that moves away, and fees as in §5.2.
- Metrics: signals/day, survival rate after latency, realized-vs-expected edge, second-leg
  slippage, capital-days used, and annualized return. **Exit criterion:** ≥ 2 weeks with positive
  net P&L after fees and ≥ 90% second-leg completion before any live trading.

**Implemented (`execution/paper.py`, 2026-12-02).** `SimulatedVenue` sleeps its venue's paper latency
and fills IOCs against the live book at that moment, half of each visible level, so the same
executor code runs paper and live. `AutoTrader` trades each opportunity episode at most once,
after `PAPER_MIN_SIGNAL_AGE_S`, one trade at a time per market, because simulated fills do not
consume real liquidity. A first 2-minute run with no minimum age on 830 crypto pairs: 32
decisions, 25 refused for edges under 1¢, and of the 7 tradeable crosses 6 had vanished
300 ms later and the seventh hedged at a 3¢/contract loss. The run also showed the event loop
adding ~200 ms to orders while pricing ~2,700 book updates/s, and stalling 1.3 s while loading
books, now reported as `loop_lag_ms_max` / `loop_lag_ms_p99` from a 10 ms probe. A
laptop run (2026-12-02): ~5,000 book updates/s at ~50 µs each, the loop busy ~40% of the time,
p99 delay ~10 ms and worst ~0.1 s in steady minutes; each 5-minute refresh blocks the loop
1.1-1.5 s, mostly rule matching (0.8-1.1 s in one piece) and approvals (~0.27 s). Open: moving pricing or the 5-minute refresh off the
event loop, simple sequential-vs-simultaneous leg comparison (§7.1a), and settlement credits for
simulated cash.

## 7. Phase 5 — live execution and risk

### 7.1 Leg sequencing

1. Re-validate both books (fresh, synced) and the free balances.
2. Send the **less liquid / more volatile leg first** as an IOC limit at the computed worst price
   (Kalshi limit + IOC; PM US `ORDER_TYPE_LIMIT` + `TIME_IN_FORCE_IMMEDIATE_OR_CANCEL`).
3. Size the second leg to the *actual* first-leg fill. Send it as an IOC limit priced at the
   break-even level (§5.1 with edge = 0), not at the signal price.
4. If the second leg fills only partly or not at all, run the hedge loop: retry up to `k` times
   within `hedge_max_loss_per_contract`, or with `HEDGE_RULE=cheaper` within what unwinding
   would lose per contract at that moment (priced after fees from the book the unwind would
   sell into: streamed if synced, else the venue's), so the trade hedges or unwinds, whichever
   loses less. It is capped at `HEDGE_MAX_LOSS_CAP`, which also applies when that book cannot
   take the whole unwind.
   If that fails, unwind the first leg. Every naked contract
   counts against `max_unhedged_notional`.

**Slow or rejected orders.** PM US rejects any order it has received but not processed within
5 s during periods of high latency ("a 5-second stopgap to inbound orders"). Kalshi documents
no equivalent. The executor treats every order as one of four outcomes: filled, partly filled,
rejected, or unknown (our request timed out, or the connection dropped before a response).

- **Unknown is never assumed unfilled.** On a timeout the executor resolves the order before
  doing anything else, and counts its full size as unhedged until it does. Kalshi orders carry
  our `client_order_id`, so it looks that up. PM US orders have no client order id, so it reads
  the market's open orders, then its recent trade activity (each trade's own execution carries
  the order id) and the position change. (PM US has a private order WebSocket,
  `wss://api.polymarket.us/v1/ws/private`, that the bot does not use yet; measured 2026-12-22, it
  delivers a fill about 4 ms before the synchronous reply.) Only one
  order per PM market may be in flight at a time, so the match is unambiguous.
- **First leg rejected or unfilled:** no position exists, so the trade is dropped. This is the
  cheap failure, which is why the leg more likely to be rejected goes first: PM US while its
  stopgap is in play, otherwise the less liquid leg.
- **Second leg rejected after the first filled:** the first leg is naked. The hedge loop
  retries the second leg at the break-even price while the book still allows it, within
  `hedge_max_loss_per_contract`, and otherwise unwinds the first leg with an IOC sell. Each
  retry re-reads the book; none waits longer than PM's 5 s window.
- **PM `synchronousExecution`** is used with `maxBlockTime` ≤ 4 s, so our own wait ends before
  PM's stopgap and a missing response means "unknown", not "rejected".

### 7.1a Fast path from edge to order

Everything between a book update and the first order byte stays in memory; network calls run
in the background. Measured on a laptop (2026-12-01): pricing a pair over 10-level books takes
14 µs, Treasury sizing 7 µs and an Ed25519 request signature 29 µs (RSA-2048: 551 µs), against
~85–100 ms of feed delay from California and an estimated ~70–100 ms order round trip. The
budget is therefore network, and the rules are:

**Kalshi rate limits (docs, 2026-12-02).** Basic tier: 200 read and 100 write tokens per
second, 10 tokens per request (about 20 reads and 10 orders per second), and
`GET /portfolio/balance` has its own bucket of 1 per second with no burst. Back-to-back balance
reads return 429, so balances are refreshed in the background and never read on the trade
path. The Advanced tier (300 / 300) is one API call away once 1 of the last 100 orders came
through the API.

1. **No I/O before the first order.** Balances, positions and reservations come from the
   Treasury's in-memory state, refreshed in the background every 30 s and from the account's
   own fills; §7.1 step 1 reads that state, never a REST endpoint.
2. **Warm connections.** One persistent HTTPS connection per venue order API, kept open with
   periodic lightweight authenticated reads, so no order pays a TCP + TLS handshake.
   Measured (2026-12): a new connection costs Kalshi ~250–330 ms against ~82 ms warm, and PM US
   ~200–290 ms against ~115–155 ms. httpx closes idle connections after 5 s by default; Kalshi
   closes them after 60–120 s idle, PM US kept one through 300 s.
   **Implemented:** the order clients (Kalshi `_http`; PM US `_api` on `api.polymarket.us`, and
   the gateway client) never expire idle connections on our side. Each venue client has a
   keep-alive task (`venues/keepalive.py`), started by the monitor and the latency probe, that
   checks every 5 s and, when the order client's last response is more than `KEEPALIVE_S` (30 s)
   old, sends one signed read without retries: Kalshi `GET /portfolio/orders?status=resting&limit=1`
   (not the balance, which has its own 1-per-second bucket), PM US `GET /v1/account/balances`.
   Every response on that client, orders and background reads alike, counts as activity. The
   read takes a rate-limit token only if one is free at once, so it never queues ahead of an
   order; failures are logged and retried on the next check. The hourly latency probe places one
   extra order per venue after 150 s without orders and records its round trip and whether it
   opened a new connection (`latency_probes.idle_ms`, `idle_new_connection`), outside the median
   that sets the paper delay.
3. **Ed25519 keys** on both venues (PM US keys are Ed25519; the Kalshi key must be created as
   Ed25519, not RSA).
4. **Prebuilt orders.** Each monitored pair keeps its order bodies ready; at send time only
   price, size, timestamp and signature are filled in.
5. **Stage timestamps.** Every decision records detect, decide, send, ack and fill times
   (monotonic clock plus wall clock), so latency is measured per stage rather than guessed.

**Open experiment: sequential vs simultaneous legs.** Sequential (§7.1) sizes the second leg to
the first leg's actual fill, at the cost of one round trip (~100 ms) in which the second book
can move. Simultaneous sends both IOC legs at once, saving that round trip but leaving a naked
leg whenever only one fills, and sizing neither to the other. The paper trader replays both
policies on the same recorded books and latency samples and compares net P&L after hedge and
unwind costs; the live executor uses whichever wins, and the choice is revisited once real
fill data exists.

**Implemented (`execution/`, 2026-12-02).** `Executor` runs §7.1 with the PM US leg first,
the second leg sized to the first's fill at break-even then retried `hedge_retries` (2) times
within `hedge_max_loss_per_contract` (3¢), and a reduce-only IOC unwind at the bid minus
`unwind_slippage` (5¢). Unknown orders are resolved from Kalshi orders by client order id, or
from PM US open orders and trades after its stopgap; an unresolved order halts. `RiskManager`
holds the pilot limits below and the `data/HALT` file, `TradeJournal` the `trades` table, and
`moneymaker trade-pair` is the hand-triggered stage-1 entry point. Not yet built: automatic
entries from the monitor, the latency breaker, and 30 s reconciliation.

### 7.2 Risk controls (all enforced in `RiskManager`, outside the strategy)

| Control | Default (start small) |
|---|---|
| Max notional per pair | $50 |
| Max notional per venue | $500 |
| Max unhedged notional (global) | $25. Any breach halts new entries |
| Max daily realized loss | $25. Kill switch: halt and cancel all open orders |
| Stale data | No entries if either book's age > 1.5 s or its WS is reconnecting |
| Venue latency | No entries on a venue while its order acknowledgement p90 over the last 5 min exceeds 1 s, its feed delay (§5.4 leg timing) p90 exceeds 1 s, or it rejected an order for latency in the last 5 min; resumes after 5 min clear |
| Clock skew | Halt if local clock vs exchange > 5 s (PM US rejects at 30 s) |
| Rules drift | Suspend a pair whenever either market's rules hash changes |
| Reconciliation | Every 30 s, compare the internal positions/balances with each venue's portfolio API; any mismatch halts |
| Order rate | Client-side token buckets below the venue limits (Kalshi writes 10/s; PM 25/s shared) |
| Manual kill | The `moneymaker halt` CLI, plus a `HALT` file that is checked every loop |

The order-placement code path is **disabled by default** (`LIVE_TRADING=false`). It is enabled per
venue only after: eligibility is verified, PM `BUY_SHORT` price semantics are confirmed, Kalshi fees
are reconciled, and the Phase 4 exit criterion is met.

### 7.3 Capital across venues (`Treasury`)

Every pair pays $1 on exactly one venue, so cash moves toward the venue whose leg won. Buying
Kalshi YES at 0.45 and PM NO at 0.50 changes Kalshi cash by +0.55 and PM by −0.50 per contract
on YES, or −0.45 and +0.50 on NO. Over many trades the split is a random walk of about ±$0.50
per contract, and correlated outcomes (every BTC pair settling YES in the same rally) move a
batch at once. The bot never moves money between venues; it sizes against both balances,
steers toward the venue with more cash, and alerts when a manual transfer is due.

**No withdrawals or transfers, ever.** The bot trades only with the cash already in each
account and never moves money out of an account or between accounts. One owner-run exception:
`moneymaker kalshi-transfer` moves cash between shards of the owner's own Kalshi event-contract
account (§7.3 shards), through `venues/kalshi/transfer.py`, which accepts only that endpoint and
its status read. Only `cli.py` imports it, enforced by a test, and the trading allowlists still
refuse it; it needs a key with transfer scope, which a trading key restricted to
`read` + `write::trade` will not have. This is enforced three
ways:

1. **Keys.** The Kalshi trading key is created with `read` + `write::trade` only. The PM US key
   is a developer-portal key, which the docs give no withdrawal endpoint; confirm with support
   (§9 question 8).
2. **Code.** Each venue client sends authenticated requests only to an explicit allowlist of
   method + path pairs (market data, balance, positions, orders, fills, settlements, order
   create/cancel). Anything else raises before signing. No transfer, withdrawal, deposit,
   subaccount or API-key endpoint is on the list, and a test fails if one is added.
3. **Balances.** Keep only the trading balance on each venue; that, not the code, is the real
   cap on any loss.

**Balances (verified against the docs, 2026-11-30).**

| | Kalshi | PM US |
|---|---|---|
| Spendable cash | `GET /portfolio/balance` → `balance` (cents, "available"); confirm whether it already excludes resting orders, otherwise subtract the cost of this account's resting orders from `GET /portfolio/orders` (`/portfolio/summary/total_resting_order_value` is for FCM members only) | `GET /v1/account/balances` → `buyingPower` (after open orders); `unsettledFunds` is "not yet available to trade" |
| Positions | `GET /portfolio/positions` | `GET /v1/portfolio/positions` |
| Payouts | `GET /portfolio/settlements` | `GET /v1/portfolio/activities` with `ACTIVITY_TYPE_POSITION_RESOLUTION`: `side` LONG means YES won and SHORT means NO won, and the payout is $1 per winning contract in `beforePosition` (checked on a real resolution, 2026-11-30) |
| Fills | `GET /portfolio/fills` (`fee_cost`) | Trade activities: the account's own `aggressorExecution` or `passiveExecution` (by `isAggressor`) has the order id, side, `lastPx` in YES terms and `commissionNotionalCollected`, negative for maker rebates; none of this is in the documented schema |
| Key permissions | Scoped at creation: trading key gets `read` + `write::trade` only, never `write::transfer` or `write` | No scoping documented for developer-portal keys |
| Withdrawal APIs | Only `POST /margin/settlement_balance_withdrawal` on the separate Klear clearing API, with an admin bearer token and an MFA code; trade-API keys cannot call it | Only the partner `CashMovementService/CreateCashMovement`, firm-scoped and needing `write:cash-movements`; retail withdrawals go to the original payment method |

**Kalshi exchange shards (docs, 2026-12-02).** Kalshi runs separate matching engines
("exchange indexes"): 0 is the catch-all, 1 combos, 2 crypto and commodities, 3 some sports.
An order can only use cash on its market's shard, and Kalshi does not move cash for API orders.
Its automatic rebalancing only moves $100 or more. The bot never transfers between shards: the
owner keeps trading cash on shard 2, with `moneymaker kalshi-transfer` or the website. Markets carry
`exchange_index`, sizing reads that shard's balance (`GET /portfolio/balance?exchange_index=`),
and cancels always send `market_ticker` so they reach the right shard.

**Sizing (`treasury.py`).** For each venue, `free = spendable − reserved − buffer`, where
`reserved` is the cost plus fees of this process's orders sent since the last balance read and
`buffer` is 10% of the venue's equity, kept for hedge-loop retries and unwinds. Equity is
spendable cash plus positions marked at the bid; reserved cash is still inside spendable until
a balance read reflects the order. A balance read that began after a reservation was made
clears it, except for orders whose outcome is unknown, which stay reserved until resolved.

A trade's size is the largest whole number of contracts within every cap: book depth (§5.1),
each venue's `(free − $0.01) / cost_per_contract` (the cent covers per-order fee rounding), the
$50 per-pair notional and each venue's remaining room under its $500 notional (open exposure
plus reservations). Each leg's cost per contract is its average fill price plus its unrounded
fee. Every decision records the caps and which one bound (`depth`, `pair_limit`,
`cash_<venue>`, `venue_limit_<venue>`), so adding capital is justified only when `cash_*` binds
often.

**Target split.** Each venue's target share of total equity is an exponential average of its
share of spending per executed trade over about 50 trades, starting at 50/50 and clamped to
20–80%, so a strategy that habitually holds the expensive leg on one venue does not keep
flagging that venue as short.

**Transfers.** When a venue's equity share falls below 60% of its target (30% at a 50/50
target), the bot raises a `capital.rebalance` alert with the transfer that would bring it back
to target. Transfers are manual (withdraw to bank, deposit to the other venue) and slow: PM US
deposits take 3–4 business days to clear for withdrawal by ACH or debit card and 1 business day
by wire, withdrawals follow deposits first-in-first-out back to the original method, and ACH
deposits give instant buying power for part of the amount. Kalshi's transfer timing is not in
its API docs. The buffer and thresholds must therefore absorb several days of drift.

**Steering and hard stop (under revision).** The earlier draft penalized directions that spend
on the venue below target and stopped trades that spend on a venue under 15%. Both are on
hold: every pair spends on both venues, so the stop would halt all trading, and with fair
prices the expected payout on each venue equals what it spends, so steering changes where cash
is locked until settlement but not where equity drifts. See §9 question 11.

**Settlement latency.** Neither venue documents how long after resolution a payout becomes
spendable ("typically shortly after expiration" on Kalshi; PM `unsettledFunds` until then).
Measure it on the 1-contract test trades, which on 15-minute markets settle within the hour;
cash counts as spendable only once the venue reports it so.

## 8. Storage and services

**Removed (2026-12-20).** A `moneymaker sync` copy to a Supabase Postgres project was built on
2026-12-09 but never switched on, and was removed. SQLite on the server is the store of record;
the research box keeps its own copy (`data/research.db`, docs/RESEARCH.md). The Postgres plan
below is kept for reference only.

- **Postgres:**
  - `markets` (with `rules_hash`, embedding via pgvector)
  - `matches`
  - `book_tops` (sampled, for research)
  - `opportunities`
  - `orders`, `fills`, `positions`
  - `ledger` (double-entry: cash, fees, settlement payouts per venue)
- **Redis:** pub/sub of book tops and opportunities for the dashboard, plus the halt flag. It is
  never the source of truth.
- **FastAPI:** read endpoints for the dashboard (matches review queue, opportunities, positions,
  P&L) and the review approve/reject actions. Bound to localhost / authenticated. It never exposes
  order placement.
- **Next.js dashboard:** match review UI (rules side-by-side + Jev answers), live opportunities, P&L.
- **Docker Compose:** postgres+pgvector, redis, the bot, the api and the dashboard.

## 9. Roadmap and open questions

| Phase | Deliverable | Gate to next |
|---|---|---|
| 1 ✅ | Adapters, normalized books, CLI | Live WS verified on both venues with keys |
| 2 🚧 | Retrieval + Jev classification + review queue (built; needs Jev key + labels) | ≥ 200 labelled pairs; measured precision |
| 3 | Fee model + opportunity engine + persistence | Fee model reconciled to actual fills |
| 4 | Paper trader with latency injection | 2 weeks net-positive, ≥ 90% leg completion |
| 5 | Live executor + RiskManager, tiny limits | 30 days live within risk limits |
| 6 | Speed (snapshot resync, colocated region), capital recycling, maker-side quoting | — |

Open questions:
1. PM US `BUY_SHORT` price quoting: YES or NO terms? Evidence so far says YES. The concepts page
   says "the price always refers to the YES side"; a real buy-NO order was recorded as intent
   `BUY_SHORT`, side `SELL`, action `BUY`, filled at `avgPx` 0.655 while the position's average
   was 0.345 (= 1 − 0.655), and its limit was 0.555, which is a sensible slippage limit only in
   YES terms. Confirm with `moneymaker probe-pm-short`, which rests a 1-contract order at a
   price that cannot fill under either reading and checks which book level it joins; PM NO-side
   orders are refused until `PM_SHORT_PRICE_VERIFIED=true`.
2. Kalshi fee schedule details: exact per-series multipliers and rounding. Get the PDF and reconcile.
3. PM US WS connection and subscription limits are undocumented. Measure them.
4. PM US `/v1/markets` has no event linkage field in practice (`eventSlug` absent). Event
   grouping may need `/v1/events` with nested markets.
5. Account-level terms: confirm that automated API trading and the planned volume are permitted
   under each venue's member agreement, and check any position limits on the target contracts.
6. Kalshi `balance`: does "available" already exclude cash held by resting orders? Check with
   one resting order.
7. PM US `buyingPower`: does it also exclude `unsettledFunds`, `marginRequirement` and
   `balanceReservation`? Check after the first settlement.
8. Can PM US developer-portal keys withdraw or transfer funds? Ask support; until answered,
   treat the PM key as able to do anything the account can.
9. Payout latency on each venue, from market close to spendable cash (§7.3).
10. PM US fee reconciliation: one real taker fill of 26.08 contracts at 0.655 was charged $0.65,
    implying Θ ≈ 0.110 for that sports market (0.1095–0.1112 under cent rounding), and the maker
    was paid a $0.06 rebate. Compare against each market's `feeCoefficient` on the test trades;
    the fee model does not yet credit maker rebates.
11. Capital steering: should ranking prefer directions that lock less cash on the venue with less
    free cash (which keeps it trading longer before a transfer), and should a venue with
    exhausted free cash halt all new entries or only shrink them through the `cash_*` cap?
