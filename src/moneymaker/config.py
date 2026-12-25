from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kalshi_env: Literal["prod", "demo"] = "prod"
    kalshi_key_id: str | None = None
    kalshi_private_key_path: Path | None = None

    polymarket_us_key_id: str | None = None
    polymarket_us_secret_key: SecretStr | None = None

    typesafe_api_key: SecretStr | None = None
    typesafe_model: str = "jev-1.14.0"
    match_db_path: Path = Path("data/matches.db")

    gemini_api_key: SecretStr | None = None
    openrouter_api_key: SecretStr | None = None
    embedding_model: str = "gemini-embedding-2"

    http_timeout_s: float = 10.0
    order_timeout_s: float = 5.0
    keepalive_s: float = 30.0
    http2: bool = True
    """Talk HTTP/2 to the venues' REST APIs: orders sent at the same moment, such as legs of
    trades on different pairs, share one warm connection instead of each extra order opening
    a new one (about 22 ms of TCP and TLS from Ashburn). HTTP2=false falls back to HTTP/1.1."""
    live_trading: bool = False
    pm_short_price_verified: bool = False
    # Which Polymarket US create-order endpoint orders go to. v2 (POST /v2/orders, the YES book
    # as BID/ASK) puts an IOC buy on the book about 37 ms sooner than v1 (measured 2026-12-22:
    # median 14 vs 51 ms from send); v1 is kept as a fallback. Cancels use v1 either way.
    pm_order_api: Literal["v1", "v2"] = "v2"
    fees_verified: bool = False
    # off: no trader. paper: simulated fills only. dry-run: paper plus a live trader that makes
    # the live decisions against real balances and positions, builds and signs each real order
    # and logs it instead of sending it, filling it in the simulator. live: paper plus a live
    # trader that sends real orders; it needs LIVE_TRADING=true, FEES_VERIFIED=true and
    # PM_SHORT_PRICE_VERIFIED=true or the monitor refuses to start (docs/LIVE.md).
    auto_trading: Literal["off", "paper", "dry-run", "live"] = "off"
    # Live trader limits (dry-run uses the same ones). Entry ages come from the paper settings,
    # so the live trader enters on exactly the paper trader's rule.
    live_max_contracts: Decimal = Decimal(1)
    live_max_pair_notional: Decimal = Decimal(10)
    live_max_venue_notional: Decimal = Decimal(50)
    live_max_unhedged_notional: Decimal = Decimal(5)
    live_max_daily_loss: Decimal = Decimal(10)
    # Trades running at once (each on its own markets; each trade's legs stay sequential), and
    # the first-leg notional all of them together may have unhedged; None means
    # live_max_unhedged_notional times live_max_in_flight.
    live_max_in_flight: int = 3
    live_max_open_unhedged_notional: Decimal | None = None
    # Halt after this many live trades whose first leg filled (bought anything) since the
    # monitor started; 0 means no cap. A first live session should use a small number and be
    # reviewed.
    live_trade_cap: int = 0
    # True: the live (or dry-run) trader runs in its own process (moneymaker live-trader) and
    # the monitor keeps only its desk: position checks, alerts and the phone buttons
    # (docs/LIVE.md, "Two processes"). False: the monitor trades itself, as before.
    live_process: bool = False
    # Venue positions and resting orders are compared with the bot's own fills this often;
    # trades are refused while the last good comparison is older than live_reconcile_stale_s.
    live_reconcile_s: float = 30.0
    live_reconcile_stale_s: float = 120.0
    # Slow-venue pause: no live entries on either venue after a venue's order round trips (the
    # last live_slow_window orders within 5 minutes) reach a p90 above live_max_ack_ms, or it
    # rejects an order for latency. After live_slow_pause_s, three signed reads on that venue's
    # order host each under live_health_check_ms resume entries; otherwise the wait doubles,
    # up to live_slow_pause_max_s, before the next check.
    live_max_ack_ms: float = 1000.0
    live_slow_window: int = 5
    live_slow_pause_s: float = 30.0
    live_slow_pause_max_s: float = 300.0
    live_health_check_ms: float = 300.0
    # Balance alerts: warn when a venue's cash at its recent drain rate (from settled live
    # trades over live_drain_days) lasts fewer than live_balance_alert_days.
    live_balance_alert_days: float = 5.0
    live_drain_days: float = 3.0
    # Dry-run keeps virtual cash per venue: these starting amounts (or the real balances when
    # unset), minus what its trades spent, plus unwind proceeds and settlement payouts, so cash
    # runs out on one side as it would live. Set them to try a funding plan before depositing.
    dry_run_kalshi_cash: Decimal | None = None
    dry_run_pm_cash: Decimal | None = None
    # When the virtual cash starts (UTC, e.g. 2026-12-21T19:51:34Z): dry-run trades since then,
    # and their settlements, count across restarts. Unset, it starts at each monitor start.
    dry_run_since: datetime | None = None
    paper_pm_latency_ms: float = 200.0
    paper_kalshi_latency_ms: float = 100.0
    # sampled: each simulated order waits a random placement time from the last few hours of
    # latency probes, so some trades see the slow tail; median: every order waits the newest
    # probe's median. Either falls back to the settings above with no recent probe.
    paper_latency_mode: Literal["sampled", "median"] = "sampled"
    paper_cash: Decimal = Decimal(1000)
    paper_min_signal_age_s: float = 2.0
    # A second paper trader with its own entry age, run beside the first on the same signals
    # and books so two ages can be compared; it journals to paper_trades_shadow and halts with
    # data/HALT.shadow. 0 turns it off.
    paper_shadow_min_signal_age_s: float = 0.0
    # In the last paper_late_window_s seconds before a pair settles (or when its close time is
    # unknown), the main paper trader waits this entry age instead of paper_min_signal_age_s:
    # an early entry near close is the one most often left with one leg filled. 0 turns it off.
    paper_late_min_signal_age_s: float = 0.0
    paper_late_window_s: float = 300.0
    # Paper and live: an edge older than its entry age but under the 1 c minimum is passed over
    # without using up its episode, which trades once (if) it reaches the minimum.
    paper_wait_min_edge: bool = False
    paper_max_book_age_s: float = 10.0
    paper_first_leg_limit: Literal["planned", "edge"] = "planned"
    # How far below break-even a second-leg retry may hedge, for paper, dry-run and live alike.
    # fixed: up to hedge_max_loss_per_contract. cheaper: up to what unwinding the first leg
    # would lose per contract right now, read from the book the unwind sells into (fees
    # included), so the trade hedges or unwinds, whichever loses less; never more than
    # hedge_max_loss_cap, which is also the allowance when that book could not take the unwind.
    hedge_rule: Literal["fixed", "cheaper"] = "fixed"
    hedge_max_loss_per_contract: Decimal = Decimal("0.03")
    hedge_max_loss_cap: Decimal = Decimal("0.10")
    # Seconds paper waits after each Polymarket buy to refill it against PM's book as PM itself
    # had it when the order arrived (by PM's timestamps, counting updates published late); a
    # trade the check would not have filled is journaled as a no fill. 0 turns it off.
    paper_pm_clock_check_s: float = 2.0
    # The PM clock check reads each first leg this long after it reached PM (the replay's
    # calibrated PM fill delay, `moneymaker research-calibrate`); 0 reads it at arrival.
    paper_pm_fill_delay_ms: float = 0.0
    # Paper trades are refused while a venue's newest message was read more than this long
    # after the exchange stamped it (0 turns a check off). Typical p95: Kalshi 60-75 ms;
    # Polymarket 120 ms on the server, about 310 ms on the mini.
    paper_max_kalshi_feed_lag_ms: float = 150.0
    paper_max_pm_feed_lag_ms: float = 400.0
    paper_max_start_delay_ms: float = 100.0
    # Paper trades are also refused while a venue has sent no book update for this long (0
    # turns a check off): a stalled feed sends nothing, so the lag check above cannot see it.
    # PM's longest normal pause is about 200-500 ms a minute on the server.
    paper_max_pm_silence_ms: float = 500.0
    paper_max_kalshi_silence_ms: float = 0.0
    # After a lag or silence breach, paper trades stay refused for factor x the worst breach of
    # the run (lag or silence in ms), held between min and max: a 260 ms lag holds about
    # 0.8 s, anything past about 670 ms the full 2 s. A feed that just recovered often breaches
    # again within a second or two. Factor 0 turns the hold off.
    paper_feed_cooldown_factor: float = 3.0
    paper_feed_cooldown_min_ms: float = 300.0
    paper_feed_cooldown_max_ms: float = 2000.0
    ntfy_topic: SecretStr | None = None
    # Topic for the dry-run or live trader's own alerts (each trade, low cash, position
    # mismatches); unset sends them to NTFY_TOPIC with the status.
    ntfy_trades_topic: SecretStr | None = None
    ntfy_server: str = "https://ntfy.sh"
    # Halt and Resume buttons on the alerts (execution/control.py): a private topic the trader
    # listens to, and the token a button must carry. Both unset: no buttons.
    ntfy_control_topic: SecretStr | None = None
    control_token: SecretStr | None = None
    notify_every_hours: float = 2.0
    survival_engine: Literal["off", "on", "alternate"] = "off"
    # Episodes that started earlier are left out of survival fits, calibration and episode
    # reports. Before update batching went live (Dec 15 22:20 UTC) the event loop fell up to
    # seconds behind in bursts: episodes closed late and separate short edges merged into one
    # long one, so durations past about 0.1 s are overstated. Empty uses all data.
    episodes_valid_since: datetime | None = datetime(2026, 12, 15, 22, 20, tzinfo=UTC)
    survival_alternate_min: float = 60.0
    survival_book_depth: int = 5
    survival_max_age_s: float = 5.0
    survival_record_age_s: float = 30.0
    survival_keep_min_s: float = 0.25
    survival_short_sample: float = 0.10
    survival_tick_ms: float = 10.0
    survival_pm_latency_ms: float = 250.0
    survival_kalshi_latency_ms: float = 100.0
    survival_recovery_s: float = 2.0
    survival_queue_max: int = 50_000
    # Every this many ms while recording, one pair_marks row per watched 15-minute pair (best
    # bid and ask of both books and their message counts). 0 turns marks off.
    survival_mark_ms: float = 250.0
    survival_fit_days: float = 7.0
    survival_min_at_risk: int = 30
    survival_refit_min: float = 60.0
    # Research box (docs/RESEARCH.md): the mini pulls the server's research tables into
    # research_db over ssh and keeps everything it pulls.
    research_db: Path = Path("data/research.db")
    research_ssh_host: str = "ashburn"
    research_server_db: str = "/home/moneymaker/MoneyMaker/data/matches.db"
    research_server_user: str = "moneymaker"
    research_window_days: float = 7.0
    research_smooth_s: float = 0.03
    research_bootstrap: int = 2000
    research_reports_dir: Path = Path("data/reports")
    pm_fee_theta: Decimal | None = None
    kalshi_fee_quantum: Decimal = Decimal("0.01")
    ws_ping_interval_s: float = 10.0
    kalshi_ws_silence_s: float = 30.0
    # Sockets on Kalshi's book feed, each keeping its own books; the stream follows whichever
    # holds the newest state (venues/kalshi/client.py _stream_redundant). Kalshi delivers to
    # sockets at different times: in a 6-socket test (2026-12-25), when one was over 150 ms
    # late the first of six had the delta a median 105 ms after its stamp, against 247 ms.
    kalshi_ws_connections: int = 1
    kalshi_ws_stagger_s: float = 0.5
    # The Kalshi book feed's client: "websockets"; "picows" (frames parsed in C and applied
    # in the read callback); or "relay", reading the moneymaker-kalshi-relay service's books
    # (venues/kalshi/relay.py) and falling back to one direct connection while it is down.
    kalshi_ws_client: str = "websockets"
    # The Kalshi book relay (venues/kalshi/relay.py): its socket, which the "relay" client
    # reads, and how many connections the relay process keeps to Kalshi.
    kalshi_relay_socket: str = "data/kalshi-relay.sock"
    kalshi_relay_connections: int = 6
    feed_stale_s: float = 10.0
    reconnect_max_backoff_s: float = 30.0
    # Sockets on PM's book feed. Sockets land on PM backends that each sample the book on
    # their own timing, so more sockets see newer states sooner (2026-12-24: 2 -> 6 cut the
    # median wait for a new state ~20 ms, p99 ~30 ms; README).
    pm_ws_connections: int = 6
    # The live process measures PM's private websocket against each order's HTTP reply on a
    # thread of its own (venues/polymarket_us/private_ws.py); it changes no trading.
    pm_private_ws_watch: bool = True
    pm_ws_stagger_s: float = 3.0

    @property
    def kalshi_rest_url(self) -> str:
        """Returns the Kalshi REST base URL for the configured environment."""
        if self.kalshi_env == "demo":
            return "https://external-api.demo.kalshi.co/trade-api/v2"
        return "https://external-api.kalshi.com/trade-api/v2"

    @property
    def kalshi_ws_url(self) -> str:
        """Returns the Kalshi WebSocket URL for the configured environment."""
        if self.kalshi_env == "demo":
            return "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"
        return "wss://external-api-ws.kalshi.com/trade-api/ws/v2"


@lru_cache
def get_settings() -> Settings:
    """Returns the process-wide settings, loaded once from the environment and .env."""
    return Settings()
