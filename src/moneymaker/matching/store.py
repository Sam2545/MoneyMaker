from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

from moneymaker.models import Market

SCHEMA = """
CREATE TABLE IF NOT EXISTS embeddings (
    text_hash TEXT NOT NULL,
    model TEXT NOT NULL,
    vector BLOB NOT NULL,
    PRIMARY KEY (text_hash, model)
);
CREATE TABLE IF NOT EXISTS markets (
    venue TEXT NOT NULL,
    market_id TEXT NOT NULL,
    snapshot TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (venue, market_id)
);
CREATE TABLE IF NOT EXISTS classifications (
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    inputs_hash TEXT NOT NULL,
    model TEXT NOT NULL,
    prompt_version INTEGER NOT NULL,
    answers TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (kalshi_id, pm_id, inputs_hash, model, prompt_version)
);
CREATE TABLE IF NOT EXISTS matches (
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    status TEXT NOT NULL,
    relation TEXT,
    polarity TEXT,
    direction TEXT,
    inputs_hash TEXT NOT NULL,
    similarity REAL,
    scores TEXT,
    flags TEXT,
    reasons TEXT,
    decided_by TEXT NOT NULL,
    note TEXT,
    updated_at TEXT NOT NULL,
    reviewed_at TEXT,
    PRIMARY KEY (kalshi_id, pm_id)
);
CREATE TABLE IF NOT EXISTS observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    label TEXT NOT NULL,
    contracts REAL NOT NULL,
    net REAL NOT NULL,
    net_per_contract REAL NOT NULL,
    top_marginal REAL,
    capital REAL NOT NULL,
    annualized REAL
);
CREATE INDEX IF NOT EXISTS observations_pair ON observations (kalshi_id, pm_id, observed_at);
CREATE TABLE IF NOT EXISTS opportunities (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    label TEXT NOT NULL,
    asset TEXT,
    template TEXT,
    started_at TEXT NOT NULL,
    ended_at TEXT NOT NULL,
    duration_s REAL NOT NULL,
    max_cents_per_contract REAL NOT NULL,
    max_contracts REAL NOT NULL,
    max_net REAL NOT NULL,
    capital_at_max REAL NOT NULL,
    annualized_at_max REAL,
    updates INTEGER NOT NULL,
    open_leg TEXT,
    open_exchange_at TEXT,
    open_received_at TEXT,
    other_exchange_at TEXT,
    other_received_at TEXT,
    close_leg TEXT,
    close_exchange_at TEXT,
    close_received_at TEXT
);
CREATE INDEX IF NOT EXISTS opportunities_started ON opportunities (started_at);
"""

TIMING_FIELDS = (
    "open_leg", "open_exchange_at", "open_received_at", "other_exchange_at",
    "other_received_at", "close_leg", "close_exchange_at", "close_received_at",
)
EPISODE_FIELDS = (
    ("episode_uid", "TEXT"), ("session_uid", "TEXT"), ("end_reason", "TEXT"),
    ("censored", "INTEGER"), ("horizon", "TEXT"), ("seconds_to_close", "REAL"),
    ("open_cents", "REAL"), ("open_contracts", "REAL"), ("record_status", "TEXT"),
)
OPPORTUNITY_FIELDS = (
    "kalshi_id", "pm_id", "label", "asset", "template", "started_at", "ended_at", "duration_s",
    "max_cents_per_contract", "max_contracts", "max_net", "capital_at_max", "annualized_at_max",
    "updates", *TIMING_FIELDS, *(name for name, _ in EPISODE_FIELDS),
)

MIGRATION_1 = """
CREATE UNIQUE INDEX IF NOT EXISTS opportunities_uid ON opportunities (episode_uid);
CREATE INDEX IF NOT EXISTS opportunities_horizon ON opportunities (horizon, started_at);
CREATE TABLE IF NOT EXISTS collector_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL UNIQUE,
    started_at TEXT NOT NULL,
    code_version TEXT,
    config TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS collector_session_ends (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL UNIQUE,
    ended_at TEXT NOT NULL,
    status TEXT NOT NULL,
    ticks INTEGER,
    dropped INTEGER
);
"""

MIGRATION_2 = """
CREATE TABLE IF NOT EXISTS pair_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    status TEXT,
    template TEXT,
    asset TEXT,
    routed TEXT,
    kalshi_close TEXT,
    pm_close TEXT,
    fees TEXT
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
    phase TEXT NOT NULL,
    trigger TEXT,
    direction TEXT,
    net_cents REAL,
    contracts REAL,
    k_synced INTEGER NOT NULL,
    pm_synced INTEGER NOT NULL,
    k_seq INTEGER,
    pm_seq INTEGER,
    k_bids TEXT NOT NULL,
    k_asks TEXT NOT NULL,
    pm_bids TEXT NOT NULL,
    pm_asks TEXT NOT NULL,
    k_exchange_at TEXT,
    pm_exchange_at TEXT,
    k_age_ms REAL,
    pm_age_ms REAL
);
CREATE INDEX IF NOT EXISTS episode_ticks_uid ON episode_ticks (episode_uid, seq);
CREATE TABLE IF NOT EXISTS episode_recordings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    episode_uid TEXT NOT NULL UNIQUE,
    session_uid TEXT NOT NULL,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    end_reason TEXT,
    recorded_until TEXT NOT NULL,
    status TEXT NOT NULL,
    ticks INTEGER NOT NULL,
    dropped INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS monitor_heartbeats (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT,
    at TEXT NOT NULL,
    survival_active INTEGER NOT NULL,
    updates INTEGER NOT NULL,
    book_us_p50 REAL,
    book_us_p95 REAL,
    book_us_p99 REAL,
    loop_lag_ms_p95 REAL,
    loop_lag_ms_p99 REAL,
    survival_us_p95 REAL,
    survival_us_p99 REAL,
    survival_dropped INTEGER
);
"""

MIGRATION_3 = """
CREATE TABLE IF NOT EXISTS survival_fits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fit_uid TEXT NOT NULL,
    session_uid TEXT,
    fit_at TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    stratum TEXT NOT NULL,
    parent TEXT,
    n_episodes INTEGER NOT NULL,
    n_terminated INTEGER NOT NULL,
    n_censored INTEGER NOT NULL,
    n_open INTEGER NOT NULL,
    grid_step_s REAL NOT NULL,
    curve TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS survival_fits_key ON survival_fits (fit_uid, stratum);
CREATE TABLE IF NOT EXISTS survival_predictions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fit_uid TEXT NOT NULL,
    session_uid TEXT,
    episode_uid TEXT NOT NULL,
    predicted_at TEXT NOT NULL,
    sample_age_s REAL NOT NULL,
    age_s REAL NOT NULL,
    horizon_s REAL NOT NULL,
    all_c REAL NOT NULL,
    all_se REAL,
    all_at_risk INTEGER NOT NULL,
    edge_stratum TEXT, edge_c REAL,
    left_stratum TEXT, left_c REAL,
    asset_stratum TEXT, asset_c REAL,
    opener_stratum TEXT, opener_c REAL,
    entry_cents REAL,
    entry_contracts REAL,
    arrival_cents REAL,
    outcome TEXT NOT NULL,
    resolved_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS survival_predictions_at ON survival_predictions (predicted_at);
"""

MIGRATION_4 = """
CREATE TABLE IF NOT EXISTS pair_ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    received_at TEXT NOT NULL,
    trigger TEXT,
    direction TEXT,
    net_cents REAL,
    contracts REAL,
    k_synced INTEGER NOT NULL,
    pm_synced INTEGER NOT NULL,
    k_seq INTEGER,
    pm_seq INTEGER,
    k_bids TEXT NOT NULL,
    k_asks TEXT NOT NULL,
    pm_bids TEXT NOT NULL,
    pm_asks TEXT NOT NULL,
    k_exchange_at TEXT,
    pm_exchange_at TEXT,
    k_age_ms REAL,
    pm_age_ms REAL
);
CREATE INDEX IF NOT EXISTS pair_ticks_pair ON pair_ticks (kalshi_id, pm_id, received_at);
"""

MIGRATION_5 = """
UPDATE opportunities SET record_status = 'skipped'
WHERE record_status = 'recorded' AND episode_uid IN (
    SELECT episode_uid FROM episode_recordings WHERE status = 'skipped')
"""

HEARTBEAT_FIELDS_6 = (
    ("k_lag_ms_p50", "REAL"), ("k_lag_ms_p95", "REAL"), ("pm_lag_ms_p50", "REAL"),
    ("pm_lag_ms_p95", "REAL"), ("listen_ms", "REAL"), ("gc_ms", "REAL"), ("gc_runs", "INTEGER"),
)

MIGRATION_7 = """
CREATE TABLE IF NOT EXISTS episode_paths (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    episode_uid TEXT NOT NULL UNIQUE,
    session_uid TEXT,
    started_at TEXT NOT NULL,
    format INTEGER NOT NULL,
    points INTEGER NOT NULL,
    truncated INTEGER NOT NULL,
    path BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS episode_paths_started ON episode_paths (started_at);
"""
TICK_COUNTER_FIELDS_8 = (("k_updates", "INTEGER"), ("pm_updates", "INTEGER"))
MIGRATION_8 = """
CREATE TABLE IF NOT EXISTS mark_pairs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_uid TEXT NOT NULL,
    kalshi_id TEXT NOT NULL,
    pm_id TEXT NOT NULL,
    UNIQUE (session_uid, kalshi_id, pm_id)
);
-- About a million rows a day, so kept narrow: times in ms since the epoch, prices in
-- thousandths of a dollar, sizes in hundredths of a contract, all integers.
CREATE TABLE IF NOT EXISTS pair_marks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pair INTEGER NOT NULL,          -- mark_pairs.id
    at_ms INTEGER NOT NULL,
    k_synced INTEGER NOT NULL,
    pm_synced INTEGER NOT NULL,
    k_bid_mil INTEGER, k_bid_size_c INTEGER, k_ask_mil INTEGER, k_ask_size_c INTEGER,
    pm_bid_mil INTEGER, pm_bid_size_c INTEGER, pm_ask_mil INTEGER, pm_ask_size_c INTEGER,
    k_updates INTEGER NOT NULL,
    pm_updates INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS pair_marks_pair ON pair_marks (pair, at_ms);
"""
PATH_FIELDS = ("episode_uid", "session_uid", "started_at", "format", "points", "truncated",
               "path")

APPROVED = ("approved_equivalent", "approved_implication")
USER_STATUSES = (*APPROVED, "rejected", "uncertain")


def now_iso() -> str:
    """Returns the current UTC time as an ISO-8601 string."""
    return datetime.now(UTC).isoformat(timespec="seconds")


@dataclass
class Routed:
    """A routing decision for one pair, before it is merged with any stored user decision."""

    status: str
    relation: str | None = None
    polarity: str | None = None
    direction: str | None = None
    scores: dict[str, Any] | None = None
    flags: list[str] | None = None
    reasons: list[str] | None = None


async def run_read_only[T](db: sqlite3.Connection, work: Callable[[sqlite3.Connection], T]) -> T:
    """Returns work(conn) run on a worker thread with its own read-only connection to db's
    file, so a slow read does not stall the event loop; runs it in place on db itself when db
    is in memory.

    The connection uses sqlite3.Row and sees only what db had committed when it opened.
    """
    path = db.execute("PRAGMA database_list").fetchone()[2]
    if not path:
        return work(db)

    def run() -> T:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            return work(conn)
        finally:
            conn.close()

    return await asyncio.to_thread(run)


def opportunities_between(db: sqlite3.Connection, start: str, end: str) -> list[dict[str, Any]]:
    """Returns episodes whose ISO start time is in [start, end), oldest first."""
    rows = db.execute(
        "SELECT * FROM opportunities WHERE started_at >= ? AND started_at < ? "
        "ORDER BY started_at, id",
        (start, end),
    )
    return [dict(r) for r in rows]


class MatchStore:
    """SQLite persistence for embeddings, Jev answers, match statuses, and edge observations."""

    def __init__(self, path: Path | str) -> None:
        """Opens or creates the database at path and applies the schema."""
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path))
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)
        self._add_missing_columns("opportunities", TIMING_FIELDS)
        self._migrate()

    def _migrate(self) -> None:
        """Applies each numbered migration newer than the database's user_version, in order."""
        migrations = (self._migration_1, self._migration_2, self._migration_3,
                      self._migration_4, self._migration_5, self._migration_6,
                      self._migration_7, self._migration_8)
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        for number, step in enumerate(migrations, start=1):
            if number <= version:
                continue
            with self.db:
                step()
                self.db.execute(f"PRAGMA user_version = {number}")

    def _migration_1(self) -> None:
        """Adds episode end reasons, horizon and open edge, and the collector session tables."""
        have = {r["name"] for r in self.db.execute("PRAGMA table_info(opportunities)")}
        for name, kind in EPISODE_FIELDS:
            if name not in have:
                self.db.execute(f"ALTER TABLE opportunities ADD COLUMN {name} {kind}")
        for statement in MIGRATION_1.split(";"):
            if statement.strip():
                self.db.execute(statement)

    def _migration_2(self) -> None:
        """Adds the survival recording tables and per-minute monitor cost samples."""
        for statement in MIGRATION_2.split(";"):
            if statement.strip():
                self.db.execute(statement)

    def _migration_3(self) -> None:
        """Adds the survival fit and prediction tables."""
        for statement in MIGRATION_3.split(";"):
            if statement.strip():
                self.db.execute(statement)

    def _migration_4(self) -> None:
        """Adds pair_ticks, the per-pair tape that replaces per-episode episode_ticks rows."""
        for statement in MIGRATION_4.split(";"):
            if statement.strip():
                self.db.execute(statement)

    def _migration_5(self) -> None:
        """Marks episodes whose recording was skipped, which earlier code left as recorded."""
        self.db.execute(MIGRATION_5)

    def _migration_6(self) -> None:
        """Adds per-venue feed lag, listener time and garbage-collector pauses to heartbeats."""
        have = {r["name"] for r in self.db.execute("PRAGMA table_info(monitor_heartbeats)")}
        for name, kind in HEARTBEAT_FIELDS_6:
            if name not in have:
                self.db.execute(f"ALTER TABLE monitor_heartbeats ADD COLUMN {name} {kind}")

    def _migration_8(self) -> None:
        """Adds book-message counters to pair_ticks and the pair_marks table."""
        have = {r["name"] for r in self.db.execute("PRAGMA table_info(pair_ticks)")}
        for name, kind in TICK_COUNTER_FIELDS_8:
            if name not in have:
                self.db.execute(f"ALTER TABLE pair_ticks ADD COLUMN {name} {kind}")
        for statement in MIGRATION_8.split(";"):
            if statement.strip():
                self.db.execute(statement)

    def _migration_7(self) -> None:
        """Adds episode_paths: each episode's tradeable size and edge over time."""
        for statement in MIGRATION_7.split(";"):
            if statement.strip():
                self.db.execute(statement)

    def add_heartbeat(self, row: dict[str, Any]) -> None:
        """Stores one minute's monitor cost sample."""
        cols = ("session_uid", "at", "survival_active", "updates", "book_us_p50", "book_us_p95",
                "book_us_p99", "loop_lag_ms_p95", "loop_lag_ms_p99", "survival_us_p95",
                "survival_us_p99", "survival_dropped",
                *(name for name, _ in HEARTBEAT_FIELDS_6))
        with self.db:
            self.db.execute(f"INSERT INTO monitor_heartbeats ({', '.join(cols)}) "
                            f"VALUES ({', '.join('?' * len(cols))})", [row.get(c) for c in cols])

    def start_session(self, session_uid: str, started_at: str, code_version: str | None,
                      config: dict[str, Any]) -> list[str]:
        """Records a new collector session and marks earlier sessions with no end as crashed.

        Returns the session ids that were marked crashed.
        """
        crashed = [r["session_uid"] for r in self.db.execute(
            "SELECT s.session_uid FROM collector_sessions s LEFT JOIN collector_session_ends e "
            "ON e.session_uid = s.session_uid WHERE e.session_uid IS NULL")]
        with self.db:
            for uid in crashed:
                self.db.execute("INSERT INTO collector_session_ends (session_uid, ended_at, "
                                "status) VALUES (?, ?, 'crashed')", (uid, started_at))
            self.db.execute("INSERT INTO collector_sessions (session_uid, started_at, "
                            "code_version, config) VALUES (?, ?, ?, ?)",
                            (session_uid, started_at, code_version,
                             json.dumps(config, sort_keys=True, default=str)))
        return crashed

    def end_session(self, session_uid: str, ended_at: str, *, ticks: int | None = None,
                    dropped: int | None = None) -> None:
        """Records a clean end for a collector session."""
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO collector_session_ends (session_uid, "
                            "ended_at, status, ticks, dropped) VALUES (?, ?, 'clean', ?, ?)",
                            (session_uid, ended_at, ticks, dropped))

    def close(self) -> None:
        """Closes the database connection."""
        self.db.close()

    def get_embeddings(self, hashes: Iterable[str], model: str) -> dict[str, np.ndarray]:
        """Returns cached vectors for the given text hashes under model."""
        out: dict[str, np.ndarray] = {}
        hashes = list(hashes)
        for i in range(0, len(hashes), 500):
            chunk = hashes[i : i + 500]
            rows = self.db.execute(
                f"SELECT text_hash, vector FROM embeddings WHERE model = ? "
                f"AND text_hash IN ({','.join('?' * len(chunk))})",
                [model, *chunk],
            )
            for row in rows:
                out[row["text_hash"]] = np.frombuffer(row["vector"], dtype=np.float32)
        return out

    def put_embeddings(self, vectors: dict[str, np.ndarray], model: str) -> None:
        """Stores vectors keyed by text hash under model."""
        self.db.executemany(
            "INSERT OR REPLACE INTO embeddings (text_hash, model, vector) VALUES (?, ?, ?)",
            [(h, model, v.astype(np.float32).tobytes()) for h, v in vectors.items()],
        )
        self.db.commit()

    def put_markets(self, markets: Iterable[Market]) -> None:
        """Stores a JSON snapshot of each market for later review."""
        ts = now_iso()
        self.db.executemany(
            "INSERT OR REPLACE INTO markets (venue, market_id, snapshot, updated_at) "
            "VALUES (?, ?, ?, ?)",
            [(str(m.venue), m.venue_market_id, m.model_dump_json(), ts) for m in markets],
        )
        self.db.commit()

    def get_market(self, venue: str, market_id: str) -> Market | None:
        """Returns the stored snapshot of a market, or None."""
        row = self.db.execute(
            "SELECT snapshot FROM markets WHERE venue = ? AND market_id = ?", (venue, market_id)
        ).fetchone()
        return Market.model_validate_json(row["snapshot"]) if row else None

    def get_classification(
        self, kalshi_id: str, pm_id: str, inputs_hash: str, model: str, prompt_version: int
    ) -> dict[str, Any] | None:
        """Returns cached Jev answers for this exact pair, inputs, model and prompt version."""
        row = self.db.execute(
            "SELECT answers FROM classifications WHERE kalshi_id = ? AND pm_id = ? "
            "AND inputs_hash = ? AND model = ? AND prompt_version = ?",
            (kalshi_id, pm_id, inputs_hash, model, prompt_version),
        ).fetchone()
        return json.loads(row["answers"]) if row else None

    def put_classification(
        self,
        kalshi_id: str,
        pm_id: str,
        inputs_hash: str,
        model: str,
        prompt_version: int,
        answers: dict[str, Any],
    ) -> None:
        """Stores Jev answers for a pair."""
        self.db.execute(
            "INSERT OR REPLACE INTO classifications VALUES (?, ?, ?, ?, ?, ?, ?)",
            (kalshi_id, pm_id, inputs_hash, model, prompt_version, json.dumps(answers), now_iso()),
        )
        self.db.commit()

    def get_match(self, kalshi_id: str, pm_id: str) -> sqlite3.Row | None:
        """Returns the stored match row for a pair, or None."""
        return self.db.execute(
            "SELECT * FROM matches WHERE kalshi_id = ? AND pm_id = ?", (kalshi_id, pm_id)
        ).fetchone()

    def upsert_routed(
        self,
        kalshi_id: str,
        pm_id: str,
        inputs_hash: str,
        similarity: float,
        routed: Routed,
        *,
        commit: bool = True,
    ) -> str:
        """Merges a routing decision into the stored match and returns the resulting status.

        A user decision on unchanged inputs is kept. An approved pair whose inputs changed
        becomes suspended. Otherwise the routed status replaces the stored one.
        """
        existing = self.get_match(kalshi_id, pm_id)
        status, decided_by = routed.status, "auto"
        reasons = list(routed.reasons or [])
        relation, polarity, direction = routed.relation, routed.polarity, routed.direction
        if existing is not None and existing["decided_by"] == "user":
            if existing["inputs_hash"] == inputs_hash:
                status, decided_by = existing["status"], "user"
                relation = existing["relation"]
                polarity = existing["polarity"]
                direction = existing["direction"]
            elif existing["status"] in APPROVED:
                status = "suspended"
                reasons.append("market rules or dates changed after approval")
        self.db.execute(
            """
            INSERT INTO matches (kalshi_id, pm_id, status, relation, polarity, direction,
                inputs_hash, similarity, scores, flags, reasons, decided_by, note, updated_at,
                reviewed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL)
            ON CONFLICT (kalshi_id, pm_id) DO UPDATE SET
                status = excluded.status, relation = excluded.relation,
                polarity = excluded.polarity, direction = excluded.direction,
                inputs_hash = excluded.inputs_hash, similarity = excluded.similarity,
                scores = excluded.scores, flags = excluded.flags, reasons = excluded.reasons,
                decided_by = excluded.decided_by, updated_at = excluded.updated_at
            """,
            (
                kalshi_id, pm_id, status, relation, polarity, direction, inputs_hash,
                similarity, json.dumps(routed.scores or {}), json.dumps(routed.flags or []),
                json.dumps(reasons), decided_by, now_iso(),
            ),
        )
        if commit:
            self.db.commit()
        return status

    def record_decision(
        self,
        kalshi_id: str,
        pm_id: str,
        status: str,
        *,
        relation: str | None = None,
        polarity: str | None = None,
        direction: str | None = None,
        note: str | None = None,
    ) -> None:
        """Stores a user review decision on an existing match."""
        if status not in USER_STATUSES:
            raise ValueError(f"invalid review status {status!r}")
        ts = now_iso()
        cur = self.db.execute(
            "UPDATE matches SET status = ?, relation = ?, polarity = ?, direction = ?, "
            "note = COALESCE(?, note), decided_by = 'user', reviewed_at = ?, updated_at = ? "
            "WHERE kalshi_id = ? AND pm_id = ?",
            (status, relation, polarity, direction, note, ts, ts, kalshi_id, pm_id),
        )
        if cur.rowcount != 1:
            raise KeyError(f"no match for {kalshi_id} / {pm_id}")
        self.db.commit()

    def add_observation(
        self, run_id: str, kalshi_id: str, pm_id: str, edge: Any, *, commit: bool = True
    ) -> None:
        """Stores one priced edge for a pair."""
        self.db.execute(
            "INSERT INTO observations (run_id, observed_at, kalshi_id, pm_id, label, contracts, "
            "net, net_per_contract, top_marginal, capital, annualized) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                run_id, now_iso(), kalshi_id, pm_id, edge.label, float(edge.contracts),
                float(edge.net), float(edge.net_per_contract),
                None if edge.top_marginal is None else float(edge.top_marginal),
                float(edge.capital), None if edge.annualized is None else float(edge.annualized),
            ),
        )
        if commit:
            self.db.commit()

    def review_queue(self, statuses: Iterable[str], limit: int | None = None) -> list[sqlite3.Row]:
        """Returns matches in the given statuses, highest latest net edge first."""
        statuses = list(statuses)
        sql = f"""
            SELECT m.*, o.label AS obs_label, o.contracts AS obs_contracts, o.net AS obs_net,
                   o.net_per_contract AS obs_npc, o.top_marginal AS obs_top,
                   o.annualized AS obs_ann, o.observed_at AS obs_at
            FROM matches m
            LEFT JOIN observations o ON o.id = (
                SELECT id FROM observations
                WHERE kalshi_id = m.kalshi_id AND pm_id = m.pm_id
                ORDER BY id DESC LIMIT 1
            )
            WHERE m.status IN ({','.join('?' * len(statuses))})
            ORDER BY COALESCE(o.net, -1e9) DESC, COALESCE(o.top_marginal, -1e9) DESC,
                     m.similarity DESC
        """
        if limit:
            sql += f" LIMIT {int(limit)}"
        return list(self.db.execute(sql, statuses))

    def status_counts(self) -> dict[str, int]:
        """Returns the number of matches in each status."""
        return {
            r["status"]: r["n"]
            for r in self.db.execute("SELECT status, COUNT(*) AS n FROM matches GROUP BY status")
        }

    def _add_missing_columns(self, table: str, columns: tuple[str, ...]) -> None:
        """Adds each nullable TEXT column in columns that table does not have yet."""
        have = {r["name"] for r in self.db.execute(f"PRAGMA table_info({table})")}
        for column in columns:
            if column not in have:
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN {column} TEXT")
        self.db.commit()

    def add_opportunity(self, row: dict[str, Any], path: dict[str, Any] | None = None) -> None:
        """Stores one closed opportunity episode given as a dict of OPPORTUNITY_FIELDS, and its
        size path as a dict of PATH_FIELDS when given, in one transaction."""
        self.db.execute(
            f"INSERT INTO opportunities ({', '.join(OPPORTUNITY_FIELDS)}) "
            f"VALUES ({', '.join('?' * len(OPPORTUNITY_FIELDS))})",
            [row.get(k) for k in OPPORTUNITY_FIELDS],
        )
        if path is not None:
            self.db.execute(
                f"INSERT OR IGNORE INTO episode_paths ({', '.join(PATH_FIELDS)}) "
                f"VALUES ({', '.join('?' * len(PATH_FIELDS))})",
                [path[k] for k in PATH_FIELDS],
            )
        self.db.commit()

    def opportunities_between(self, start: str, end: str) -> list[dict[str, Any]]:
        """Returns episodes whose ISO start time is in [start, end), oldest first."""
        return opportunities_between(self.db, start, end)
