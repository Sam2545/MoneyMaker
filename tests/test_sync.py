import json
import os
import re
import sqlite3
from pathlib import Path

import pytest

from moneymaker import sync
from moneymaker.execution.journal import TradeJournal
from moneymaker.matching.store import MatchStore

SCHEMA_SQL = Path(__file__).resolve().parents[1] / "deploy" / "supabase" / "schema.sql"


class FakeRemote:
    """Records inserts like a Postgres table that skips existing ids."""

    def __init__(self, fail_after=None):
        self.rows: dict[str, dict] = {}
        self.calls = 0
        self.fail_after = fail_after

    def executemany(self, query, rows):
        self.calls += 1
        if self.fail_after is not None and self.calls > self.fail_after:
            raise RuntimeError("connection lost")
        table = re.search(r"INSERT INTO moneymaker\.(\w+)", query).group(1)
        for r in rows:
            self.rows.setdefault(table, {}).setdefault((r[0], r[1]), r[1:])

    def commit(self):
        return None


def store_with(n_opps, n_paper, tmp_path):
    """Returns a sqlite connection holding n_opps episodes and n_paper paper trades."""
    path = tmp_path / "m.db"
    store = MatchStore(path)
    for i in range(n_opps):
        store.add_opportunity({
            "kalshi_id": f"K{i}", "pm_id": "p", "label": "L", "asset": "btc", "template": "t",
            "started_at": "2026-12-09T12:00:00.000+00:00",
            "ended_at": "2026-12-09T12:00:01.000+00:00", "duration_s": 1.0,
            "max_cents_per_contract": 1.0, "max_contracts": 5.0, "max_net": 0.05,
            "capital_at_max": 4.9, "annualized_at_max": None, "updates": 3})
    TradeJournal(store.db, "paper_trades")
    for _ in range(n_paper):
        store.db.execute(
            "INSERT INTO paper_trades (started_at, kalshi_id, pm_id, label, status, reason, "
            "planned, expected_net, locked_net, realized_loss, unhedged, detail) VALUES "
            "('2026-12-09T12:00:00.000+00:00', 'k', 'p', 'L', 'hedged', '', 5, 0.1, 0.1, 0, 0,"
            " ?)", (json.dumps({"plan": {"horizon": "15min"}}),))
    store.db.commit()
    store.close()
    return sqlite3.connect(path)


def test_copies_new_rows_once_in_batches(tmp_path, monkeypatch):
    """Rows should copy in batches, and a rerun should send nothing new."""
    monkeypatch.setattr(sync, "BATCH", 4)
    db = store_with(10, 2, tmp_path)
    remote = FakeRemote()
    sent = sync.run_sync(db, remote, tmp_path / "none.txt")
    assert sent == {"collector_sessions": 0, "collector_session_ends": 0, "opportunities": 10,
                    "paper_trades": 2, "trades": 0, "status_log": 0}
    assert len(remote.rows["opportunities"]) == 10 and remote.calls == 4
    assert sync.run_sync(db, remote, tmp_path / "none.txt")["opportunities"] == 0
    [(source, _)] = [k for k in remote.rows["paper_trades"] if k[1] == 1]
    assert source == sync.source_uid(db)
    detail = remote.rows["paper_trades"][(source, 1)][-1]
    assert detail == {"plan": {"horizon": "15min"}}


def test_failure_mid_way_resumes_without_gaps_or_duplicates(tmp_path, monkeypatch):
    """A failed batch should leave the cursor at the last good batch; the retry finishes."""
    monkeypatch.setattr(sync, "BATCH", 3)
    db = store_with(8, 0, tmp_path)
    remote = FakeRemote(fail_after=1)
    with pytest.raises(RuntimeError):
        sync.run_sync(db, remote, tmp_path / "none.txt")
    assert sync.cursor(db, "opportunities") == 3
    remote.fail_after = None
    sync.run_sync(db, remote, tmp_path / "none.txt")
    assert sorted(i for _, i in remote.rows["opportunities"]) == list(range(1, 9))


def test_status_copies_once_per_change(tmp_path):
    """The status file should be copied when it changes, not on every run."""
    db = store_with(0, 0, tmp_path)
    status = tmp_path / "status.txt"
    status.write_text("paper 24h: 1 trades\n")
    remote = FakeRemote()
    assert sync.run_sync(db, remote, status)["status_log"] == 1
    assert sync.run_sync(db, remote, status)["status_log"] == 0
    later = status.stat().st_mtime + 10
    os.utime(status, (later, later))
    assert sync.run_sync(db, remote, status)["status_log"] == 1


def test_failed_runs_are_counted_and_reset(tmp_path):
    """Consecutive failures should count up and reset after a success."""
    db = sqlite3.connect(tmp_path / "s.db")
    assert sync.record_failure(db, "down") == 1
    assert sync.record_failure(db, "down") == 2
    sync.record_success(db)
    assert sync.record_failure(db, "down") == 1


def test_setup_sql_grants_the_mini_insert_only_and_holds_no_password():
    """The writer role should get only USAGE and INSERT, and the file only a placeholder."""
    sql = SCHEMA_SQL.read_text().lower()
    grants = re.findall(r"grant (\w+)", sql)
    assert set(grants) == {"usage", "insert"}
    assert "password 'replace_with_a_long_random_password'" in sql
    assert len(re.findall(r"password '", sql)) == 1
    assert "create schema if not exists moneymaker" in sql
    assert sql.count("enable row level security") == 6
    assert "revoke all on schema moneymaker from public, anon, authenticated" in sql


def test_every_synced_table_and_column_exists_in_the_setup_sql():
    """Each copied table should be created with row-level security and every copied column."""
    sql = SCHEMA_SQL.read_text().lower()
    for table in sync.TABLES:
        assert f"create table if not exists moneymaker.{table.name} " in sql
        assert f"alter table moneymaker.{table.name} enable row level security" in sql
        if table.name == "trades":
            continue
        for col in table.columns:
            assert re.search(rf"\b{col}\b", sql), (table.name, col)


def test_sessions_and_episode_metadata_copy(tmp_path):
    """Collector sessions, their ends and the new episode columns should reach the remote."""
    path = tmp_path / "m.db"
    store = MatchStore(path)
    store.start_session("s1", "2026-12-12T00:00:00.000+00:00", "abc", {"scope": "crypto"})
    store.add_opportunity({
        "kalshi_id": "K", "pm_id": "p", "label": "L", "started_at": "2026-12-12T00:00:01Z",
        "ended_at": "2026-12-12T00:00:02Z", "duration_s": 1.0, "max_cents_per_contract": 1.0,
        "max_contracts": 5.0, "max_net": 0.05, "capital_at_max": 4.9, "updates": 2,
        "episode_uid": "e1", "session_uid": "s1", "end_reason": "edge_gone", "censored": 0,
        "horizon": "15min", "record_status": "not_recorded"})
    store.end_session("s1", "2026-12-12T00:01:00.000+00:00")
    store.close()
    remote = FakeRemote()
    sent = sync.run_sync(sqlite3.connect(path), remote, tmp_path / "none.txt")
    assert sent["collector_sessions"] == sent["collector_session_ends"] == 1
    [session] = remote.rows["collector_sessions"].values()
    assert session[1] == "s1" and session[4] == {"scope": "crypto"}
    [opp] = remote.rows["opportunities"].values()
    cols = sync.OPPORTUNITY_COLUMNS
    assert opp[cols.index("end_reason")] == "edge_gone"
    assert opp[cols.index("horizon")] == "15min"


def test_a_recreated_database_syncs_under_a_new_source(tmp_path):
    """A new database reuses ids 1.., so its rows must land beside the old ones, not be lost."""
    remote = FakeRemote()
    old = store_with(3, 0, tmp_path / "a")
    sync.run_sync(old, remote, tmp_path / "none.txt")
    new = store_with(3, 0, tmp_path / "b")
    assert sync.run_sync(new, remote, tmp_path / "none.txt")["opportunities"] == 3
    assert len(remote.rows["opportunities"]) == 6
    assert sync.source_uid(old) != sync.source_uid(new)


def test_a_restored_backup_switches_source(tmp_path):
    """Rows written after restoring a backup must not collide with ones the lost copy sent."""
    import shutil
    remote = FakeRemote()
    marker = tmp_path / "sync_marker.json"
    db = store_with(2, 0, tmp_path)
    sync.run_sync(db, remote, tmp_path / "none.txt", marker=marker)
    db.close()
    shutil.copy(tmp_path / "m.db", tmp_path / "backup.db")
    db = sqlite3.connect(tmp_path / "m.db")
    add = ("INSERT INTO opportunities (kalshi_id, pm_id, label, started_at, ended_at, "
           "duration_s, max_cents_per_contract, max_contracts, max_net, capital_at_max, "
           "updates) VALUES (?, 'p', 'L', 'a', 'b', 1, 1, 1, 1, 1, 1)")
    db.execute(add, ("lost",))
    db.commit()
    sync.run_sync(db, remote, tmp_path / "none.txt", marker=marker)
    first = sync.source_uid(db)
    db.close()
    shutil.copy(tmp_path / "backup.db", tmp_path / "m.db")
    db = sqlite3.connect(tmp_path / "m.db")
    db.execute(add, ("after_restore",))
    db.commit()
    assert sync.run_sync(db, remote, tmp_path / "none.txt", marker=marker)["opportunities"] == 1
    assert sync.source_uid(db) != first
    labels = sorted(r[1] for r in remote.rows["opportunities"].values())
    assert labels == ["K0", "K1", "after_restore", "lost"]


def test_an_unchanged_database_keeps_its_source(tmp_path):
    """Normal runs should not rotate the source id."""
    marker = tmp_path / "sync_marker.json"
    db = store_with(1, 0, tmp_path)
    remote = FakeRemote()
    sync.run_sync(db, remote, tmp_path / "none.txt", marker=marker)
    uid = sync.source_uid(db)
    sync.run_sync(db, remote, tmp_path / "none.txt", marker=marker)
    assert sync.source_uid(db) == uid
