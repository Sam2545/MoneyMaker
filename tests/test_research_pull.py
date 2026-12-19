import sqlite3
import sys

import pytest

from moneymaker.research.pull import (
    PullError,
    failures_in_a_row,
    local_transport,
    open_db,
    pull,
)


def server_db(path):
    """Creates a small server database with one append, one updated and one whole table."""
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE pair_ticks (id INTEGER PRIMARY KEY AUTOINCREMENT, received_at TEXT NOT NULL,
                                 kalshi_id TEXT NOT NULL);
        CREATE INDEX pair_ticks_pair ON pair_ticks (kalshi_id, received_at);
        CREATE TABLE matches (kalshi_id TEXT NOT NULL, pm_id TEXT NOT NULL, status TEXT NOT NULL,
                              updated_at TEXT NOT NULL, PRIMARY KEY (kalshi_id, pm_id));
        CREATE TABLE paper_settlements (trade_id INTEGER PRIMARY KEY, settled_net REAL);
    """)
    db.commit()
    return db


def add_ticks(db, n, start=0):
    """Inserts n ticks."""
    db.executemany("INSERT INTO pair_ticks (received_at, kalshi_id) VALUES (?, 'K')",
                   [(f"2026-12-19T00:00:{(start + i) % 60:02d}",) for i in range(n)])
    db.commit()


@pytest.fixture
def setup(tmp_path):
    """Returns the server database, the research database and a local transport."""
    srv_path = tmp_path / "server.db"
    srv = server_db(srv_path)
    local = open_db(tmp_path / "research.db")
    yield srv, local, local_transport(srv_path, sys.executable)
    srv.close()
    local.close()


def count(db, table):
    return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_first_pull_copies_everything_and_indexes(setup):
    srv, local, transport = setup
    add_ticks(srv, 12)
    srv.execute("INSERT INTO matches VALUES ('K', 'P', 'auto_approved', '2026-12-19T00:00:00')")
    srv.execute("INSERT INTO paper_settlements VALUES (1, 0.5)")
    srv.commit()
    result = pull(local, transport)
    assert result.ok
    assert result.rows["pair_ticks"] == 12
    assert count(local, "pair_ticks") == 12 and count(local, "matches") == 1
    assert local.execute("SELECT 1 FROM sqlite_master WHERE name = 'pair_ticks_pair'").fetchone()
    assert local.execute("SELECT status FROM research_pulls").fetchone()[0] == "ok"


def test_second_pull_takes_only_new_rows(setup):
    srv, local, transport = setup
    add_ticks(srv, 5)
    pull(local, transport)
    add_ticks(srv, 3, start=5)
    result = pull(local, transport)
    assert result.rows["pair_ticks"] == 3
    assert count(local, "pair_ticks") == 8


def test_changed_rows_replace_and_whole_tables_refresh(setup):
    srv, local, transport = setup
    srv.execute("INSERT INTO matches VALUES ('K', 'P', 'auto_approved', '2026-12-19T00:00:00')")
    srv.execute("INSERT INTO paper_settlements VALUES (1, NULL)")
    srv.commit()
    pull(local, transport)
    srv.execute("UPDATE matches SET status = 'rejected', updated_at = '2026-12-19T01:00:00'")
    srv.execute("UPDATE paper_settlements SET settled_net = 0.25")
    srv.commit()
    pull(local, transport)
    assert local.execute("SELECT status FROM matches").fetchone()[0] == "rejected"
    assert local.execute("SELECT settled_net FROM paper_settlements").fetchone()[0] == 0.25
    assert count(local, "matches") == 1


def test_server_column_added_here_before_merge(setup):
    srv, local, transport = setup
    add_ticks(srv, 2)
    pull(local, transport)
    srv.execute("ALTER TABLE pair_ticks ADD COLUMN k_updates INTEGER")
    srv.execute("INSERT INTO pair_ticks (received_at, kalshi_id, k_updates) VALUES ('t', 'K', 7)")
    srv.commit()
    pull(local, transport)
    assert local.execute("SELECT k_updates FROM pair_ticks WHERE id = 3").fetchone()[0] == 7


def test_pruned_server_rows_stay_here_and_check_passes(setup):
    srv, local, transport = setup
    add_ticks(srv, 10)
    pull(local, transport)
    srv.execute("DELETE FROM pair_ticks WHERE id <= 6")
    srv.commit()
    add_ticks(srv, 2)
    result = pull(local, transport)
    assert result.ok and count(local, "pair_ticks") == 12


def test_gap_in_local_copy_fails_check(setup):
    srv, local, transport = setup
    add_ticks(srv, 10)
    pull(local, transport)
    local.execute("DELETE FROM pair_ticks WHERE id = 4")
    local.commit()
    with pytest.raises(PullError, match="pair_ticks: 9 rows"):
        pull(local, transport, check_only=True)


def test_server_ids_going_backwards_fails(setup, tmp_path):
    srv, local, transport = setup
    add_ticks(srv, 10)
    pull(local, transport)
    fresh = tmp_path / "fresh.db"
    add_ticks(server_db(fresh), 3)
    with pytest.raises(PullError, match="server database replaced"):
        pull(local, local_transport(fresh, sys.executable))
    assert failures_in_a_row(local) == 1


def test_failures_in_a_row_counts_back_to_last_success(setup):
    _, local, _ = setup
    for status in ("failed", "ok", "failed", "failed"):
        local.execute("INSERT INTO research_pulls (started_at, status) VALUES ('t', ?)", (status,))
    assert failures_in_a_row(local) == 2


def test_export_failure_is_logged(setup, tmp_path):
    _, local, _ = setup
    with pytest.raises(PullError):
        pull(local, local_transport(tmp_path / "nope" / "x.db", sys.executable))
    assert local.execute("SELECT status, error FROM research_pulls").fetchone()[0] == "failed"


def test_check_ignores_rows_written_after_the_last_pull(setup):
    srv, local, transport = setup
    add_ticks(srv, 5)
    pull(local, transport)
    add_ticks(srv, 4, start=5)
    assert pull(local, transport, check_only=True).ok
    assert count(local, "pair_ticks") == 5
