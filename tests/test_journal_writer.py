"""The paper journal's writer thread."""
import sqlite3

from test_executor import plan

from moneymaker.execution.executor import TradeResult
from moneymaker.execution.journal import BackgroundJournal, TradeJournal


def test_paper_rows_are_written_by_a_thread_in_order_and_flushed_on_close(tmp_path):
    """Rows reach the file from the writer thread, in order, all of them by close()."""
    path = tmp_path / "m.db"
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    j = BackgroundJournal(db, "paper_trades")
    assert j.thread is not None
    for status in ("hedged", "no_fill", "refused"):
        j.record(plan(), TradeResult(status, status))
    j.close()
    rows = db.execute("SELECT status, planned FROM paper_trades ORDER BY id").fetchall()
    assert rows == [("hedged", 4.0), ("no_fill", 4.0), ("refused", 4.0)]
    assert j.failed == 0


def test_rows_match_the_synchronous_journal(tmp_path):
    """The background row is the same as the one TradeJournal writes, and flush() waits."""
    db = sqlite3.connect(tmp_path / "m.db")
    p, r = plan(), TradeResult("hedged", "ok")
    TradeJournal(db, "paper_trades_shadow").record(p, r)
    j = BackgroundJournal(db, "paper_trades")
    j.record(p, r)
    j.flush()
    cols = "started_at, kalshi_id, pm_id, label, status, reason, planned, detail"
    assert (db.execute(f"SELECT {cols} FROM paper_trades").fetchall()
            == db.execute(f"SELECT {cols} FROM paper_trades_shadow").fetchall())
    j.close()


def test_an_in_memory_database_writes_in_place():
    """Without a file there is no thread; record() writes straight away."""
    db = sqlite3.connect(":memory:")
    j = BackgroundJournal(db, "paper_trades")
    assert j.thread is None
    j.record(plan(), TradeResult("no_fill", ""))
    assert db.execute("SELECT count(*) FROM paper_trades").fetchone()[0] == 1
    j.close()
