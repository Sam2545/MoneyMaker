import threading
import time

from moneymaker.execution.gate import TradeGate


def test_the_gate_holds_background_threads_until_the_last_trade_ends():
    g = TradeGate()
    assert g.wait("files") == 0.0
    g.close()
    g.close()  # two trades in flight
    done = threading.Event()
    waited = []

    def background():
        waited.append(g.wait("files"))
        done.set()

    threading.Thread(target=background).start()
    time.sleep(0.05)
    g.open()
    assert not done.wait(0.05)  # one trade still in flight
    g.open()
    assert done.wait(1.0) and waited[0] >= 0.09
    stats = g.stats()
    assert stats["gate_waits_files"] == 1 and stats["gate_wait_ms_files"] >= 90
    assert stats["gate_closed_ms"] >= 90 and g.stats() == {"gate_closed_ms": 0.0}


def test_a_wait_gives_up_after_its_timeout():
    g = TradeGate()
    g.close()
    t = time.perf_counter()
    g.wait("matcher", timeout_s=0.05)
    assert 0.04 <= time.perf_counter() - t < 0.5
