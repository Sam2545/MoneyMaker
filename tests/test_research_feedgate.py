from dataclasses import replace

import pytest
from test_research_replay import T0, episode, state

from moneymaker.research import feedgate
from moneymaker.research import replay as rp
from moneymaker.research.replay import EdgeCache, RunConfig
from moneymaker.research.strategies import FixedAge
from moneymaker.research.tape import feed_lags

LIMITS = feedgate.GateLimits(pm_lag_ms=400, k_lag_ms=150, factor=3, min_ms=300, max_ms=2000)


def pm_late(t, lag):
    """A state whose PM message was stamped lag seconds before we read it at T0 + t."""
    return replace(state(t), pm_exchange_t=T0 + t - lag)


def test_feed_lags_count_new_messages_only():
    s0 = state(0.0)
    s1 = replace(state(0.3), pm_exchange_t=s0.pm_exchange_t)    # only Kalshi moved
    k, pm = feed_lags([episode([s0, s1])])
    assert pm == [0.0] and len(k) == 2


def test_gate_holds_three_times_the_breach_and_after_a_late_message():
    gate = feedgate.build([episode([state(0.0), pm_late(0.1, 0.5), state(0.2)])], LIMITS)
    assert gate.behind(0.05 + T0) is None
    assert gate.behind(T0 + 0.15) == "pm"            # the last message was 500 ms late
    assert gate.behind(T0 + 0.2 + 1.3) == "pm"       # on time again, but cooling 1.5 s
    assert gate.behind(T0 + 0.1 + 1.5 + 0.01) is None
    assert gate.open_lags("pm") == [0.0]             # the on-time one after was held


def test_kalshi_breach_holds_three_times_its_lag():
    late_k = replace(state(0.1), k_exchange_t=T0 - 0.06)            # read 160 ms late
    gate = feedgate.build([episode([state(0.0), late_k, state(0.2)])], LIMITS)
    assert gate.behind(T0 + 0.55) == "kalshi"        # 3 x 160 ms: held until 0.58
    assert gate.behind(T0 + 0.59) is None


def test_short_breach_holds_the_minimum():
    late_pm = pm_late(0.1, 0.41)
    gate = feedgate.build([episode([state(0.0), late_pm, state(0.2)])],
                          replace(LIMITS, factor=0.5))
    assert gate.behind(T0 + 0.39) == "pm"            # 0.5 x 410 ms is under the 300 ms floor
    assert gate.behind(T0 + 0.41) is None


def test_factor_zero_keeps_only_the_lag_check():
    gate = feedgate.build([episode([pm_late(0.1, 0.5), state(0.2)])], replace(LIMITS, factor=0))
    assert gate.behind(T0 + 0.15) == "pm" and gate.behind(T0 + 0.25) is None


def run_gated(ep):
    gate = feedgate.build([ep], LIMITS)
    return rp.replay_episode(ep, FixedAge(0.1), lambda t: (0.06, 0.015),
                             RunConfig("paper", 0.0, 0.0, 1.0, 1, gate), EdgeCache())


def test_replay_waits_for_the_gate_then_enters():
    ep = episode([state(0.0), pm_late(0.05, 0.1), state(0.12), state(0.2), state(0.4),
                  state(0.6)], end=0.8)
    r = run_gated(ep)                                 # 100 ms lag holds 300 ms: until 0.35
    assert r.entered and r.state.t == pytest.approx(T0 + 0.4)


def test_replay_reports_feed_behind_when_the_gate_never_opens():
    ep = episode([state(0.0), pm_late(0.05, 0.6), state(0.2), state(0.4)], end=0.5)
    r = run_gated(ep)
    assert not r.entered and r.outcome == "feed_behind"
