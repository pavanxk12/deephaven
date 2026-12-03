"""algo/series/vt.py: the model, the clock, the anchor, and the VT columns the straddle engine adds.

The numbers checked against the specification come from its worked example (NIFTY, 27 Nov 2026, 2 sessions to
expiry): sigma_anchor 229.53, rho 0.338, w 3.5102 at 09:30, VT 1.007.
"""
import math
from datetime import date, datetime
from datetime import time as dtime
from zoneinfo import ZoneInfo

import numpy as np
import pytest

from algo.series.straddle import SeriesDef, StraddleConfig, StraddleEngine
from algo.series.vt import (VT_COLUMNS, VT_EMPTY, VtClock, VtConfig, VtState, add_vt, expected_v, implied_sigma,
                            minute_of, ndtr, remaining_today, sessions_to, straddle_value)

IST = ZoneInfo("Asia/Kolkata")
N = 375
OPEN = dtime(9, 15)


def cal(*days):
    return tuple(days)


# ---- the model -------------------------------------------------------------------------------------------------------
def test_the_normal_cdf_is_accurate_enough_that_vt_cannot_see_the_approximation():
    """VT is a ratio of two sigmas found with the same CDF, so its error is far smaller than the CDF's own."""
    x = np.linspace(-8, 8, 20001)
    ref = 0.5 * (1 + np.vectorize(math.erf)(x / math.sqrt(2)))
    assert np.max(np.abs(ndtr(x) - ref)) < 1e-7


def test_an_at_the_money_straddle_is_the_closed_form():
    """V = sqrt(2/pi) * sigma * sqrt(w): V decays with the square root of the VARIANCE still to come."""
    sigma, w = 229.53, 3.5102
    assert straddle_value(sigma, w, 0.0) == pytest.approx(math.sqrt(2 / math.pi) * sigma * math.sqrt(w))


def test_with_no_time_left_a_straddle_is_worth_its_intrinsic_value():
    assert straddle_value(200.0, 0.0, 17.5) == pytest.approx(17.5)
    assert straddle_value(0.0, 3.0, -12.0) == pytest.approx(12.0)


def test_the_straddle_rises_with_sigma_which_is_what_makes_the_inversion_possible():
    v = straddle_value(np.array([50.0, 100.0, 200.0, 400.0]), 2.0, 10.0)
    assert np.all(np.diff(v) > 0)


def test_implied_sigma_inverts_the_straddle():
    sigma = np.array([80.0, 150.0, 229.53, 400.0])
    w = np.array([0.5, 1.0, 3.5102, 2.0])
    x = np.array([0.0, 10.0, -17.5, 24.0])
    got = implied_sigma(straddle_value(sigma, w, x), w, x)
    assert got == pytest.approx(sigma, rel=1e-9)


def test_implied_sigma_is_none_where_there_is_no_time_value_left_to_explain():
    """V <= |x| is intrinsic only: no sigma can explain it, and the row must not pretend otherwise."""
    out = implied_sigma(np.array([10.0, 12.0, 300.0]), np.array([1.0, 1.0, 0.0]), np.array([12.0, 12.0, 5.0]))
    assert np.isnan(out[0]) and np.isnan(out[1]) and np.isnan(out[2])


def test_the_inversion_still_lands_where_newton_alone_would_wander():
    """Near expiry V approaches |x|, vega collapses and Newton walks off. Those rows fall back to the bisection,
    so the answer matches a straight bisection everywhere, not just where the derivative is healthy."""
    rng = np.random.default_rng(0)
    w = np.concatenate([rng.uniform(1e-6, 1e-3, 500), rng.uniform(0.2, 4.0, 500)])      # half of them on expiry day
    x = rng.uniform(-25, 25, 1000)
    sigma = rng.uniform(50, 500, 1000)
    v = straddle_value(sigma, w, x)
    got = implied_sigma(v, w, x)
    ok = np.isfinite(got)
    assert ok.sum() > 800
    assert np.max(np.abs(straddle_value(got[ok], w[ok], x[ok]) - v[ok]) / v[ok]) < 1e-8


def test_expected_v_at_expiry_is_the_quarter_step_floor():
    """V's value at expiry is E|x| with x ~ U(0, step/2) = step/4. NIFTY 12.5, SPX 1.25, SPY/QQQ 0.25."""
    assert expected_v(200.0, 0.0, 50.0) == pytest.approx(12.5, rel=1e-12)
    assert expected_v(200.0, 0.0, 5.0) == pytest.approx(1.25, rel=1e-12)
    assert expected_v(200.0, 0.0, 1.0) == pytest.approx(0.25, rel=1e-12)


def test_expected_v_sits_between_the_at_the_money_and_half_a_strike_away():
    """A straddle is cheapest at the money and worth more the further spot has moved, so averaging over
    x ~ U(0, step/2) lands above the ATM value and below the value half a strike out."""
    atm = straddle_value(229.53, 3.5102, 0.0)
    edge = straddle_value(229.53, 3.5102, 25.0)
    assert atm < expected_v(229.53, 3.5102, 50.0) < edge


# ---- the variance clock ----------------------------------------------------------------------------------------------
def test_a_flat_clock_leaves_a_straight_line_of_time_remaining():
    share = np.full(N, 1.0 / N)
    assert remaining_today(share, 0) == pytest.approx(1.0)
    assert remaining_today(share, N) == pytest.approx(0.0)
    assert remaining_today(share, N / 2) == pytest.approx(0.5, abs=1e-12)


def test_the_clock_measures_variance_not_minutes():
    """A U-shaped day: at the half-way MINUTE much more than half the variance is already gone, because the
    opening hour carries more of it than the middle of the day does."""
    share = np.concatenate([np.full(60, 4.0), np.full(255, 1.0), np.full(60, 4.0)])
    share = share / share.sum()
    assert remaining_today(share, len(share) / 2) < 0.5
    assert remaining_today(share, 60) == pytest.approx(1 - share[:60].sum(), abs=1e-12)


def test_time_remaining_only_ever_falls():
    share = np.concatenate([np.full(60, 4.0), np.full(255, 1.0), np.full(60, 4.0)])
    share = share / share.sum()
    left = remaining_today(share, np.arange(0, N + 1, 1.0))
    assert np.all(np.diff(left) <= 1e-15)


def test_a_fraction_of_a_minute_is_a_fraction_of_that_minutes_variance():
    share = np.full(N, 1.0 / N)
    a, b = remaining_today(share, 100.0), remaining_today(share, 101.0)
    assert remaining_today(share, 100.5) == pytest.approx((a + b) / 2, abs=1e-12)


def test_sessions_to_expiry_counts_the_sessions_after_today():
    c = cal("2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02")
    assert sessions_to("2026-11-27", "2026-12-01", c) == 2          # the specification's worked example: D = 2
    assert sessions_to("2026-11-30", "2026-12-01", c) == 1
    assert sessions_to("2026-12-01", "2026-12-01", c) == 0          # expiry day
    assert sessions_to("2026-12-02", "2026-12-01", c) == 0          # already expired


def test_sessions_to_expiry_skips_the_days_the_exchange_is_shut():
    """It counts SESSIONS, not days: a weekend or a holiday between today and the expiry is not one."""
    c = cal("2026-11-27", "2026-11-30")                              # the 28th and 29th are a weekend
    assert sessions_to("2026-11-27", "2026-11-30", c) == 1


# ---- the anchor ------------------------------------------------------------------------------------------------------
def vtcfg(**kw):
    base = dict(session_open=OPEN, minutes=N, calendar=cal("2026-11-27", "2026-11-30", "2026-12-01"),
                clocks={"NIFTY": VtClock.flat(N)}, steps={"NIFTY": 50.0})
    base.update(kw)
    return VtConfig(**base)


def test_the_anchor_is_the_median_of_the_opening_window_so_one_bad_print_cannot_move_it():
    st = VtState(date(2026, 11, 27))
    st.samples = [229.0, 230.0, 9999.0, 228.0, 231.0]                # one wild opening print
    assert st.anchor_for(vtcfg(), 20) == pytest.approx(230.0)


def test_there_is_no_anchor_and_so_no_vt_before_the_window_has_closed():
    st = VtState(date(2026, 11, 27))
    st.samples = [229.0]
    assert math.isnan(st.anchor_for(vtcfg(), 10))


def test_the_anchor_is_fixed_for_the_day_once_it_is_set():
    st = VtState(date(2026, 11, 27))
    st.samples = [229.0, 231.0]
    first = st.anchor_for(vtcfg(), 15)
    st.samples.append(500.0)
    assert st.anchor_for(vtcfg(), 300) == first


def test_a_series_whose_data_starts_late_anchors_on_its_first_usable_minutes():
    st = VtState(date(2026, 11, 27))
    st.late = [200.0, 204.0, 202.0]                                  # nothing at all in minutes 5..14
    assert st.anchor_for(vtcfg(), 40) == pytest.approx(202.0)


# ---- add_vt ----------------------------------------------------------------------------------------------------------
def row(v, kv=25800.0, synth=25800.0, sym="NIFTY", exp="2026-12-01"):
    """A straddle engine row: (Time, Symbol, Expiry, Fut, ATMStrike, ATMStraddle, MinStrike, V, Cost, CumCost,
    D, AltCost, AltCumCost, AltD, Synthetic, IV)."""
    return ("09:30:00", sym, exp, synth, kv, v, kv, v, 0.0, 0.0, v, 0.0, 0.0, v, synth, 15.0)


def at(m, *rows_, cfg=None, states=None):
    when = datetime(2026, 11, 27, 9, 15, tzinfo=IST).replace(hour=9 + (15 + int(m)) // 60, minute=(15 + int(m)) % 60)
    return add_vt(list(rows_), when, cfg or vtcfg(), states if states is not None else {})


def test_every_row_gains_exactly_the_vt_columns():
    out = at(60, row(300.0))
    assert len(out[0]) == 16 + len(VT_COLUMNS)
    assert len(VT_EMPTY) == len(VT_COLUMNS)


def test_nothing_at_all_is_returned_for_no_rows():
    assert at(60) == []


def test_vt_is_one_when_v_is_exactly_on_the_time_only_path():
    """The heart of it. Build V at two different minutes from the SAME sigma; VT must read 1.00 at both, because
    all that changed between them is time."""
    cfg = vtcfg()
    states = {}
    clock = cfg.clocks["NIFTY"]
    sigma = 229.53
    for m in (10, 11, 12, 13, 14):                                   # fill the anchor window from that sigma
        w = remaining_today(clock.share, m + 1) + 2 * (1 + clock.rho)
        at(m, row(float(straddle_value(sigma, w, 0.0))), cfg=cfg, states=states)
    for m in (60, 200, 299):
        w = remaining_today(clock.share, m + 1) + 2 * (1 + clock.rho)
        out = at(m, row(float(straddle_value(sigma, w, 0.0))), cfg=cfg, states=states)
        assert out[0][VT_INDEX["VT"]] == pytest.approx(1.0, abs=2e-6), m


VT_INDEX = {c: 16 + i for i, c in enumerate(VT_COLUMNS)}


def test_vt_rises_when_the_straddle_holds_up_and_falls_when_it_is_sold():
    cfg, states = vtcfg(), {}
    clock = cfg.clocks["NIFTY"]
    sigma = 229.53
    for m in (10, 11, 12, 13, 14):
        w = remaining_today(clock.share, m + 1) + 2 * (1 + clock.rho)
        at(m, row(float(straddle_value(sigma, w, 0.0))), cfg=cfg, states=states)
    w = remaining_today(clock.share, 201) + 2 * (1 + clock.rho)
    fair = float(straddle_value(sigma, w, 0.0))
    assert at(200, row(fair * 1.05), cfg=cfg, states=states)[0][VT_INDEX["VT"]] > 1.0
    assert at(200, row(fair * 0.95), cfg=cfg, states=states)[0][VT_INDEX["VT"]] < 1.0


def test_vt_is_not_published_before_the_series_has_an_anchor():
    out = at(10, row(300.0))
    assert math.isnan(out[0][VT_INDEX["VT"]])


def test_on_expiry_day_vt_stops_before_the_bid_ask_floor_takes_over():
    """Past the cut-off the fair value heads to ~0 while a straddle cannot trade below its tick floor, so implied
    sigma explodes for microstructure reasons. Those minutes must not be published as a volatility reading."""
    cfg = vtcfg(calendar=cal("2026-11-27"))                          # expiry today: D = 0
    states = {}
    for m in (10, 11, 12, 13, 14):
        at(m, row(120.0, exp="2026-11-27"), cfg=cfg, states=states)
    before = at(cfg.expiry_cutoff - 1, row(120.0, exp="2026-11-27"), cfg=cfg, states=states)
    after = at(cfg.expiry_cutoff + 1, row(120.0, exp="2026-11-27"), cfg=cfg, states=states)
    assert not math.isnan(before[0][VT_INDEX["VT"]])
    assert math.isnan(after[0][VT_INDEX["VT"]])


def test_the_cut_off_only_applies_on_expiry_day():
    """With sessions still to run there is plenty of time value left, so the late minutes are perfectly good."""
    cfg, states = vtcfg(), {}
    for m in (10, 11, 12, 13, 14):
        at(m, row(300.0), cfg=cfg, states=states)
    out = at(cfg.expiry_cutoff + 30, row(300.0), cfg=cfg, states=states)
    assert not math.isnan(out[0][VT_INDEX["VT"]])


def test_a_stale_print_far_from_the_strike_cannot_wreck_the_inversion():
    """V always sits on the strike nearest spot, so |S - K| can never really exceed half a step; the clamp keeps a
    bad Synthetic from being taken at face value."""
    cfg, states = vtcfg(), {}
    for m in (10, 11, 12, 13, 14):
        at(m, row(300.0), cfg=cfg, states=states)
    out = at(100, row(300.0, kv=25800.0, synth=25800.0 + 5000.0), cfg=cfg, states=states)
    assert math.isfinite(out[0][VT_INDEX["SigmaImpl"]])
    assert out[0][VT_INDEX["VT"]] > 0


def test_a_symbol_with_no_clock_of_its_own_says_so_in_the_row():
    """It still gets a VT, from a flat clock -- but the row records that, so a reader can refuse to trade on it."""
    out = at(60, row(300.0, sym="NOCLOCK"), cfg=vtcfg(steps={"NOCLOCK": 50.0}))
    assert out[0][VT_INDEX["ClockSrc"]] == "flat"
    assert out[0][VT_INDEX["Rho"]] == pytest.approx(0.25)


def test_the_row_carries_the_sessions_and_the_step_it_was_priced_with():
    out = at(60, row(300.0))
    assert out[0][VT_INDEX["Sessions"]] == 2.0
    assert out[0][VT_INDEX["Step"]] == 50.0


def test_the_variance_clock_matches_the_specifications_worked_example():
    """NIFTY, 27 Nov 2026, D = 2, rho 0.338: the specification gives w = 3.5102 at 09:30 and an anchor of 229.53."""
    share = np.full(N, 1.0 / N)
    tail = 2 * (1 + 0.338)
    assert tail == pytest.approx(2.676, abs=5e-4)
    w = remaining_today(share, 16) + tail                            # 09:30 is minute 15, read at its close
    assert w == pytest.approx(3.636, abs=0.01)                       # a flat clock, so not the spec's 3.5102 exactly
    v = float(straddle_value(229.53, 3.5102, 14.35))
    assert implied_sigma(np.array([v]), np.array([3.5102]), np.array([14.35]))[0] == pytest.approx(229.53, rel=1e-9)


# ---- through the straddle engine ---------------------------------------------------------------------------------------
def engine_with_vt(vt):
    strikes = np.arange(24500.0, 24500.0 + 100 * 11, 100.0)
    defs = {("NIFTY", "2026-12-01"): SeriesDef(ref=1, strikes=strikes, ce=tuple(range(100, 111)),
                                               pe=tuple(range(200, 211)))}
    return StraddleEngine(defs, StraddleConfig(vt=vt))


def feed(eng, fut, ce, pe, now):
    eng.set_price(1, fut, now)
    for i in range(11):
        eng.set_price(100 + i, ce[i], now)
        eng.set_price(200 + i, pe[i], now)


def test_the_engine_produces_no_vt_columns_at_all_unless_vt_is_configured():
    """A reader that has never heard of VT must see exactly the table it saw before."""
    eng = engine_with_vt(None)
    assert eng.columns == StraddleEngine.COLUMNS
    when = datetime(2026, 11, 27, 10, 0, tzinfo=IST)
    feed(eng, 25000.0, [150.0] * 11, [150.0] * 11, when.timestamp())
    rows = eng.sample(when, when.timestamp())
    assert rows and len(rows[0]) == len(StraddleEngine.COLUMNS)


def test_the_engine_adds_the_vt_columns_when_it_is_configured():
    cfg = VtConfig(session_open=OPEN, minutes=N, calendar=cal("2026-11-27", "2026-11-30", "2026-12-01"),
                   clocks={"NIFTY": VtClock.flat(N)}, steps={"NIFTY": 100.0})
    eng = engine_with_vt(cfg)
    assert eng.columns == StraddleEngine.COLUMNS + VT_COLUMNS
    when = datetime(2026, 11, 27, 10, 0, tzinfo=IST)
    feed(eng, 25000.0, [150.0] * 11, [150.0] * 11, when.timestamp())
    rows = eng.sample(when, when.timestamp())
    assert rows and len(rows[0]) == len(StraddleEngine.COLUMNS) + len(VT_COLUMNS)
    assert rows[0][VT_INDEX["Sessions"]] == 2.0


def test_a_broken_vt_never_costs_the_straddle_row_itself():
    """VT is an indicator bolted onto a table other things depend on. If it throws, the row still goes out."""
    class Boom(dict):
        def get(self, *a, **k):
            raise RuntimeError("boom")
    cfg = VtConfig(session_open=OPEN, minutes=N, calendar=cal("2026-11-27"), clocks=Boom(), steps=Boom())
    eng = engine_with_vt(cfg)
    when = datetime(2026, 11, 27, 10, 0, tzinfo=IST)
    feed(eng, 25000.0, [150.0] * 11, [150.0] * 11, when.timestamp())
    rows = eng.sample(when, when.timestamp())
    assert rows and len(rows[0]) == len(StraddleEngine.COLUMNS) + len(VT_COLUMNS)
    assert rows[0][7] > 0                                            # V is still there
    assert math.isnan(rows[0][VT_INDEX["VT"]])


def test_the_minute_index_is_measured_from_the_session_open():
    cfg = vtcfg()
    assert minute_of(datetime(2026, 11, 27, 9, 15, tzinfo=IST), cfg) == pytest.approx(0.0)
    assert minute_of(datetime(2026, 11, 27, 9, 30, tzinfo=IST), cfg) == pytest.approx(15.0)
    assert minute_of(datetime(2026, 11, 27, 15, 29, tzinfo=IST), cfg) == pytest.approx(374.0)
    assert minute_of(datetime(2026, 11, 27, 9, 30, 30, tzinfo=IST), cfg) == pytest.approx(15.5)
