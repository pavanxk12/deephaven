"""algo/series/vt_clock.py: building the variance clock, rho and the strike steps from the saved days.

The Parquet reader is injected, so these tests hand the builders arrays directly and never touch a file format.
"""
import json
import math
import os
from types import SimpleNamespace

import numpy as np
import pytest

from algo.series import vt_clock as vc
from algo.series.vt import remaining_today

N = 375
OPEN_MIN = 9 * 60 + 15


def times(ms):
    """Minute indices -> the "HH:MM:SS" strings the straddle table stores."""
    return [f"{(OPEN_MIN + m) // 60:02d}:{(OPEN_MIN + m) % 60:02d}:02" for m in ms]


def straddle_day(tmp_path, day, series: dict, strikes=None):
    """Write a stand-in for straddle_<day>.parquet. `series` is {symbol: [(minute, fut)]}."""
    p = tmp_path / f"straddle_{day}.parquet"
    p.write_bytes(b"")
    rows = {"Time": [], "Symbol": [], "Fut": [], "MinStrike": []}
    for sym, pts in series.items():
        for i, (m, v) in enumerate(pts):
            rows["Time"].append(times([m])[0])
            rows["Symbol"].append(sym)
            rows["Fut"].append(v)
            rows["MinStrike"].append((strikes or {}).get(sym, [0.0] * 99)[i % len((strikes or {}).get(sym, [0.0]))]
                                     if strikes and sym in strikes else 100.0)
    return str(p), {k: np.array(v) for k, v in rows.items()}


def reader_for(table_of_path):
    def read(path, columns):
        t = table_of_path[os.path.basename(path)]
        return {c: t[c] for c in columns}
    return read


def flat_day(sym="NIFTY", price=100.0, n=N, moves=None):
    """A whole session of one symbol. `moves` adds a log-return at the given minutes."""
    out, p = [], price
    for m in range(n):
        if moves and m in moves:
            p *= math.exp(moves[m])
        out.append((m, p))
    return {sym: out}


# ---- the intraday shape ----------------------------------------------------------------------------------------------
def test_the_shape_sums_to_one_and_is_floored(tmp_path):
    tabs = {}
    for i in range(6):
        day = f"2026-11-{10 + i:02d}"
        _, t = straddle_day(tmp_path, day, flat_day(moves={100: 0.01}))
        tabs[f"straddle_{day}.parquet"] = t
        (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    shape = vc.build_shape(str(tmp_path), "2026-11-20", N, OPEN_MIN, read=reader_for(tabs))
    s = shape["NIFTY"]
    assert len(s) == N
    assert s.sum() == pytest.approx(1.0)
    # On this made-up day only one minute ever moves, so every other minute's raw variance is exactly zero. The
    # floor is what stops them vanishing -- a zero share would make the clock claim no time passes at all there.
    # It is applied BEFORE the renormalise (as the specification has it), so the final minimum lands a little
    # under 0.25/N rather than exactly on it.
    assert 0.5 * vc.FLOOR / N < s.min() < vc.FLOOR / N


def test_a_busy_minute_gets_a_bigger_share_of_the_variance(tmp_path):
    """The whole point of the clock: a minute that historically moves carries more of the day's variance."""
    tabs = {}
    for i in range(8):
        day = f"2026-11-{10 + i:02d}"
        _, t = straddle_day(tmp_path, day, flat_day(moves={30: 0.02, 200: 0.0005}))
        tabs[f"straddle_{day}.parquet"] = t
        (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    s = vc.build_shape(str(tmp_path), "2026-11-20", N, OPEN_MIN, read=reader_for(tabs))["NIFTY"]
    assert s[30] > s[200]
    assert remaining_today(s, 31) < remaining_today(s, 29)


def test_the_shape_only_uses_days_before_the_one_it_is_for(tmp_path):
    """Causality: a clock that peeked at today would make VT unbacktestable."""
    tabs = {}
    for i in range(8):
        day = f"2026-11-{10 + i:02d}"
        _, t = straddle_day(tmp_path, day, flat_day(moves={30: 0.02}))
        tabs[f"straddle_{day}.parquet"] = t
        (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    later = "2026-11-17"                                        # a day that has a file of its own
    seen = []
    base = reader_for(tabs)

    def spy(path, columns):
        seen.append(os.path.basename(path))
        return base(path, columns)
    vc.build_shape(str(tmp_path), later, N, OPEN_MIN, read=spy)
    assert all(f < f"straddle_{later}" for f in seen), seen


def test_a_symbol_with_too_few_sessions_gets_no_shape_at_all(tmp_path):
    """Better no clock than one built from three days: the caller falls back to flat and records that."""
    tabs = {}
    for i in range(3):
        day = f"2026-11-{10 + i:02d}"
        _, t = straddle_day(tmp_path, day, flat_day(moves={30: 0.01}))
        tabs[f"straddle_{day}.parquet"] = t
        (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    assert vc.build_shape(str(tmp_path), "2026-11-20", N, OPEN_MIN, read=reader_for(tabs)) == {}


def test_a_session_missing_most_of_its_bars_is_not_used(tmp_path):
    tabs = {}
    for i in range(8):
        day = f"2026-11-{10 + i:02d}"
        half = {"NIFTY": flat_day(moves={30: 0.01})["NIFTY"][:100]}          # only 100 of 375 minutes
        _, t = straddle_day(tmp_path, day, half)
        tabs[f"straddle_{day}.parquet"] = t
        (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    assert vc.build_shape(str(tmp_path), "2026-11-20", N, OPEN_MIN, read=reader_for(tabs)) == {}


# ---- rho -------------------------------------------------------------------------------------------------------------
def oc(days, overnight, session, root="NIFTY", bars=N):
    """(day, root) -> (open, close, bars) with a fixed overnight and session log-move."""
    out, close = {}, 100.0
    for d in days:
        o = close * math.exp(overnight)
        close = o * math.exp(session)
        out[(d, root)] = (o, close, bars)
    return out


def test_rho_is_overnight_variance_over_session_variance():
    days = [f"2026-11-{d:02d}" for d in range(1, 31)]
    table = oc(days, overnight=0.002, session=0.004)
    rho = vc.build_rho(table, "2026-11-30", N)
    assert rho["NIFTY"] == pytest.approx((0.002 ** 2) / (0.004 ** 2), rel=1e-6)      # = 0.25


def test_rho_falls_back_to_the_default_when_there_is_not_enough_history():
    days = [f"2026-11-{d:02d}" for d in range(1, 10)]                                # 8 pairs, fewer than 20
    assert vc.build_rho(oc(days, 0.002, 0.004), "2026-11-09", N)["NIFTY"] == vc.RHO_DEFAULT


def test_rho_only_looks_at_days_up_to_the_one_it_is_asked_for():
    days = [f"2026-11-{d:02d}" for d in range(1, 31)]
    quiet = oc(days[:25], 0.001, 0.004)
    loud = oc(days[25:], 0.02, 0.004)
    both = {**quiet, **loud}
    early = vc.build_rho(both, "2026-11-25", N)["NIFTY"]
    late = vc.build_rho(both, "2026-11-30", N)["NIFTY"]
    assert early < late                                          # the noisy nights are only in the later answer


def test_a_short_session_is_left_out_of_rho():
    days = [f"2026-11-{d:02d}" for d in range(1, 31)]
    table = oc(days, 0.002, 0.004)
    for d in days[:20]:
        o, c, _ = table[(d, "NIFTY")]
        table[(d, "NIFTY")] = (o, c, 10)                         # 10 bars: a half day, not comparable
    assert vc.build_rho(table, "2026-11-30", N)["NIFTY"] == vc.RHO_DEFAULT


# ---- strike steps ------------------------------------------------------------------------------------------------------
def test_the_strike_step_is_the_smallest_gap_v_has_actually_moved_by(tmp_path):
    tabs = {}
    day = "2026-11-10"
    (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    tabs[f"straddle_{day}.parquet"] = {
        "Symbol": np.array(["NIFTY"] * 4 + ["ACME"] * 3),
        "MinStrike": np.array([25000.0, 25050.0, 25100.0, 25000.0, 500.0, 520.0, 540.0]),
    }
    steps = vc.build_steps(str(tmp_path), read=reader_for(tabs))
    assert steps == {"NIFTY": 50.0, "ACME": 20.0}


def test_a_symbol_that_never_moved_strike_has_no_step(tmp_path):
    day = "2026-11-10"
    (tmp_path / f"straddle_{day}.parquet").write_bytes(b"")
    tabs = {f"straddle_{day}.parquet": {"Symbol": np.array(["ONE"] * 3), "MinStrike": np.array([100.0] * 3)}}
    assert vc.build_steps(str(tmp_path), read=reader_for(tabs)) == {}


# ---- the files ---------------------------------------------------------------------------------------------------------
def test_refresh_writes_the_three_inputs_and_load_clocks_reads_them_back(tmp_path):
    saved = tmp_path / "saved"
    saved.mkdir()
    tabs = {}
    for i in range(8):
        day = f"2026-11-{10 + i:02d}"
        rows = {"Time": [], "Symbol": [], "Fut": [], "MinStrike": []}
        for m, v in flat_day(moves={30: 0.01})["NIFTY"]:
            rows["Time"].append(times([m])[0])
            rows["Symbol"].append("NIFTY")
            rows["Fut"].append(v)
            rows["MinStrike"].append(25000.0 + 50.0 * (m % 3))
        tabs[f"straddle_{day}.parquet"] = {k: np.array(v) for k, v in rows.items()}
        (saved / f"straddle_{day}.parquet").write_bytes(b"")

    out = str(tmp_path / "vt")
    got = vc.refresh(str(saved), out, "2026-11-20", N, OPEN_MIN, rho_too=True, read=reader_for(tabs))
    assert got["shape"] == 1 and got["steps"] == 1
    assert os.path.exists(vc.VtFiles(out).shape("2026-11-20"))
    assert os.path.exists(vc.VtFiles(out).steps)

    clocks, steps = vc.load_clocks(out, "2026-11-20", N)
    assert steps == {"NIFTY": 50.0}
    assert clocks["NIFTY"].source == "own"
    assert clocks["NIFTY"].share.sum() == pytest.approx(1.0)


def test_a_symbol_with_a_step_but_no_shape_still_gets_a_clock_and_is_marked_flat(tmp_path):
    out = str(tmp_path / "vt")
    vc.write_json(vc.VtFiles(out).shape("2026-11-20"), {})
    vc.write_json(vc.VtFiles(out).steps, {"THIN": 5.0})
    vc.write_json(vc.VtFiles(out).rho, {"asof": "2026-11-20", "rho": {"THIN": 0.4}})
    clocks, steps = vc.load_clocks(out, "2026-11-20", N)
    assert clocks["THIN"].source == "flat"
    assert clocks["THIN"].rho == pytest.approx(0.4)
    assert clocks["THIN"].share.sum() == pytest.approx(1.0)


def test_missing_files_are_not_an_error_they_are_just_no_clocks(tmp_path):
    """A box where vt_refresh has never run must still start: every symbol goes flat, nothing raises."""
    clocks, steps = vc.load_clocks(str(tmp_path / "nothing"), "2026-11-20", N)
    assert clocks == {} and steps == {}


def test_refresh_can_reuse_the_last_rho_instead_of_reading_the_candles(tmp_path):
    """rho drifts about 0.015 a session, so the expensive candle pass does not have to run daily."""
    saved = tmp_path / "saved"
    saved.mkdir()
    out = str(tmp_path / "vt")
    vc.write_json(vc.VtFiles(out).rho, {"asof": "2026-11-01", "rho": {"NIFTY": 0.33}})
    seen = []

    def spy(path, columns):
        seen.append(os.path.basename(path))
        return {c: np.array([]) for c in columns}
    got = vc.refresh(str(saved), out, "2026-11-20", N, OPEN_MIN, rho_too=False, read=spy)
    assert got["rho_asof"] == "2026-11-01"
    assert not any(f.startswith("candles_") for f in seen)
    assert json.load(open(vc.VtFiles(out).rho))["rho"]["NIFTY"] == 0.33


# ---- the forward calendar ------------------------------------------------------------------------------------------
def test_the_calendar_reaches_past_the_last_day_there_is_a_file_for():
    """The saved days stop at today while every expiry worth pricing is in the future. A calendar that stopped
    at today would count no sessions to the expiry, call D = 0, and price an ordinary day as expiry day."""
    cal = vc.forward_calendar(["2026-11-26", "2026-11-27"], "2026-12-05")
    assert cal[:2] == ("2026-11-26", "2026-11-27")
    assert "2026-11-30" in cal and "2026-12-01" in cal                  # the Monday and Tuesday after
    assert "2026-11-28" not in cal and "2026-11-29" not in cal          # that weekend


def test_the_forward_calendar_skips_the_holidays_it_is_told_about():
    cal = vc.forward_calendar(["2026-11-27"], "2026-12-03", holidays=["2026-12-01"])
    assert "2026-11-30" in cal and "2026-12-02" in cal
    assert "2026-12-01" not in cal


def test_sessions_to_expiry_is_right_through_the_forward_calendar():
    from algo.series.vt import sessions_to
    cal = vc.forward_calendar(["2026-11-27"], "2026-12-31")
    assert sessions_to("2026-11-27", "2026-12-01", cal) == 2            # the specification's worked example


# ---- the day_auto wiring ---------------------------------------------------------------------------------------------
def fake_app(saved_dir):
    from algo.core.config import NSE
    return SimpleNamespace(market=NSE, paths=SimpleNamespace(saved=str(saved_dir)), stop=lambda name: None,
                           get=lambda name: None, has=lambda name: False)


def test_day_auto_only_adds_the_vt_step_when_it_is_asked_for(tmp_path, monkeypatch):
    """The step builds the clock from the SAVED days, so it needs nothing else running and goes at the master's
    time -- well before anything can read it."""
    import algo.api as api
    import algo.schedule as sched
    made = {}

    class FakeSchedule:
        def __init__(self, steps, **kw):
            made["names"] = [s.label for s in steps]
            made["at"] = {s.label: s.at for s in steps}

    monkeypatch.setattr(sched, "DaySchedule", FakeSchedule)
    monkeypatch.setattr(api, "_run", lambda p: None)
    monkeypatch.setattr(api, "_app", lambda: fake_app(tmp_path))

    api.day_auto(console=False)
    assert "vt" not in made["names"]

    api.day_auto(console=False, vt=True)
    assert "vt" in made["names"]
    assert made["at"]["vt"] == made["at"]["master"]
    assert made["names"].index("vt") < made["names"].index("candles")


def test_vt_refresh_rebuilds_rho_only_when_it_has_gone_stale(tmp_path, monkeypatch):
    """rho reads every candle file, which is the slow part. It drifts about 0.015 a session, so "auto" leaves it
    alone until it is RHO_STALE_SESSIONS old."""
    import algo.api as api
    saved = tmp_path / "saved"
    saved.mkdir()
    for d in ("2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27"):
        (saved / f"candles_{d}.parquet").write_bytes(b"")
    monkeypatch.setattr(api, "_app", lambda: fake_app(saved))
    calls = []

    def fake_refresh(*a, **k):
        calls.append(k.get("rho_too"))
        return {"shape": 0, "steps": 0, "rho": 0, "rho_asof": None}
    monkeypatch.setattr(vc, "refresh", fake_refresh)

    vc.write_json(vc.VtFiles(str(saved)).rho, {"asof": "2026-11-26", "rho": {}})     # one session old
    api.vt_refresh("2026-11-27")
    assert calls == [False]

    vc.write_json(vc.VtFiles(str(saved)).rho, {"asof": "2026-11-20", "rho": {}})     # five sessions old
    api.vt_refresh("2026-11-27")
    assert calls == [False, True]


def test_vt_refresh_builds_rho_the_first_time_there_is_none(tmp_path, monkeypatch):
    import algo.api as api
    saved = tmp_path / "saved"
    saved.mkdir()
    monkeypatch.setattr(api, "_app", lambda: fake_app(saved))
    calls = []
    monkeypatch.setattr(vc, "refresh", lambda *a, **k: (calls.append(k.get("rho_too")),
                                                        {"shape": 0, "steps": 0, "rho": 0, "rho_asof": None})[1])
    api.vt_refresh("2026-11-27")
    assert calls == [True]
