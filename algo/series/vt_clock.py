"""Building the inputs VT needs that the straddle table does not already carry: the variance clock, rho, and the
strike step of each symbol.

Three things, on three different cadences, because they cost very different amounts:

  steps   once          the strike grid per symbol, pooled over the saved straddle days
  shape   daily         the intraday variance shape, from the F&O rate of the trailing sessions -- straddle files only
  rho     weekly        overnight variance as a fraction of a session's, from the CANDLE files

rho is the odd one out and it is worth knowing why. It needs a true session open, and the straddle series starts a
minute late (09:16 on NSE). Taking that first row as the open puts the opening minute -- the largest of the day --
in the overnight numerator and takes it out of the session denominator. Measured on NIFTY: rho 0.518 that way
against 0.358 from the real 09:15 candle open, which drags the anchor 6.7% low. So rho comes from the candles, and
because it drifts slowly (mean |rho(t) - rho(t-1)| = 0.015 over 111 symbols) weekly is often enough.

numpy only, with the Parquet reader injected, so none of this needs Deephaven to run or to test.
"""
from __future__ import annotations

import glob
import json
import math
import os
import re
from dataclasses import dataclass

import numpy as np

from algo.series.vt import VtClock

DAY_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
FUT_RE = re.compile(r"^(?P<root>.+) (?P<exp>\d{2}[A-Z]{3}\d{2}) FUT$")
MONTHS = {m: i + 1 for i, m in enumerate(("JAN", "FEB", "MAR", "APR", "MAY", "JUN",
                                          "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"))}

PROFILE_SESSIONS = 20       # trailing sessions behind the intraday shape
RHO_SESSIONS = 60           # ... and behind rho
RHO_MIN_OBS = 20
RHO_DEFAULT = 0.25
MIN_BARS = 0.80             # a session counts towards the shape only if it has this fraction of its minutes.
                            # The specification says 0.90, measured on index futures; the straddle series starts at
                            # 09:16 and thins out on the quieter stocks, and 0.80 is what lets 155 symbols a day
                            # have their own clock instead of 112.
SMOOTH = 5                  # centred rolling mean over the raw profile
FLOOR = 0.25                # ... then floor every minute at this fraction of a flat share


def read_parquet(path: str, columns: list) -> dict:
    """The default reader: pyarrow straight to numpy. Injected everywhere below so the builders can be tested
    without pyarrow, and so a caller that already has the data in hand can pass it in."""
    import pyarrow.parquet as pq
    t = pq.read_table(path, columns=columns)
    return {c: t.column(c).to_numpy(zero_copy_only=False) for c in columns}


def days_of(folder: str, prefix: str) -> list:
    """The saved days with this prefix, oldest first."""
    out = []
    for p in sorted(glob.glob(os.path.join(folder, f"{prefix}*.parquet"))):
        m = DAY_RE.search(os.path.basename(p))
        if m and ".tmp." not in os.path.basename(p):
            out.append((m.group(1), p))
    return out


def _minutes(times, open_min: int) -> np.ndarray:
    """"09:16:02" -> 1. The straddle table stores the time as text."""
    t = np.asarray(times).astype(str)
    hh = np.array([int(s[0:2]) for s in t])
    mm = np.array([int(s[3:5]) for s in t])
    return hh * 60 + mm - open_min


def _profile(close: np.ndarray) -> "np.ndarray | None":
    """One session's normalised variance profile: squared 1-minute log returns, scaled to sum to 1 so that a wild
    day and a quiet one weigh the same."""
    ok = np.isfinite(close) & (close > 0)
    if ok.sum() < MIN_BARS * len(close):
        return None
    c = close.astype(float).copy()
    idx = np.flatnonzero(ok)
    c[:idx[0]] = c[idx[0]]
    for i in np.flatnonzero(~ok):                                  # carry the last good print forward
        if i > idx[0]:
            c[i] = c[i - 1]
    r = np.empty(len(c))
    r[0] = 0.0                                                     # no separate open print in this series
    r[1:] = np.log(c[1:] / c[:-1])
    v = r * r
    tot = v.sum()
    return v / tot if tot > 0 else None


def _smooth_floor(raw: np.ndarray) -> np.ndarray:
    n = len(raw)
    pad = SMOOTH // 2
    padded = np.concatenate([raw[:pad][::-1], raw, raw[-pad:][::-1]])
    sm = np.convolve(padded, np.ones(SMOOTH) / SMOOTH, mode="valid")[:n]
    sm = np.maximum(sm, FLOOR / n)
    return (sm / sm.sum()).astype(float)


def build_shape(folder: str, day: str, minutes: int, open_min: int, column: str = "Fut",
                read=read_parquet, prefix: str = "straddle_") -> dict:
    """symbol -> share[minutes], from the straddle days strictly BEFORE `day`. Causal by construction: nothing
    here can see today, so VT at minute m never depends on anything after m and backtests bar by bar."""
    prior = [p for d, p in days_of(folder, prefix) if d < day][-PROFILE_SESSIONS:]
    acc: dict = {}
    for path in prior:
        cols = read(path, ["Time", "Symbol", column])
        m = _minutes(cols["Time"], open_min)
        keep = (m >= 0) & (m < minutes)
        m, sym, val = m[keep], np.asarray(cols["Symbol"]).astype(str)[keep], np.asarray(cols[column], float)[keep]
        order = np.argsort(sym, kind="stable")
        m, sym, val = m[order], sym[order], val[order]
        starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]]) if len(sym) else []
        ends = np.r_[starts[1:], len(sym)] if len(starts) else []
        for a, b in zip(starts, ends):
            series = np.full(minutes, np.nan)
            series[m[a:b]] = val[a:b]
            p = _profile(series)
            if p is not None:
                acc.setdefault(sym[a], []).append(p)
    return {s: _smooth_floor(np.mean(ps, axis=0)) for s, ps in acc.items() if len(ps) >= 5}


def daily_open_close(folder: str, read=read_parquet, prefix: str = "candles_") -> dict:
    """(day, root) -> (true session open, last close) of the near-month future, from the CANDLE files. Two numbers
    per series per day is all rho needs, so this stays tiny however long the history gets."""
    out: dict = {}
    for day, path in days_of(folder, prefix):
        cols = read(path, ["Minute", "Symbol", "Open", "Close"])
        sym = np.asarray(cols["Symbol"]).astype(str)
        hit = np.array([bool(FUT_RE.match(s)) for s in sym])
        if not hit.any():
            continue
        sym, mins = sym[hit], np.asarray(cols["Minute"])[hit]
        op, cl = np.asarray(cols["Open"], float)[hit], np.asarray(cols["Close"], float)[hit]
        roots = np.array([FUT_RE.match(s).group("root") for s in sym])
        exps = np.array([_expiry_key(FUT_RE.match(s).group("exp")) for s in sym])
        order = np.lexsort((mins, exps, roots))
        roots, exps, op, cl = roots[order], exps[order], op[order], cl[order]
        starts = np.flatnonzero(np.r_[True, roots[1:] != roots[:-1]])
        ends = np.r_[starts[1:], len(roots)]
        for a, b in zip(starts, ends):
            near = exps[a:b] == exps[a]                            # lexsort put the nearest expiry first
            o, c = op[a:b][near], cl[a:b][near]
            o, c = o[np.isfinite(o) & (o > 0)], c[np.isfinite(c) & (c > 0)]
            if len(o) and len(c):
                out[(day, roots[a])] = (float(o[0]), float(c[-1]), int(near.sum()))
    return out


def _expiry_key(s: str) -> int:
    return 2000 * 10000 + int(s[5:7]) * 10000 + MONTHS[s[2:5]] * 100 + int(s[0:2])


def build_rho(oc: dict, asof: str, minutes: int) -> dict:
    """root -> rho, from the trailing RHO_SESSIONS pairs at or before `asof`. Needs the TRUE open, which is why
    this reads the candles and not the straddle series."""
    days = sorted({d for d, _ in oc if d <= asof})
    roots = sorted({r for _, r in oc})
    out = {}
    for r in roots:
        on, se = [], []
        for prev, cur in list(zip(days[:-1], days[1:]))[-RHO_SESSIONS:]:
            a, b = oc.get((prev, r)), oc.get((cur, r))
            if a is None or b is None or b[2] < 0.90 * minutes:
                continue
            on.append(math.log(b[0] / a[1]) ** 2)                  # previous close -> this session's true open
            se.append(math.log(b[1] / b[0]) ** 2)                  # ... and open -> close within the session
        out[r] = (float(np.mean(on) / np.mean(se))
                  if len(on) >= RHO_MIN_OBS and np.mean(se) > 0 else RHO_DEFAULT)
    return out


def build_steps(folder: str, read=read_parquet, prefix: str = "straddle_") -> dict:
    """symbol -> strike step, the smallest gap between the strikes V has actually sat on. It is not stored
    anywhere, and VT needs it twice: to clamp the moneyness and to find the expiry floor (step/4)."""
    out: dict = {}
    for _, path in days_of(folder, prefix):
        cols = read(path, ["Symbol", "MinStrike"])
        sym = np.asarray(cols["Symbol"]).astype(str)
        k = np.asarray(cols["MinStrike"], float)
        order = np.argsort(sym, kind="stable")
        sym, k = sym[order], k[order]
        starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]]) if len(sym) else []
        ends = np.r_[starts[1:], len(sym)] if len(starts) else []
        for a, b in zip(starts, ends):
            u = np.unique(k[a:b][np.isfinite(k[a:b])])
            if len(u) > 1:
                d = float(np.diff(u).min())
                out[sym[a]] = min(out.get(sym[a], d), d)
    return out


# ---- the files on disk -------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class VtFiles:
    """Where the three inputs live. Small enough to keep beside the saved days."""
    folder: str

    def shape(self, day: str) -> str:
        return os.path.join(self.folder, f"vt_shape_{day}.json")

    @property
    def rho(self) -> str:
        return os.path.join(self.folder, "vt_rho.json")

    @property
    def steps(self) -> str:
        return os.path.join(self.folder, "vt_steps.json")

    @property
    def holidays(self) -> str:        # ["2027-01-26", ...]: the exchange closures a weekday rule cannot know
        return os.path.join(self.folder, "vt_holidays.json")


def write_json(path: str, obj) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f)
    os.replace(path + ".tmp", path)


def forward_calendar(observed, through: str, holidays=()) -> tuple:
    """The sessions VT can count, reaching PAST the last day there is a file for.

    This matters more than it looks. The calendar is built from the saved days, which stop at today, while every
    expiry worth pricing is in the future -- so a calendar that stopped at today would find no sessions between
    today and the expiry, call D = 0, and price an ordinary day as expiry day. Beyond the observed days it falls
    back to weekdays minus `holidays`; a missing holiday costs one session out of D, so keep the list current."""
    import datetime as _dt
    days = sorted(set(observed))
    last = days[-1] if days else through
    out = list(days)
    d, end, hol = _dt.date.fromisoformat(last), _dt.date.fromisoformat(through), set(holidays)
    while d < end:
        d += _dt.timedelta(days=1)
        s = d.isoformat()
        if d.weekday() < 5 and s not in hol and s > last:
            out.append(s)
    return tuple(out)


def read_json(path: str, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def refresh(saved: str, out: str, day: str, minutes: int, open_min: int,
            rho_too: bool = True, read=read_parquet) -> dict:
    """Build whatever `day` needs and write it next to the saved days. Returns a summary for the log.
    `rho_too=False` skips the candle pass, which is the expensive one and only has to run weekly."""
    files = VtFiles(out)
    shape = build_shape(saved, day, minutes, open_min, read=read)
    write_json(files.shape(day), {s: [round(float(x), 10) for x in v] for s, v in shape.items()})
    steps = build_steps(saved, read=read)
    write_json(files.steps, steps)
    rho = read_json(files.rho, {}) or {}
    if rho_too or not rho:
        rho = build_rho(daily_open_close(saved, read=read), day, minutes)
        write_json(files.rho, {"asof": day, "rho": rho})
        rho = {"asof": day, "rho": rho}
    return {"shape": len(shape), "steps": len(steps), "rho": len(rho.get("rho", {})), "rho_asof": rho.get("asof")}


def load_clocks(out: str, day: str, minutes: int) -> tuple:
    """(clocks, steps) for `day`, from whatever `refresh` last wrote. A symbol with no shape of its own gets a flat
    clock and says so in `VtClock.source`, so a reader can tell a real VT from a weak one."""
    files = VtFiles(out)
    shape = read_json(files.shape(day), {}) or {}
    rho_doc = read_json(files.rho, {}) or {}
    rho = rho_doc.get("rho", {})
    steps = read_json(files.steps, {}) or {}
    clocks = {}
    for s, v in shape.items():
        arr = np.asarray(v, float)
        if len(arr) == minutes:
            clocks[s] = VtClock(arr, float(rho.get(s, RHO_DEFAULT)), PROFILE_SESSIONS, "own")
    for s in steps:
        if s not in clocks:
            clocks[s] = VtClock(np.full(minutes, 1.0 / minutes), float(rho.get(s, RHO_DEFAULT)), 0, "flat")
    return clocks, {k: float(v) for k, v in steps.items()}
