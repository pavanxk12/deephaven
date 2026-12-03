"""VT: the straddle V with its time decay removed.

V falls through the day for two reasons -- less time left, and the market re-pricing how much it expects the index
to move. VT strips out the first. Each minute it asks what full-session volatility today's V implies, given exactly
how much trading variance is still to come before expiry, and divides that by the volatility implied at the open.

    VT = 1   V is falling exactly as time alone requires
    VT > 1   the straddle is holding up: vol is being bid
    VT < 1   V is falling faster than time: vol is being sold

Pure data and numpy: no Deephaven, no pandas, so it is unit tested on its own. `StraddleEngine` calls `add_vt()`
once per minute with the rows it has just built, because the whole point is to do the work for every series in one
vectorised pass rather than per series.

The clock and rho are NOT built here. They are built before the open and handed over in a `VtClock`:

  * the intraday shape (`share`) is the expected variance of each minute, from the trailing sessions. Intraday
    variance is U-shaped -- heavy at the open, quiet at lunch, heavy into the close -- so measuring time in clock
    minutes over-states decay at lunch and under-states it into the close.
  * `rho` is overnight variance as a fraction of a session's. It must come from a series with a TRUE session open:
    measured on NIFTY, taking the 09:16 bar as the open (all a straddle table starting at 09:16 can see) gives
    rho 0.518 where the real 09:15 open gives 0.358, because the opening minute is the largest of the day and
    lands in the overnight numerator instead of the session denominator.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime
from datetime import time as dtime

import numpy as np

SQRT_2PI = math.sqrt(2.0 * math.pi)
SQRT_2_OVER_PI = math.sqrt(2.0 / math.pi)       # the ATM straddle: V = sqrt(2/pi) * sigma * sqrt(w)
NEWTON = 5                                      # Newton steps in the inversion (it converges in about three)
NEWTON_TOL = 1e-9                               # relative residual above which a row is bisected instead
BISECT = 60

_A = (0.254829592, -0.284496736, 1.421413741, -1.453152027, 1.061405429)
_P = 0.3275911


def ndtr(x):
    """The standard normal CDF, numpy only: the Deephaven venv has no scipy, and adding it would buy about
    0.1 ms a minute. Abramowitz & Stegun 7.1.26 on erf; max absolute error 7e-8, which is nothing here because
    VT is a RATIO of two sigmas found with the same function, so most of it cancels (measured: 2.6e-8 on VT)."""
    z = np.asarray(x, float) / math.sqrt(2.0)
    s = np.sign(z)
    a = np.abs(z)
    t = 1.0 / (1.0 + _P * a)
    y = 1.0 - (((((_A[4] * t + _A[3]) * t) + _A[2]) * t + _A[1]) * t + _A[0]) * t * np.exp(-a * a)
    return 0.5 * (1.0 + s * y)


def straddle_value(sigma, w, x):
    """A normal (Bachelier) straddle, zero rates. Over intraday-to-few-day horizons the lognormal correction and
    carry are second order. sigma is the one-standard-deviation move over a FULL session, w is variance-time left
    measured in sessions, x = S - K. At the money this is V = sqrt(2/pi) * sigma * sqrt(w): V decays with the
    square root of the variance still to come, not of clock time."""
    sigma, w, x = np.asarray(sigma, float), np.asarray(w, float), np.asarray(x, float)
    s = sigma * np.sqrt(np.maximum(w, 0.0))
    ok = s > 0
    d = np.divide(x, s, out=np.zeros_like(s * 1.0), where=ok)
    phi = np.exp(-0.5 * d * d) / SQRT_2PI
    return np.where(ok, s * (2 * phi + d * (2 * ndtr(d) - 1)), np.abs(x))


def _bisect(v, w, x):
    """The bracketed bisection, for the rows Newton cannot be trusted on."""
    good = np.isfinite(v) & (w > 0) & (v > np.abs(x) + 1e-9)
    lo = np.full(v.shape, 1e-6)
    hi = np.where(good, np.maximum(1.0, v * 4 / np.sqrt(np.maximum(w, 1e-12))), 1.0)
    for _ in range(BISECT):
        bad = good & (straddle_value(hi, w, x) < v)
        if not bad.any():
            break
        hi = np.where(bad, hi * 2, hi)
    for _ in range(BISECT):
        mid = (lo + hi) / 2
        up = straddle_value(mid, w, x) < v
        lo = np.where(up, mid, lo)
        hi = np.where(up, hi, mid)
    return (lo + hi) / 2


def implied_sigma(v, w, x):
    """The sigma that prices today's V, per row. NaN where there is no time value left to explain (V <= |x|).

    Newton where it is safe, bisection where it is not. The straddle is strictly increasing in sigma and its vega
    is analytic -- dV/dsigma = 2*sqrt(w)*phi(d) -- and the ATM closed form is an excellent first guess because V
    always sits on the strike nearest spot, so |x| <= step/2. That converges in about three steps instead of
    thirty halvings. It is NOT safe near expiry, where V approaches |x|, vega collapses and Newton wanders: over
    5,116,746 real rows plain Newton disagreed with a 60-step bisection on 668 of them (0.013%, worst 4%). So the
    residual is checked and only those rows are bisected -- 0.023% of rows -- after which the answer matches the
    bisection to 9.7e-09 relative, at a fifth of the cost."""
    v, w, x = np.asarray(v, float), np.asarray(w, float), np.asarray(x, float)
    good = np.isfinite(v) & np.isfinite(w) & np.isfinite(x) & (w > 0) & (v > np.abs(x) + 1e-9)
    rw = np.sqrt(np.maximum(w, 1e-12))
    sig = np.where(good, v / (SQRT_2_OVER_PI * rw), 1.0)
    for _ in range(NEWTON):
        s = sig * rw
        d = np.divide(x, s, out=np.zeros_like(s), where=s > 0)
        phi = np.exp(-0.5 * d * d) / SQRT_2PI
        f = s * (2 * phi + d * (2 * ndtr(d) - 1)) - v
        vega = 2 * rw * phi
        stepped = np.zeros_like(sig)
        np.divide(f, vega, out=stepped, where=vega > 1e-12)     # vega collapses near expiry: hold still, and let
        sig = np.maximum(sig - stepped, 1e-9)                   # the residual check below send the row to _bisect
    res = np.zeros(sig.shape)
    np.divide(np.abs(straddle_value(sig, w, x) - v), np.maximum(v, 1e-9), out=res, where=good)
    slow = good & ~(res <= NEWTON_TOL)                          # ~(<=) also catches a NaN residual
    if slow.any():
        sig = np.where(slow, _bisect(np.where(slow, v, 1.0), np.where(slow, w, 1.0), np.where(slow, x, 0.0)), sig)
    return np.where(good, sig, np.nan)


def expected_v(sigma, w, step, n: int = 8):
    """The straddle averaged over where spot can sit relative to V's strike, since V re-centres on the nearest one:
    x ~ Uniform(0, step/2), by an n-point midpoint rule. This is the theoretical ('time-only') fall when sigma is
    held at its opening value, and at w = 0 it is step/4, V's value at expiry."""
    sigma, w, step = np.asarray(sigma, float), np.asarray(w, float), np.asarray(step, float)
    tot = np.zeros(np.broadcast(sigma, w, step).shape, float)
    for i in range(n):
        tot = tot + straddle_value(sigma, w, (i + 0.5) / n * step / 2)
    return tot / n


def remaining_today(share, m):
    """The fraction of today's variance still to come after minute `m` (fractional allowed, for a live tick inside
    a bar). `share` holds one expected-variance share per session minute and sums to 1."""
    share = np.asarray(share, float)
    n = len(share)
    after = np.concatenate([np.cumsum(share[::-1])[::-1][1:], [0.0]])      # after[k] = share[k+1:].sum()
    m = np.asarray(m, float)
    k = np.clip(np.floor(m), 0, n - 1).astype(int)
    out = after[k] + (1.0 - (m - np.floor(m))) * share[k]
    return np.where(m <= 0, 1.0, np.where(m >= n, 0.0, out))


def sessions_to(day: str, expiry: str, calendar) -> int:
    """D: whole trading sessions AFTER `day`, up to and including `expiry` (0 on expiry day). Each one adds a
    session and an overnight to the variance clock, so getting it wrong is not subtle -- a day priced with D = 0
    by mistake is priced as an expiry day."""
    if expiry <= day:
        return 0
    return sum(1 for x in calendar if day < x <= expiry)


@dataclass(frozen=True)
class VtClock:
    """One symbol's variance clock, built before the open from sessions strictly before today, so VT at minute m
    never uses anything after m and the series can be backtested bar by bar."""
    share: np.ndarray                           # expected variance share per session minute; sums to 1
    rho: float = 0.25                           # overnight variance as a fraction of a session's
    profile_sessions: int = 0                   # how many sessions went into `share`; 0 means it is flat
    source: str = "flat"                        # "own" or "flat": whether this is really the symbol's own shape

    @staticmethod
    def flat(minutes: int) -> "VtClock":
        return VtClock(np.full(minutes, 1.0 / minutes), 0.25, 0, "flat")


@dataclass(frozen=True)
class VtConfig:
    """Everything VT needs that the straddle engine does not already have."""
    session_open: dtime                         # 09:15 IST / 09:30 ET
    minutes: int                                # 375 (NSE) / 390 (US)
    calendar: tuple[str, ...] = ()              # the trading sessions, ascending, reaching past the last expiry
    clocks: dict = field(default_factory=dict)  # symbol -> VtClock
    steps: dict = field(default_factory=dict)   # symbol -> strike step
    anchor_from: int = 5                        # the anchor window, in minutes since the open
    anchor_to: int = 15
    starts_at: int = 15                         # VT is undefined before this minute
    expiry_cutoff: int = 300                    # on expiry day VT stops here (14:15 IST): past it the bid/ask and
                                                # tick floor dominate and implied sigma explodes for microstructure
                                                # reasons, not volatility. Measured on NIFTY: median VT 1.13 at
                                                # 14:15, 1.4 at 14:30, 1.8 at 14:50, ~2.5 at 15:15.
    late_start_window: int = 10                 # when nothing in the anchor window was usable, anchor on the first
                                                # this many usable minutes instead and start VT after them


@dataclass
class VtState:
    """Per (symbol, expiry) series, for one day."""
    day: date | None = None
    samples: list = field(default_factory=list)     # implied sigmas seen in the anchor window
    late: list = field(default_factory=list)        # ... and the first usable ones, for the late-start fallback
    anchor: float = float("nan")

    def anchor_for(self, cfg: VtConfig, m: float) -> float:
        """The anchor is fixed for the day once the window has closed; the median makes it robust to one bad
        opening print."""
        if m < cfg.starts_at:
            return float("nan")
        if not math.isnan(self.anchor):
            return self.anchor
        if self.samples:
            self.anchor = float(np.median(self.samples))
        elif len(self.late) >= 1 and m > cfg.starts_at:
            self.anchor = float(np.median(self.late))
        return self.anchor


def minute_of(when: datetime, cfg: VtConfig) -> float:
    """Minutes since the session open. Fractional is fine: the +1 that turns a bar's start into its close is the
    caller's business, because a live tick inside a bar does not need it."""
    o = cfg.session_open
    return (when.hour * 60 + when.minute + when.second / 60.0) - (o.hour * 60 + o.minute + o.second / 60.0)


VT_COLUMNS = ("Sessions", "Step", "Rho", "ClockSrc", "W", "SigmaImpl", "SigmaAnchor", "VT", "VFair")
VT_IS_TEXT = tuple(c == "ClockSrc" for c in VT_COLUMNS)     # the writer needs to know which column is a string
_NAN = float("nan")
VT_EMPTY = tuple("" if t else _NAN for t in VT_IS_TEXT)     # what a row carries when VT could not be worked out


def add_vt(rows: list, when: datetime, cfg: VtConfig, states: dict) -> list:
    """Extend each of this minute's straddle rows with its VT fields, in ONE vectorised pass.

    `rows` are StraddleEngine rows: (Time, Symbol, Expiry, Fut, ATMStrike, ATMStraddle, MinStrike, V, ... ,
    Synthetic, IV). `states` is {(symbol, expiry): VtState}, kept by the caller across the day."""
    if not rows:
        return rows
    day = when.date()
    m = minute_of(when, cfg)
    sym = [r[1] for r in rows]
    exp = [r[2] for r in rows]
    v = np.array([r[7] for r in rows], float)
    kv = np.array([r[6] for r in rows], float)
    s = np.array([r[14] for r in rows], float)

    step = np.array([cfg.steps.get(k, _NAN) for k in sym], float)
    clocks = [cfg.clocks.get(k) or VtClock.flat(cfg.minutes) for k in sym]
    rho = np.array([c.rho for c in clocks], float)
    src = [c.source for c in clocks]

    iso = day.isoformat()
    n_sess = np.array([sessions_to(iso, e, cfg.calendar) for e in exp], float)
    left = np.array([remaining_today(c.share, m + 1) for c in clocks], float)
    w = left + n_sess * (1.0 + rho)

    x = np.clip(s - kv, -step / 2, step / 2)                    # V sits on the strike nearest spot, so |x| can
    sigma = implied_sigma(v, w, x)                              # never really exceed half a step; a larger value
                                                                # is a stale print and would wreck the inversion
    out = []
    for i, r in enumerate(rows):
        st = states.get((sym[i], exp[i]))
        if st is None or st.day != day:
            st = states[(sym[i], exp[i])] = VtState(day)
        sg = float(sigma[i])
        if math.isfinite(sg):
            if cfg.anchor_from <= m < cfg.anchor_to:
                st.samples.append(sg)
            elif not st.samples and len(st.late) < cfg.late_start_window:
                st.late.append(sg)
        a = st.anchor_for(cfg, m)
        on_expiry_day = n_sess[i] <= 0
        shown = (math.isfinite(a) and a > 0 and m >= cfg.starts_at
                 and (not on_expiry_day or m < cfg.expiry_cutoff))
        vt = sg / a if (shown and math.isfinite(sg)) else _NAN
        fair = float(expected_v(a, w[i], step[i])) if (math.isfinite(a) and m >= cfg.starts_at) else _NAN
        out.append(r + (float(n_sess[i]), float(step[i]), float(rho[i]), src[i],
                        float(w[i]), sg, float(a), float(vt), fair))
    return out
