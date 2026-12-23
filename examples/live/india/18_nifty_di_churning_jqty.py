# NIFTY DEPTH-IMBALANCE CHURNING, PRICE-BAND SERIES -- ONE strategy that runs the engine's Churning module in every option price band
# (BANDS) at once, switched by the candles' `di` column of the nearest NIFTY future (the bar's summed 5-level depth imbalance).
# Every number is in params.ini, section [nifty_di_churning].
#
#   BANDS: each band (e.g. "250": premium 250..300) has its own CE side and PE side (two portfolios) and its own churn values
#   (ival / jval / sval / maxqty / ...). All bands follow the same signal; each band churns ONE option at a time.
#   A band picks its option either by premium (MIN_PREMIUM .. MAX_PREMIUM) or by STRIKE: that many strikes from ATM (0 = ATM,
#   1 = OTM1, -1 = ITM1; OTM is up for a CE, down for a PE). ATM = the strike whose CE and PE last closes are the closest.
#   SL_X > 0: the stoploss is fill - SL_X x the switch-on's ival instead of fill - SL_OFFSET.
#
#   ARM, every minute (a new candle of the future), in every band (DI_SIDE = "AGAINST": fade the di, the default):
#       di >= DI_HIGH  -> arm the band's PE side: the nearest-expiry PUT the band picks (its premium range, or its STRIKE from ATM)
#       di <= -DI_HIGH -> arm the band's CE side: the same for the CALL
#       otherwise      -> nothing (an arm stays)
#     DI_SIDE = "WITH" follows the di instead: di >= DI_HIGH -> CE, di <= -DI_HIGH -> PE.
#     A future di for the OTHER side replaces the arm. A side that is running or winding down is not armed.
#   FRESH (FRESH_LOOK > 0): a signal bar counts only if it comes out of nowhere -- none of the FRESH_LOOK future bars before it had a
#     same-side di at or beyond FRESH_LEAN (di >= DI_HIGH needs all of them below +FRESH_LEAN; di <= -DI_HIGH all above -FRESH_LEAN).
#     A di that has been leaning that way for a while is real pressure, and fading it is what lost. A skipped bar arms nothing and
#     leaves an existing arm alone. FRESH_LOOK = 0: off, every signal bar counts.
#     An arm waits at most ARM_MAX_BARS bars after the arming bar (only while its side still winds down); then forgotten.
#   TRIGGER: right away, once the armed side is IDLE -> the band's other side, if running, is SQUARED UP, and this side is switched on.
#   Only inside the entry window WINDOW_START..WINDOW_END (IST); at EXIT_AT every side is squared up and unsubscribed.
#
#   DYN_CHURN (ON = 1): at switch-on, ival / jval / sval come from the picked option's own recent movement instead of the band's CHURN:
#       move = sum of (High - Low) of its candles in the last BARS minutes / BARS   (a minute with no candle counts as 0)
#       ival = IVAL_X * move (at least MIN_IVAL), jval = JVAL_X * ival, sval = SVAL_X * ival (0 = the band's own sval); all to 0.05
#     Fewer than MIN_BARS candles in that window -> the band's own CHURN values. Everything else (maxqty, jqty1, ...) stays the band's.
#
#   A side's life:
#       IDLE    -> subscribe (T1 = the option) -> Pause -> apply CHURN (+ DYN_CHURN values) -> UnPause   -> ACTIVE
#       ACTIVE  -> first fill on orders_trade: Pause -> apply stoploss = fill - SL_OFFSET (or SL_X x ival) -> UnPause  (no target price)
#       ACTIVE  -> E >= maxqty/2 - 1, flat or not (once): Pause -> apply jqty1 = JQTY1_AFTER_HALF -> UnPause (still ACTIVE)
#       ACTIVE  -> curpnl >= M2M_TRAIL_AT (once; 0 = never): Pause -> apply maxloss = MAXLOSS_AFTER_TRAIL -> UnPause (still ACTIVE)
#       ACTIVE  -> strategy_events shows one of HIT_MARKERS                                               -> WINDING
#       ACTIVE  -> strategy_events shows actpos=O[0] E[n] X[n] with n >= maxqty                           -> WINDING
#       ACTIVE  -> the band's other side is switched on: squareup -> SQUARING; the squareup ACKed ok      -> WINDING
#       WINDING -> strategy_events shows it flat (E = X) -> unsubscribe UNSUB_AFTER_S later -> IDLE
#
# Start: running this file (algo_start("nifty_di_churning")). Then algo_status / algo_exit / algo_stop("nifty_di_churning"),
# or nifty_di_churning_status() / nifty_di_churning_exit_all() / nifty_di_churning_stop(). EXIT_AT squares up and unsubscribes every side.

from algo.strategies import IndiaSelfClosing, strategy


@strategy("nifty_di_churning", market="india")
class NiftyDiChurn(IndiaSelfClosing):
    EXPORT = "nifty_di_churning"

    def build(self):
        import re
        import threading
        from collections import deque
        from datetime import datetime

        import pandas as pd

        from algo import current
        from algo.comms.nats_service import NO_SERVICE
        from algo.core.config import PF_PER_USER

        # =============================== USER INPUT (params.ini [nifty_di_churning]) ===============================
        P = self.P
        USER = int(P["USER"])
        STRATEGY = P["STRATEGY"]
        PF_START = int(P["PF_START"])
        UNDERLYING = str(P["UNDERLYING"]).upper()
        DI_HIGH = float(P["DI_HIGH"])                    # |di| >= DI_HIGH arms a side in every band
        DI_SIDE = str(P.get("DI_SIDE", "AGAINST")).upper()   # AGAINST: di >= DI_HIGH -> PE, <= -DI_HIGH -> CE; WITH: the reverse
        ARM_MAX_BARS = int(P["ARM_MAX_BARS"])            # an arm waits at most this many bars after the arming bar, then is forgotten
        FRESH_LOOK = int(P.get("FRESH_LOOK", 0))         # a signal bar counts only if none of the FRESH_LOOK bars before it leaned the
        FRESH_LEAN = float(P.get("FRESH_LEAN", 20))      # same way by FRESH_LEAN or more (0 = off); see FRESH above
        UNSUB_AFTER_S = float(P["UNSUB_AFTER_S"])        # after the side shows flat (E = X)
        HIT_MARKERS = [str(x).lower() for x in P["HIT_MARKERS"]]
        CHURN_COMMON = dict(P["CHURN_COMMON"])           # Churning fields every band shares (gtw, ranges, jqty2, maxprofit, maxloss)
        ENGINE = dict(P.get("ENGINE", {}))               # gtw (the server code) comes from here unless CHURN_COMMON has it
        MAXLOSS_AFTER_TRAIL = float(P["MAXLOSS_AFTER_TRAIL"])
        DYN = dict(P.get("DYN_CHURN", {}))               # ival / jval / sval from the option's recent candle range; see above
        DYN_ON = bool(int(DYN.get("ON", 0)))
        DYN_BARS = int(DYN.get("BARS", 10))
        DYN_IVAL_X, DYN_JVAL_X = float(DYN.get("IVAL_X", 0.75)), float(DYN.get("JVAL_X", 0.9))
        DYN_SVAL_X, DYN_MIN_IVAL = float(DYN.get("SVAL_X", 0)), float(DYN.get("MIN_IVAL", 0.5))
        DYN_MIN_BARS = int(DYN.get("MIN_BARS", 5))
        BANDS = {}                                       # "250" / "ATM" -> its settings; see params.ini BANDS
        for name, b in dict(P["BANDS"]).items():
            churn = dict(CHURN_COMMON, **dict(b["CHURN"]))
            strike = b.get("STRIKE")                     # strikes from ATM (- ITM, 0 ATM, + OTM) instead of a premium range
            if " " in str(name) or (strike is None and ("MIN_PREMIUM" not in b or "MAX_PREMIUM" not in b)):
                raise ValueError(f"band {name!r}: no spaces in its name, and either STRIKE or MIN_PREMIUM + MAX_PREMIUM")
            BANDS[str(name)] = dict(lo=float(b.get("MIN_PREMIUM", 0)), hi=float(b.get("MAX_PREMIUM", 0)),
                                    strike=None if strike is None else int(strike),
                                    sl=float(b.get("SL_OFFSET", 0)), sl_x=float(b.get("SL_X", 0)),
                                    jqty_after=int(b["JQTY1_AFTER_HALF"]), trail_at=float(b.get("M2M_TRAIL_AT", 0)),
                                    churn=churn, maxqty=int(churn["maxqty"]), half=int(churn["maxqty"]) // 2 - 1)
        self.use(locals())

        app = current()
        m = app.master
        IST = self.tz
        if DI_HIGH <= 0 or not BANDS:
            raise ValueError("DI_HIGH must be above 0 and BANDS must name at least one band")
        if DI_SIDE not in ("AGAINST", "WITH"):
            raise ValueError(f"DI_SIDE must be AGAINST or WITH, not {DI_SIDE!r}")
        UP_SIDE, DOWN_SIDE = ("PE", "CE") if DI_SIDE == "AGAINST" else ("CE", "PE")     # di >= DI_HIGH / di <= -DI_HIGH
        if FRESH_LOOK < 0 or (FRESH_LOOK > 0 and not 0 < FRESH_LEAN <= DI_HIGH):
            raise ValueError("FRESH_LOOK must be 0 (off) or more, and FRESH_LEAN above 0 and at most DI_HIGH")
        if DYN_ON and not (DYN_BARS > 0 and DYN_IVAL_X > 0 and 0 < DYN_JVAL_X < 1 and DYN_SVAL_X >= 0 and DYN_MIN_IVAL > 0
                           and 0 < DYN_MIN_BARS <= DYN_BARS):
            raise ValueError("DYN_CHURN: BARS > 0, IVAL_X > 0, 0 < JVAL_X < 1, SVAL_X >= 0, MIN_IVAL > 0, 0 < MIN_BARS <= BARS")

        def svc():
            return current().get("nats") or NO_SERVICE

        # ---- the instruments: the nearest future and the nearest expiry's options --------------------------------------------
        today = pd.Timestamp(datetime.now(IST).date())
        FUTURE = m.nearest_future(UNDERLYING, today)
        if FUTURE is None:
            raise RuntimeError(f"{UNDERLYING}: no future in the master")
        FUTURE = int(FUTURE)

        def chain(ot):
            exps = sorted(e for e in m.expiries(UNDERLYING, ot) if pd.Timestamp(e).normalize() >= today)
            if not exps:
                raise RuntimeError(f"{UNDERLYING}: no {ot} expiry today or later")
            strikes, tokens = m.strikes(UNDERLYING, exps[0], ot)
            return exps[0], [int(t) for t in tokens], {float(s): int(t) for s, t in zip(strikes, tokens)}

        EXPIRY, PE_TOKENS, PE_AT = chain("PE")
        _, CE_TOKENS, CE_AT = chain("CE")
        STRIKES = sorted(set(PE_AT) & set(CE_AT))         # strikes with both a CE and a PE: ATM and the STRIKE steps count on these
        WANTED = set(PE_TOKENS) | set(CE_TOKENS) | {FUTURE}

        def band_text(b):
            if b["strike"] is None:
                return f"{b['lo']:g}-{b['hi']:g}"
            return "ATM" if b["strike"] == 0 else f"{'OTM' if b['strike'] > 0 else 'ITM'}{abs(b['strike'])}"

        print(f"{STRATEGY}: {UNDERLYING} future {FUTURE}, expiry {pd.Timestamp(EXPIRY):%Y-%m-%d}: {len(PE_TOKENS)} PE / {len(CE_TOKENS)} CE, "
              f"user {USER}, di +-{DI_HIGH:g} {DI_SIDE} (di >= {DI_HIGH:g} -> {UP_SIDE}, <= -{DI_HIGH:g} -> {DOWN_SIDE}), bands "
              + ", ".join(f"{band_text(b)}" + (f" (sl {b['sl_x']:g} x ival)" if b["sl_x"] > 0 else "") for b in BANDS.values())
              + (f", dynamic ival {DYN_IVAL_X:g} x {DYN_BARS}-bar range, jval {DYN_JVAL_X:g} x ival, "
                 f"sval {'band' if DYN_SVAL_X == 0 else format(DYN_SVAL_X, 'g') + ' x ival'}" if DYN_ON else ", fixed band ival / jval")
              + (f", fresh only (no same-side di beyond +-{FRESH_LEAN:g} in the {FRESH_LOOK} bars before)" if FRESH_LOOK > 0 else ""))

        # ---- state: one entry per (band, side), keyed "250 CE" -----------------------------------------------------------------
        lock = threading.RLock()
        ltp = {}                                          # token -> last 1-minute close (rupees), from the candles
        BAR_NS = int(app.shared.get("candle_seconds", 60)) * 1_000_000_000      # one candle bar, in ns
        ranges = {}                                       # token -> deque of (bar minute ns, High - Low), the last DYN_BARS + a few
        newest = {"bar": None}                            # the latest candle minute seen (ns)
        KEYS = [f"{band} {side}" for band in BANDS for side in ("PE", "CE")]
        sides = {k: {"band": k.split()[0], "side": k.split()[1], "pf": None, "state": "IDLE", "token": None, "first_fill": None,
                     "why": "", "unsub_timer": None, "extra": {}, "bumped": False, "trailed": False,
                     "flat": False, "actpos": "", "rows": 0}       # flat / actpos / rows: from its latest strategy_events actpos row
                 for k in KEYS}
        armed = {band: {"side": None, "token": None, "px": None, "since": None, "fut_di": None} for band in BANDS}
        last = {"di": None, "minute": None}
        fut_hist = deque(maxlen=64)                       # (bar minute ns, di) of the future's recent candles, for FRESH

        def key(band, side):
            return f"{band} {side}"

        def payload(k, token, **extra):
            s = sides[k]
            p = {"strategyname": "Churning", "side": "BUY", "PRNT": 1, "openq": 0, "tpr": 0.0, "target": 0.0, "stoploss": 0.0}
            churn = BANDS[s["band"]]["churn"]
            if "gtw" not in churn and "SERVERCODE" in ENGINE:
                p["gtw"] = int(ENGINE["SERVERCODE"])
            p.update(churn)
            p.update(extra)
            p.update({"T1": int(token), "USERIDENTIFIER": USER, "user_id": USER})
            return p

        PAUSE = {"Action": "Pause", "USERIDENTIFIER": USER, "user_id": USER}
        UNPAUSE = {"Action": "UnPause", "USERIDENTIFIER": USER, "user_id": USER}

        def run_steps(k, label, steps, after_ok=None, after_fail=None):
            """steps: [(name, cmd, payload)] back to back on the side's lane, each only after the previous one was ACKed ok."""
            pf = sides[k]["pf"]

            async def job(call):
                r = None
                for name, cmd, body in steps:
                    r = await call(cmd, body)
                    ok = bool(getattr(r, "ok", False))
                    print(f"{STRATEGY}: {k} PF {pf} {name} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                    if not ok:
                        if after_fail:
                            after_fail()
                        return r
                if after_ok:
                    after_ok()
                return r
            return svc().submit(pf, job, user=USER, client=STRATEGY, label=label)

        # ---- choosing the option -------------------------------------------------------------------------------------------
        def atm():
            """The strike whose CE and PE last closes are the closest (no future basis in it). None until both have prices."""
            best = None
            for k in STRIKES:
                c, p = ltp.get(CE_AT[k]), ltp.get(PE_AT[k])
                if c is not None and p is not None and (best is None or abs(c - p) < best[1]):
                    best = (k, abs(c - p))
            return None if best is None else best[0]

        def pick(band, side):
            """The band's option of that side. STRIKE band: STRIKE strikes from ATM, OTM up for a CE and down for a PE (negative = ITM).
            Premium band: priced lo <= px < hi, the closest to the band's middle. None if none qualifies yet."""
            B = BANDS[band]
            if B["strike"] is not None:
                a = atm()
                if a is None:
                    return None
                i = STRIKES.index(a) + (B["strike"] if side == "CE" else -B["strike"])
                if not 0 <= i < len(STRIKES):
                    return None
                t = (CE_AT if side == "CE" else PE_AT)[STRIKES[i]]
                px = ltp.get(t)
                return None if px is None else (t, px)
            aim = (B["lo"] + B["hi"]) / 2
            best = None
            for t in (PE_TOKENS if side == "PE" else CE_TOKENS):
                px = ltp.get(t)
                if px is None or px < B["lo"] or px >= B["hi"]:
                    continue
                if best is None or abs(px - aim) < abs(best[1] - aim):
                    best = (t, px)
            return best

        # ---- DYN_CHURN: ival / jval / sval from the option's recent candle range ----------------------------------------------
        def tick(x):
            return round(round(x * 20) / 20, 2)                      # 0.05 steps

        def dyn_values(band, token):
            """{} (the band's own CHURN values) or {"ival", "jval", "sval"} from the token's last DYN_BARS candles."""
            if not DYN_ON or newest["bar"] is None:
                return {}
            since = newest["bar"] - DYN_BARS * BAR_NS
            got = [r for t, r in ranges.get(token, ()) if t > since]
            if len(got) < DYN_MIN_BARS:
                print(f"{STRATEGY}: {band}: {m.symbol_of.get(token, token)} has {len(got)} candles in the last {DYN_BARS} min "
                      f"(< {DYN_MIN_BARS}): the band's own ival / jval / sval")
                return {}
            mv = sum(got) / DYN_BARS
            ival = max(tick(DYN_MIN_IVAL), tick(DYN_IVAL_X * mv))
            jval = min(max(0.05, tick(DYN_JVAL_X * ival)), tick(ival - 0.05))
            sval = tick(DYN_SVAL_X * ival) if DYN_SVAL_X > 0 else float(BANDS[band]["churn"].get("sval", 0))
            if abs(sval - ival) < 1e-9:                              # the engine refuses sval == ival
                sval = tick(sval + 0.05)
            print(f"{STRATEGY}: {band}: {m.symbol_of.get(token, token)} avg range {mv:.2f} over {DYN_BARS} min "
                  f"({len(got)} candles) -> ival {ival:g} jval {jval:g} sval {sval:g}")
            return {"ival": ival, "jval": jval, "sval": sval}

        # ---- switching sides -----------------------------------------------------------------------------------------------
        def activate(k, token, px):
            s = sides[k]
            s.update(state="ACTIVE", token=token, first_fill=None, why="", extra={}, bumped=False, trailed=False)
            print(f"{STRATEGY}: {k} ON -- PF {s['pf']} token {token} ({m.symbol_of.get(token, token)}) at {px:g}")
            s["extra"] = dyn_values(s["band"], token)                    # kept in every later apply (sl, jqty1, maxloss)
            body = payload(k, token, **s["extra"])
            run_steps(k, f"{k} on", [("subscribe", "subscribe", body), ("pause", "pause_unpause", PAUSE),
                                     ("apply", "apply", body), ("unpause", "pause_unpause", UNPAUSE)])

        def schedule_unsub(k):
            """WINDING and flat (E = X): unsubscribe UNSUB_AFTER_S from now, once."""
            s = sides[k]
            if s["state"] == "WINDING" and s["unsub_timer"] is None and s["flat"]:
                print(f"{STRATEGY}: {k} PF {s['pf']} is flat ({s['actpos']}): unsubscribing in {UNSUB_AFTER_S:g}s")
                s["unsub_timer"] = self.later(UNSUB_AFTER_S, unsubscribe, k)

        SQUAREUP_WAIT_S = 30           # after a switch's squareup: no fresh actpos row by then and the last one was flat -> unsubscribe anyway

        def wind_down(k, why, squareup):
            """ACTIVE -> WINDING, unsubscribed once it shows flat (E = X).
            squareup=True (the band's other side was switched on): ACTIVE -> SQUARING, a squareup is sent, and only once it is ACKed ok
            -> WINDING. Only an actpos row after the ACK counts; none within SQUAREUP_WAIT_S and the last one flat -> unsubscribed anyway."""
            s = sides[k]
            if s["state"] != "ACTIVE":
                return
            if not squareup:
                s.update(state="WINDING", why=why)
                print(f"{STRATEGY}: {k} PF {s['pf']} done ({why}); unsubscribe {UNSUB_AFTER_S:g}s after it shows E = X")
                return
            s.update(state="SQUARING", why=why)
            print(f"{STRATEGY}: {k} PF {s['pf']} squareup ({why})")

            def squared():
                with lock:
                    if s["state"] != "SQUARING":
                        return
                    was_flat, seen = s["flat"], s["rows"]
                    s.update(state="WINDING", flat=False)                  # only a row after the squareup counts
                    print(f"{STRATEGY}: {k} PF {s['pf']} squared up; unsubscribe {UNSUB_AFTER_S:g}s after it shows E = X")

                def no_news():
                    with lock:
                        if s["state"] == "WINDING" and s["unsub_timer"] is None and s["rows"] == seen and was_flat:
                            s["flat"] = True
                            print(f"{STRATEGY}: {k} PF {s['pf']}: no new actpos row in {SQUAREUP_WAIT_S}s and it was flat")
                            schedule_unsub(k)
                self.later(SQUAREUP_WAIT_S, no_news)

            def not_squared():
                print(f"{STRATEGY}: {k} PF {s['pf']} squareup FAILED -- it may still be churning; check it on the console")
            run_steps(k, f"{k} squareup", [("squareup", "squareup", None)], after_ok=squared, after_fail=not_squared)

        def unsubscribe(k):
            s = sides[k]
            with lock:
                if s["state"] != "WINDING" or not self.alive():
                    s["unsub_timer"] = None
                    return
                token = s["token"]

            def done():
                with lock:
                    s.update(state="IDLE", token=None, first_fill=None, unsub_timer=None, why="", flat=False, actpos="")
                print(f"{STRATEGY}: {k} PF {s['pf']} unsubscribed -- IDLE")

            def failed():
                with lock:
                    s["unsub_timer"] = None                       # tried again on its next flat row
                print(f"{STRATEGY}: {k} PF {s['pf']} unsubscribe FAILED -- tried again on its next E = X row")
            run_steps(k, f"{k} unsub", [("unsubscribe", "unsubscribe", payload(k, token))], after_ok=done, after_fail=failed)

        # ---- ARM and TRIGGER, per band ---------------------------------------------------------------------------------------
        def disarm(band, why=""):
            a = armed[band]
            if a["side"] is not None and why:
                print(f"{STRATEGY}: {band} {a['side']} arm on {m.symbol_of.get(a['token'], a['token'])} dropped ({why})")
            a.update(side=None, token=None, px=None, since=None, fut_di=None)

        def may_trade():
            return self.in_window() and self.may_enter() and self.sending

        def leaning(di, minute):
            """FRESH: the first of the FRESH_LOOK bars before `minute` whose di leaned the same way by FRESH_LEAN or more, as
            (minute ns, di); None = the signal is fresh (or FRESH is off)."""
            if FRESH_LOOK <= 0:
                return None
            since = minute - FRESH_LOOK * BAR_NS
            for t, d in fut_hist:
                if since <= t < minute and (d >= FRESH_LEAN if di > 0 else d <= -FRESH_LEAN):
                    return t, d
            return None

        def on_signal(di, minute):
            """The future's di: arm (or re-arm) the wanted side in every band."""
            want = UP_SIDE if di >= DI_HIGH else DOWN_SIDE if di <= -DI_HIGH else None
            if want is None or not may_trade():
                return
            lean = leaning(di, minute)
            if lean is not None:
                print(f"{STRATEGY}: future di {di:+.2f} not fresh -- the {pd.Timestamp(lean[0], tz='UTC').tz_convert(IST):%H:%M} bar "
                      f"already had {lean[1]:+.2f}: no arm")
                return
            with lock:
                for band, a in armed.items():
                    if a["side"] == want:
                        continue                                 # already armed for this side: keep its option
                    if a["side"] is not None:
                        disarm(band, f"future di {di:+.2f} now says {want}")
                    if sides[key(band, want)]["state"] != "IDLE":
                        continue                                 # this side is running or winding down: nothing to arm
                    got = pick(band, want)
                    if got is None:
                        B = BANDS[band]
                        print(f"{STRATEGY}: {band} {want}: future di {di:+.2f} but " +
                              (f"no {band_text(B)} option with a price yet (ATM {atm()})" if B["strike"] is not None
                               else f"no option priced {B['lo']:g}-{B['hi']:g} yet"))
                        continue
                    a.update(side=want, token=got[0], px=got[1], since=minute, fut_di=di)
                    print(f"{STRATEGY}: {band} {want} ARMED by future di {di:+.2f} -- {m.symbol_of.get(got[0], got[0])} at {got[1]:g}")

        def check_trigger():
            """Every armed band whose side is IDLE: square up its other side, switch this side on."""
            if not may_trade():
                return
            with lock:
                for band, a in armed.items():
                    side, token = a["side"], a["token"]
                    if side is None or sides[key(band, side)]["state"] != "IDLE":
                        continue                                 # not armed, or still winding down from before: stays armed
                    other = key(band, "CE" if side == "PE" else "PE")
                    px = ltp.get(token, a["px"])
                    print(f"{STRATEGY}: {band} {side} TRIGGERED -- {m.symbol_of.get(token, token)} (armed by future di {a['fut_di']:+.2f})")
                    disarm(band)
                    if sides[other]["state"] == "ACTIVE":
                        wind_down(other, f"{band} {side} triggered", squareup=True)
                    activate(key(band, side), token, px)

        # ---- the candles: prices of the chain, and di of the future once a minute ---------------------------------------
        def on_candle(update, is_replay):
            ch = update.added(["token", "Close", "Minute", "di", "High", "Low"])
            if ch is None:
                return
            di = fut_min = None
            for tok, close, minute, d, hi, lo in zip(ch["token"], ch["Close"], ch["Minute"], ch["di"], ch["High"], ch["Low"]):
                tok = int(tok)
                if tok not in WANTED:
                    continue
                if close is not None and close > 0:
                    ltp[tok] = float(close)
                if DYN_ON and tok != FUTURE and hi is not None and lo is not None and hi >= lo > 0 and minute is not None:
                    t_ns = pd.Timestamp(minute).value
                    q = ranges.get(tok)
                    if q is None:
                        q = ranges[tok] = deque(maxlen=DYN_BARS + 5)
                    q.append((t_ns, float(hi) - float(lo)))
                    if newest["bar"] is None or t_ns > newest["bar"]:
                        newest["bar"] = t_ns
                if tok == FUTURE and d is not None:
                    di, fut_min, last["minute"] = float(d), pd.Timestamp(minute).value, minute
                    fut_hist.append((fut_min, di))                # every future bar (a replay too); FRESH looks only at earlier ones
            if di is not None:
                last["di"] = di
                with lock:                                       # a future bar past an arm's last bar: that arm is forgotten
                    for band, a in armed.items():
                        if a["side"] is not None and fut_min > a["since"] + ARM_MAX_BARS * BAR_NS:
                            disarm(band, f"its side was not idle within {ARM_MAX_BARS} bars")
                on_signal(di, fut_min)                           # arm first ...
            check_trigger()                                      # ... then switch on what is armed and idle

        # ---- strategy_events: the hits, E = X, half-way jqty1, trailing ------------------------------------------------------
        def key_of_wire(wire_pf):
            pf = int(wire_pf) - USER * PF_PER_USER
            for k, s in sides.items():
                if s["pf"] == pf:
                    return k
            return None

        def change(k, label, **fields):
            """Pause -> apply (with every change made so far in this run, plus `fields`) -> UnPause."""
            s = sides[k]
            s["extra"] = dict(s["extra"], **fields)
            run_steps(k, f"{k} {label}", [("pause", "pause_unpause", PAUSE),
                                          (f"apply {label}", "apply", payload(k, s["token"], **s["extra"])),
                                          ("unpause", "pause_unpause", UNPAUSE)])

        ACTPOS = re.compile(r"actpos=O\[(-?\d+)\]\s*E\[(\d+)\]\s*X\[(\d+)\]", re.I)
        CURPNL = re.compile(r"curpnl=(-?\d+(?:\.\d+)?)", re.I)

        def on_event(update, is_replay):
            for kind in ("added", "modified"):
                ch = getattr(update, kind)(["PF", "Payload"])
                if not ch:
                    continue
                for wire_pf, text in zip(ch["PF"], ch["Payload"]):
                    if wire_pf is None or not text:
                        continue
                    k = key_of_wire(wire_pf)
                    if k is None:
                        continue
                    text = str(text)
                    low = text.lower()
                    g = ACTPOS.search(text)
                    pos = (int(g.group(1)), int(g.group(2)), int(g.group(3))) if g else None
                    with lock:
                        s = sides[k]
                        B = BANDS[s["band"]]
                        if s["state"] == "IDLE":
                            continue
                        if pos is not None:
                            o, e, x = pos
                            s["flat"], s["actpos"] = (o == 0 and e == x), f"O[{o}] E[{e}] X[{x}]"
                            s["rows"] += 1
                        if s["state"] == "ACTIVE":
                            hit = next((h for h in HIT_MARKERS if h in low), None)
                            if hit:
                                wind_down(k, hit, squareup=False)
                            elif pos is not None and s["flat"] and pos[1] >= B["maxqty"]:
                                wind_down(k, f"E = X = maxqty {B['maxqty']}", squareup=False)
                            elif pos is not None and pos[1] >= B["half"] and not s["bumped"]:     # E reached it, flat or not
                                s["bumped"] = True
                                print(f"{STRATEGY}: {k} PF {s['pf']} at {s['actpos']}: jqty1 -> {B['jqty_after']}")
                                change(k, f"jqty1={B['jqty_after']}", jqty1=B["jqty_after"])
                            c = CURPNL.search(text)
                            pnl = float(c.group(1)) if c else None
                            if (s["state"] == "ACTIVE" and pnl is not None and B["trail_at"] > 0 and pnl >= B["trail_at"]
                                    and not s["trailed"]):
                                s["trailed"] = True
                                print(f"{STRATEGY}: {k} PF {s['pf']} curpnl {pnl:g} >= {B['trail_at']:g}: maxloss -> {MAXLOSS_AFTER_TRAIL:g}")
                                change(k, f"maxloss={MAXLOSS_AFTER_TRAIL:g}", maxloss=MAXLOSS_AFTER_TRAIL)
                        schedule_unsub(k)                          # WINDING and flat -> unsubscribe in UNSUB_AFTER_S

        # ---- orders_trade: the first fill sets the stoploss price (no target) --------------------------------------------------
        def on_trade(update, is_replay):
            ch = update.added(["PF", "token", "buy_sell", "fill_quantity", "fill_price"])
            if not ch:
                return
            for wire_pf, tok, bs, qty, price in zip(ch["PF"], ch["token"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"]):
                if wire_pf is None or not qty or qty <= 0 or not price or bs != 1:      # the entry is a BUY (side "BUY")
                    continue
                k = key_of_wire(wire_pf)
                if k is None:
                    continue
                with lock:
                    s = sides[k]
                    if s["state"] != "ACTIVE" or s["first_fill"] is not None or int(tok) != s["token"]:
                        continue
                    div = m.divisor_of.get(int(tok)) or app.market.price_div
                    fill = round(float(price) / div, 2)
                    s["first_fill"] = fill
                    B = BANDS[s["band"]]
                    if B["sl_x"] > 0:                                           # SL_X: SL_X x this switch-on's ival (dynamic or the band's)
                        iv = float(s["extra"].get("ival", B["churn"].get("ival", 0)))
                        off = tick(B["sl_x"] * iv)
                    else:
                        off = B["sl"]
                    sl = round(fill - off, 2) if off > 0 else 0.0               # 0 = no stoploss price
                    print(f"{STRATEGY}: {k} PF {s['pf']} first fill {fill:g} -> stoploss {sl:g}"
                          + (f" ({B['sl_x']:g} x ival {iv:g})" if B["sl_x"] > 0 else ""))
                    change(k, "sl", stoploss=sl)

        # ---- start ------------------------------------------------------------------------------------------------------
        nats_connect(user=USER, client=STRATEGY)
        registry_connect()
        algo_start(USER, STRATEGY, pf_start=PF_START)
        pf_track(STRATEGY, [FUTURE], slots=len(KEYS))
        nats_send(True, client=STRATEGY)                           # pf_assign gives no number while sending is off
        for slot, k in enumerate(KEYS):                            # fixed portfolios, found again after a restart
            a = pf_assign(STRATEGY, FUTURE, FUTURE, name=f"{UNDERLYING} di churn {k}", slot=slot)
            if not a:
                raise RuntimeError(f"{STRATEGY}: no portfolio for {k} (is sending on?)")
            sides[k]["pf"] = int(a["pf"])
        print(f"{STRATEGY}: portfolios " + ", ".join(f"{k} {s['pf']}" for k, s in sides.items()))

        events = app.tables.get("strategy_events") or globals().get("strategy_events")
        trades = app.tables.get("orders_trade") or globals().get("orders_trade")
        if events is None or trades is None:
            raise RuntimeError(f"{STRATEGY}: strategy_events and orders_trade must be in the session")
        self.follow_events("strategy_events", on_event, ["PF", "Payload"], events)
        self.follow_events("orders_trade", on_trade, ["PF", "token", "buy_sell", "fill_quantity", "fill_price"], trades)
        listener = watch("candles", on_candle, owner=STRATEGY)    # follows the table if candles are restarted
        if listener is not None:
            self.on_teardown(listener.stop)

        # ---- exit / status -------------------------------------------------------------------------------------------------
        def positions():
            return {k: s for k, s in sides.items() if s["state"] != "IDLE"}

        def leave(k, why):
            s = sides[k]
            print(f"{STRATEGY}: {k} PF {s['pf']}: squareup ({why})")
            with lock:
                if s["state"] == "ACTIVE":
                    s.update(state="WINDING", why=why)
            svc().squareup(s["pf"], user=USER, client=STRATEGY)

        def release_all():
            for k, s in sides.items():
                if s["state"] != "IDLE" and s["token"] is not None:
                    svc().send(s["pf"], "unsubscribe", payload(k, s["token"]), user=USER, client=STRATEGY)
                    s.update(state="IDLE", token=None)

        def report():
            print(f"   future {FUTURE}  last di {last['di'] if last['di'] is None else format(last['di'], '+.2f')}  at {last['minute']}")
            for band, a in armed.items():
                if a["side"]:
                    print(f"   {band} ARMED {a['side']}: {m.symbol_of.get(a['token'], a['token'])} (picked at {a['px']:g}, "
                          f"future di {a['fut_di']:+.2f}), waits for it to be idle")
            for k, s in sides.items():
                tok = s["token"]
                print(f"   {k:<7} PF {s['pf']}  {s['state']:<8} token {tok or '-'} {m.symbol_of.get(tok, '') if tok else ''}"
                      f"  first fill {s['first_fill'] if s['first_fill'] is not None else '-'}  {s['actpos']}  {s['why']}"
                      + (f"  ival {s['extra']['ival']:g} jval {s['extra']['jval']:g} sval {s['extra']['sval']:g}"
                         if s["state"] != "IDLE" and "ival" in s["extra"] else ""))

        self.bind(positions=positions, leave=leave, release_all=release_all, report=report, label=lambda k: k,
                  headline=lambda: f"{UNDERLYING} di +-{DI_HIGH:g} {DI_SIDE}{', fresh only' if FRESH_LOOK > 0 else ''}, "
                                   f"bands {', '.join(BANDS)}, user {USER}",
                  portfolios=lambda: [{"position": k, "pf": s["pf"], "state": s["state"], "token": s["token"],
                                       "first_fill": s["first_fill"]} for k, s in sides.items()])


algo_start("nifty_di_churning")
