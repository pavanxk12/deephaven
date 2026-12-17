# NIFTY DEPTH-IMBALANCE CHURNING -- the engine's Churning module on ONE option at a time, switched by the candles' `di` column of the nearest
# NIFTY future (the bar's summed 5-level depth imbalance). Every number is in params.ini, section [nifty_churning_jqty].
#
#   ARM, every minute (a new candle of the future):
#       di >= DI_HIGH  -> arm the CE side:  the nearest-expiry CALL whose last price is >= MIN_PREMIUM and closest to it
#       di <= -DI_HIGH -> arm the PE side:  the nearest-expiry PUT  whose last price is >= MIN_PREMIUM and closest to it
#       (with MAX_PREMIUM: the one priced MIN_PREMIUM .. MAX_PREMIUM closest to the band's middle)
#
#   PRICE-BAND SERIES: the same class runs once per band, each from its own params.ini section, with its own two portfolios and
#   its own churn values: [nifty_di_band_100] (100-150), [nifty_di_band_150], [nifty_di_band_200], [nifty_di_band_250] (250-300).
#   This file starts all of them (BANDS at the bottom); algo_stop("nifty_di_band_200") etc. stops one.
#       otherwise      -> nothing (an arm stays)
#     A future di for the OTHER side replaces the arm; the old one is forgotten. A side that is running or winding down is not armed.
#     An arm waits at most ARM_MAX_BARS bars after the arming bar (only while its side still winds down); then forgotten.
#   TRIGGER: right away, once the armed side is IDLE (no option-di gate)
#       -> the other side, if running, is SQUARED UP, and this side is switched on. Only one side churns at a time.
#   Only inside the entry window WINDOW_START..WINDOW_END (IST); at EXIT_AT both sides are squared up and unsubscribed.
#
#   Two portfolios, always the same numbers: one for the PE side, one for the CE side. A side is unsubscribed when it is done, so the
#   next time it starts it can subscribe whatever option the price rule picks then.
#
#   A side's life:
#       IDLE    -> subscribe (T1 = the option) -> Pause -> apply CHURN -> UnPause                       -> ACTIVE
#       ACTIVE  -> first fill on orders_trade: Pause -> apply stoploss = fill - SL_OFFSET -> UnPause     (still ACTIVE; no target price)
#       ACTIVE  -> strategy_events shows one of HIT_MARKERS (sl hit, tgt hit, tgtp hit, slp hit)       -> WINDING
#       ACTIVE  -> actpos=O[0] E[n] X[n] with E >= maxqty/2 - 1, flat or not (once): Pause -> apply jqty1 = JQTY1_AFTER_HALF -> UnPause (still ACTIVE)
#       ACTIVE  -> curpnl >= M2M_TRAIL_AT (once): Pause -> apply maxloss = MAXLOSS_AFTER_TRAIL -> UnPause            (still ACTIVE)
#       ACTIVE  -> strategy_events shows actpos=O[0] E[n] X[n] with n >= maxqty (its whole quantity used) -> WINDING
#       ACTIVE  -> the other side is switched on: squareup -> SQUARING; the squareup ACKed ok             -> WINDING
#       WINDING -> strategy_events shows it flat: actpos=O[0] E[n] X[n] (entries = exits) -> unsubscribe UNSUB_AFTER_S later -> IDLE
#
# Start: running this file starts every band; one band: algo_start("nifty_di_band_250"). Then algo_status / algo_stop("nifty_di_band_250"),
# or nifty_di_250_status() / nifty_di_250_exit_all() / nifty_di_250_stop() (per band). EXIT_AT squares up and unsubscribes both sides.

from algo.strategies import IndiaSelfClosing, strategy


@strategy("nifty_churning_jqty", market="india")
class NiftyDiChurn(IndiaSelfClosing):
    EXPORT = "nifty_di2"

    def build(self):
        import threading
        from datetime import datetime

        import pandas as pd

        from algo import current
        from algo.comms.nats_service import NO_SERVICE
        from algo.core.config import PF_PER_USER

        # =============================== USER INPUT (params.ini [nifty_churning_jqty]) ===============================
        P = self.P
        USER = int(P["USER"])
        STRATEGY = P["STRATEGY"]
        PF_START = int(P["PF_START"])
        UNDERLYING = str(P["UNDERLYING"]).upper()
        DI_HIGH = float(P["DI_HIGH"])                    # di >= DI_HIGH: CE side; di <= -DI_HIGH: PE side
        MIN_PREMIUM = float(P["MIN_PREMIUM"])            # the option: last price >= this, the closest one to it ...
        MAX_PREMIUM = float(P["MAX_PREMIUM"]) if P.get("MAX_PREMIUM") else None   # ... or, with a band, < this and closest to the band's middle
        PREMIUM = f">= {MIN_PREMIUM:g}" if MAX_PREMIUM is None else f"{MIN_PREMIUM:g}-{MAX_PREMIUM:g}"
        ARM_MAX_BARS = int(P["ARM_MAX_BARS"])            # an arm waits at most this many bars after the arming bar, then is forgotten
        SL_OFFSET = float(P["SL_OFFSET"])                # stoploss = first fill - SL_OFFSET   (0 = no stoploss price)
        UNSUB_AFTER_S = float(P["UNSUB_AFTER_S"])        # after the side shows flat (E = X)
        HIT_MARKERS = [str(m).lower() for m in P["HIT_MARKERS"]]
        CHURN = dict(P["CHURN"])                         # the Churning fields: maxqty, max_unhedge, ranges, ival/jval/sval, jqty1/2, maxprofit, maxloss
        ENGINE = dict(P.get("ENGINE", {}))               # gtw (the server code) comes from here unless CHURN has it
        JQTY1_AFTER_HALF = int(P["JQTY1_AFTER_HALF"])    # once actpos shows E >= maxqty/2 - 1: apply jqty1 = this
        M2M_TRAIL_AT = float(P["M2M_TRAIL_AT"])          # the side's curpnl (strategy_events) reaches this ... (0 = no trailing)
        MAXLOSS_AFTER_TRAIL = float(P["MAXLOSS_AFTER_TRAIL"])   # ... then apply maxloss = this (once per run of a side)
        self.use(locals())

        app = current()
        m = app.master
        IST = self.tz
        if DI_HIGH <= 0 or MIN_PREMIUM <= 0:
            raise ValueError("DI_HIGH and MIN_PREMIUM must be above 0")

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
            _, tokens = m.strikes(UNDERLYING, exps[0], ot)
            return exps[0], [int(t) for t in tokens]

        EXPIRY, PE_TOKENS = chain("PE")
        _, CE_TOKENS = chain("CE")
        WANTED = set(PE_TOKENS) | set(CE_TOKENS) | {FUTURE}
        print(f"{STRATEGY}: {UNDERLYING} future {FUTURE}, expiry {pd.Timestamp(EXPIRY):%Y-%m-%d}: {len(PE_TOKENS)} PE / {len(CE_TOKENS)} CE, "
              f"user {USER}, di +-{DI_HIGH:g}, premium {PREMIUM}")

        # ---- state ---------------------------------------------------------------------------------------------------------
        lock = threading.RLock()
        ltp = {}                                          # token -> last 1-minute close (rupees), from the candles
        opt_di = {}                                       # option token -> its latest 1-minute candle di
        opt_min = {}                                      # option token -> the minute (ns) of that candle
        BAR_NS = int(app.shared.get("candle_seconds", 60)) * 1_000_000_000      # one candle bar, in ns
        sides = {s: {"pf": None, "state": "IDLE", "token": None, "first_fill": None, "why": "", "unsub_timer": None, "tgtsl": {}, "bumped": False, "trailed": False,
                     "flat": False, "actpos": "", "rows": 0}       # from its latest strategy_events actpos row; rows = how many seen
                 for s in ("PE", "CE")}
        MAXQTY = int(CHURN["maxqty"])
        last = {"di": None, "minute": None}

        def payload(token, **extra):
            p = {"strategyname": "Churning", "side": "BUY", "PRNT": 1, "openq": 0, "tpr": 0.0, "target": 0.0, "stoploss": 0.0}
            if "gtw" not in CHURN and "SERVERCODE" in ENGINE:
                p["gtw"] = int(ENGINE["SERVERCODE"])
            p.update(CHURN)
            p.update(extra)
            p.update({"T1": int(token), "USERIDENTIFIER": USER, "user_id": USER})
            return p

        PAUSE = {"Action": "Pause", "USERIDENTIFIER": USER, "user_id": USER}
        UNPAUSE = {"Action": "UnPause", "USERIDENTIFIER": USER, "user_id": USER}

        def run_steps(side, label, steps, after_ok=None, after_fail=None):
            """steps: [(name, cmd, payload)] back to back on the side's lane, each only after the previous one was ACKed ok."""
            s = sides[side]
            pf = s["pf"]

            async def job(call):
                r = None
                for name, cmd, body in steps:
                    r = await call(cmd, body)
                    ok = bool(getattr(r, "ok", False))
                    print(f"{STRATEGY}: {side} PF {pf} {name} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                    if not ok:
                        if after_fail:
                            after_fail()
                        return r
                if after_ok:
                    after_ok()
                return r
            return svc().submit(pf, job, user=USER, client=STRATEGY, label=label)

        # ---- choosing the option -------------------------------------------------------------------------------------------
        def pick(side):
            """The option of that side to churn. No MAX_PREMIUM: last price >= MIN_PREMIUM, the closest to it.
            With MAX_PREMIUM (a price band): MIN_PREMIUM <= price < MAX_PREMIUM, the closest to the band's middle.
            None if no price qualifies yet."""
            aim = MIN_PREMIUM if MAX_PREMIUM is None else (MIN_PREMIUM + MAX_PREMIUM) / 2
            best = None
            for t in (PE_TOKENS if side == "PE" else CE_TOKENS):
                px = ltp.get(t)
                if px is None or px < MIN_PREMIUM or (MAX_PREMIUM is not None and px >= MAX_PREMIUM):
                    continue
                if best is None or abs(px - aim) < abs(best[1] - aim):
                    best = (t, px)
            return best

        # ---- switching sides -----------------------------------------------------------------------------------------------
        def activate(side, got):
            s = sides[side]
            token, px = got
            s.update(state="ACTIVE", token=token, first_fill=None, why="", tgtsl={}, bumped=False, trailed=False)
            print(f"{STRATEGY}: {side} side ON -- PF {s['pf']} token {token} ({m.symbol_of.get(token, token)}) at {px:g}")
            body = payload(token)
            run_steps(side, f"{side} on", [("subscribe", "subscribe", body), ("pause", "pause_unpause", PAUSE),
                                           ("apply", "apply", body), ("unpause", "pause_unpause", UNPAUSE)])

        def schedule_unsub(side):
            """WINDING and flat (E = X): unsubscribe UNSUB_AFTER_S from now, once."""
            s = sides[side]
            if s["state"] == "WINDING" and s["unsub_timer"] is None and s["flat"]:
                print(f"{STRATEGY}: {side} side PF {s['pf']} is flat ({s['actpos']}): unsubscribing in {UNSUB_AFTER_S:g}s")
                s["unsub_timer"] = self.later(UNSUB_AFTER_S, unsubscribe, side)

        SQUAREUP_WAIT_S = 30           # after a switch's squareup: no fresh actpos row by then and the last one was flat -> unsubscribe anyway

        def wind_down(side, why, squareup):
            """ACTIVE -> WINDING, unsubscribed once it shows flat (E = X).
            squareup=True (the other side was switched on): ACTIVE -> SQUARING, a squareup is sent, and only once it is ACKed ok -> WINDING.
            Only an actpos row that arrives AFTER the ACK counts; if none comes within SQUAREUP_WAIT_S (the side was already flat, so the
            engine has nothing new to say) and its last row was flat, it is unsubscribed anyway."""
            s = sides[side]
            if s["state"] != "ACTIVE":
                return
            if not squareup:
                s.update(state="WINDING", why=why)
                print(f"{STRATEGY}: {side} side PF {s['pf']} done ({why}); unsubscribe {UNSUB_AFTER_S:g}s after it shows E = X")
                return
            s.update(state="SQUARING", why=why)
            print(f"{STRATEGY}: {side} side PF {s['pf']} squareup ({why})")

            def squared():
                with lock:
                    if s["state"] != "SQUARING":
                        return
                    was_flat, seen = s["flat"], s["rows"]
                    s.update(state="WINDING", flat=False)                  # only a row after the squareup counts
                    print(f"{STRATEGY}: {side} side PF {s['pf']} squared up; unsubscribe {UNSUB_AFTER_S:g}s after it shows E = X")

                def no_news():
                    with lock:
                        if s["state"] == "WINDING" and s["unsub_timer"] is None and s["rows"] == seen and was_flat:
                            s["flat"] = True
                            print(f"{STRATEGY}: {side} side PF {s['pf']}: no new actpos row in {SQUAREUP_WAIT_S}s and it was flat")
                            schedule_unsub(side)
                self.later(SQUAREUP_WAIT_S, no_news)

            def not_squared():
                print(f"{STRATEGY}: {side} side PF {s['pf']} squareup FAILED -- it may still be churning; check it on the console")
            run_steps(side, f"{side} squareup", [("squareup", "squareup", None)], after_ok=squared, after_fail=not_squared)

        def unsubscribe(side):
            s = sides[side]
            with lock:
                if s["state"] != "WINDING" or not self.alive():
                    s["unsub_timer"] = None
                    return
                token = s["token"]

            def done():
                with lock:
                    s.update(state="IDLE", token=None, first_fill=None, unsub_timer=None, why="", flat=False, actpos="")
                print(f"{STRATEGY}: {side} side PF {s['pf']} unsubscribed -- IDLE")

            def failed():
                with lock:
                    s["unsub_timer"] = None                       # tried again on its next flat row
                print(f"{STRATEGY}: {side} side PF {s['pf']} unsubscribe FAILED -- tried again on its next E = X row")
            run_steps(side, f"{side} unsub", [("unsubscribe", "unsubscribe", payload(token))], after_ok=done, after_fail=failed)

        # ARM and TRIGGER:
        #   the future's di ARMS a side: the option is picked then (see pick: >= MIN_PREMIUM, or inside the band) and remembered.
        #   it TRIGGERS right away once this side is IDLE (no option-di gate): only then is the other side
        #   squared up and this side switched on. A future di for the OTHER side replaces the arm (the old one is forgotten).
        armed = {"side": None, "token": None, "px": None, "since": None, "fut_di": None}

        def disarm(why=""):
            if armed["side"] is not None and why:
                print(f"{STRATEGY}: {armed['side']} arm on {m.symbol_of.get(armed['token'], armed['token'])} dropped ({why})")
            armed.update(side=None, token=None, px=None, since=None, fut_di=None)

        def may_trade():
            return self.in_window() and self.may_enter() and self.sending

        def on_signal(di, minute):
            """The future's di: arm (or re-arm) a side."""
            want = "CE" if di >= DI_HIGH else "PE" if di <= -DI_HIGH else None
            if want is None or not may_trade():
                return
            with lock:
                if armed["side"] == want:
                    return                                       # already armed for this side: keep its option
                if armed["side"] is not None:
                    disarm(f"future di {di:+.2f} now says {want}")
                if sides[want]["state"] != "IDLE":
                    return                                       # this side is running or winding down: nothing to arm
                got = pick(want)
                if got is None:
                    print(f"{STRATEGY}: {want} side: future di {di:+.2f} but no option at {PREMIUM} has a price yet")
                    return
                armed.update(side=want, token=got[0], px=got[1], since=minute, fut_di=di)
                print(f"{STRATEGY}: {want} ARMED by future di {di:+.2f} -- {m.symbol_of.get(got[0], got[0])} at {got[1]:g}; "
                      f"triggers once {want} is idle")

        def check_trigger():
            """The armed option's own di: trigger (square up the other side, switch this side on)."""
            if armed["side"] is None or not may_trade():
                return
            with lock:
                side, token = armed["side"], armed["token"]
                if side is None:
                    return
                odi = opt_di.get(token)                          # shown only: the option's di no longer gates the trigger
                if sides[side]["state"] != "IDLE":
                    return                                       # still winding down from before: stays armed
                other = "CE" if side == "PE" else "PE"
                px = ltp.get(token, armed["px"])
                print(f"{STRATEGY}: {side} TRIGGERED -- {m.symbol_of.get(token, token)} di {'-' if odi is None else format(odi, '+.2f')} (armed by future di {armed['fut_di']:+.2f})")
                disarm()
                if sides[other]["state"] == "ACTIVE":
                    wind_down(other, f"{side} triggered", squareup=True)
                activate(side, (token, px))

        # ---- the candles: prices of the chain, and di of the future once a minute ---------------------------------------
        def on_candle(update, is_replay):
            ch = update.added(["token", "Close", "Minute", "di"])
            if ch is None:
                return
            di = fut_min = None
            for tok, close, minute, d in zip(ch["token"], ch["Close"], ch["Minute"], ch["di"]):
                tok = int(tok)
                if tok not in WANTED:
                    continue
                if close is not None and close > 0:
                    ltp[tok] = float(close)
                if d is not None and tok != FUTURE:
                    opt_di[tok] = float(d)                       # each option's latest candle di ...
                    opt_min[tok] = pd.Timestamp(minute).value    # ... and the minute it is of
                if tok == FUTURE and d is not None:
                    di, fut_min, last["minute"] = float(d), pd.Timestamp(minute).value, minute
            if di is not None:
                last["di"] = di
                with lock:                                       # a future bar past the arm's last bar: the arm is forgotten
                    if armed["side"] is not None and fut_min > armed["since"] + ARM_MAX_BARS * BAR_NS:
                        disarm(f"its side was not idle within {ARM_MAX_BARS} bars")
                on_signal(di, fut_min)                           # arm first ...
            check_trigger()                                      # ... then the armed option's di (this batch may carry its candle)

        # ---- strategy_events: the hits and E = X --------------------------------------------------------------------------
        def side_of_wire(wire_pf):
            pf = int(wire_pf) - USER * PF_PER_USER
            for side, s in sides.items():
                if s["pf"] == pf:
                    return side
            return None

        HALF = MAXQTY // 2 - 1                           # E = X = maxqty/2 - 1 (3 of 8) switches jqty1

        def bump_jqty1(side):
            """E >= maxqty/2 - 1 (entries only, flat or not): Pause -> apply jqty1 = JQTY1_AFTER_HALF -> UnPause, once per side's run.
            The apply keeps the target / stoploss already set from the first fill."""
            s = sides[side]
            s["bumped"] = True
            extra = dict(s["tgtsl"], jqty1=JQTY1_AFTER_HALF)
            s["tgtsl"] = extra
            print(f"{STRATEGY}: {side} PF {s['pf']} at {s['actpos']} (maxqty/2 - 1 of {MAXQTY}): jqty1 -> {JQTY1_AFTER_HALF}")
            run_steps(side, f"{side} jqty1", [("pause", "pause_unpause", PAUSE),
                                              (f"apply jqty1={JQTY1_AFTER_HALF}", "apply", payload(s["token"], **extra)),
                                              ("unpause", "pause_unpause", UNPAUSE)])

        def trail_maxloss(side, pnl):
            """The side's curpnl reached M2M_TRAIL_AT: Pause -> apply maxloss = MAXLOSS_AFTER_TRAIL -> UnPause, once per side's run.
            The apply keeps the target / stoploss / jqty1 already set."""
            s = sides[side]
            s["trailed"] = True
            extra = dict(s["tgtsl"], maxloss=MAXLOSS_AFTER_TRAIL)
            s["tgtsl"] = extra
            print(f"{STRATEGY}: {side} PF {s['pf']} curpnl {pnl:g} >= {M2M_TRAIL_AT:g}: maxloss -> {MAXLOSS_AFTER_TRAIL:g}")
            run_steps(side, f"{side} trail", [("pause", "pause_unpause", PAUSE),
                                              (f"apply maxloss={MAXLOSS_AFTER_TRAIL:g}", "apply", payload(s["token"], **extra)),
                                              ("unpause", "pause_unpause", UNPAUSE)])

        import re
        ACTPOS = re.compile(r"actpos=O\[(-?\d+)\]\s*E\[(\d+)\]\s*X\[(\d+)\]", re.I)
        CURPNL = re.compile(r"curpnl=(-?\d+(?:\.\d+)?)", re.I)

        def curpnl(text):
            """curpnl=325 -> 325.0 (the engine's M2M of the portfolio, rupees), or None when the row has none."""
            g = CURPNL.search(text)
            return float(g.group(1)) if g else None

        def actpos(text):
            """actpos=O[0] E[6] X[6] -> (open, entries, exits), or None when the row has no actpos."""
            g = ACTPOS.search(text)
            return (int(g.group(1)), int(g.group(2)), int(g.group(3))) if g else None

        def on_event(update, is_replay):
            for kind in ("added", "modified"):
                ch = getattr(update, kind)(["PF", "Payload"])
                if not ch:
                    continue
                for wire_pf, text in zip(ch["PF"], ch["Payload"]):
                    if wire_pf is None or not text:
                        continue
                    side = side_of_wire(wire_pf)
                    if side is None:
                        continue
                    text = str(text)
                    low = text.lower()
                    pos = actpos(text)
                    with lock:
                        s = sides[side]
                        if s["state"] == "IDLE":
                            continue
                        if pos is not None:
                            o, e, x = pos
                            s["flat"], s["actpos"] = (o == 0 and e == x), f"O[{o}] E[{e}] X[{x}]"
                            s["rows"] += 1
                        if s["state"] == "ACTIVE":
                            hit = next((h for h in HIT_MARKERS if h in low), None)
                            if hit:
                                wind_down(side, hit, squareup=False)
                            elif pos is not None and s["flat"] and pos[1] >= MAXQTY:
                                wind_down(side, f"E = X = maxqty {MAXQTY}", squareup=False)
                            elif pos is not None and pos[1] >= HALF and not s["bumped"]:          # E reached it, flat or not
                                bump_jqty1(side)
                            pnl = curpnl(text)
                            if s["state"] == "ACTIVE" and pnl is not None and M2M_TRAIL_AT > 0 and pnl >= M2M_TRAIL_AT and not s["trailed"]:
                                trail_maxloss(side, pnl)
                        schedule_unsub(side)                       # WINDING and flat -> unsubscribe in UNSUB_AFTER_S

        # ---- orders_trade: the first fill sets the target and the stoploss ----------------------------------------------------
        def on_trade(update, is_replay):
            ch = update.added(["PF", "token", "buy_sell", "fill_quantity", "fill_price"])
            if not ch:
                return
            for wire_pf, tok, bs, qty, price in zip(ch["PF"], ch["token"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"]):
                if wire_pf is None or not qty or qty <= 0 or not price or bs != 1:      # the entry is a BUY (side "BUY")
                    continue
                side = side_of_wire(wire_pf)
                if side is None:
                    continue
                with lock:
                    s = sides[side]
                    if s["state"] != "ACTIVE" or s["first_fill"] is not None or int(tok) != s["token"]:
                        continue
                    div = m.divisor_of.get(int(tok)) or app.market.price_div
                    fill = round(float(price) / div, 2)
                    s["first_fill"] = fill
                    sl = round(fill - SL_OFFSET, 2) if SL_OFFSET > 0 else 0.0       # 0 = no stoploss price
                    s["tgtsl"] = dict(s["tgtsl"], stoploss=sl)                      # keeps a jqty1 / maxloss already changed; no target price
                    print(f"{STRATEGY}: {side} PF {s['pf']} first fill {fill:g} -> stoploss {sl:g}")
                    run_steps(side, f"{side} sl", [("pause", "pause_unpause", PAUSE),
                                                       ("apply sl", "apply", payload(s["token"], **s["tgtsl"])),
                                                       ("unpause", "pause_unpause", UNPAUSE)])

        # ---- start ------------------------------------------------------------------------------------------------------
        nats_connect(user=USER, client=STRATEGY)
        registry_connect()
        algo_start(USER, STRATEGY, pf_start=PF_START)
        pf_track(STRATEGY, [FUTURE], slots=2)
        nats_send(True, client=STRATEGY)                           # pf_assign gives no number while sending is off
        for k, side in enumerate(("PE", "CE")):                   # two fixed portfolios, found again after a restart
            a = pf_assign(STRATEGY, FUTURE, FUTURE, name=f"{UNDERLYING} di churn {side}", slot=k)
            if not a:
                raise RuntimeError(f"{STRATEGY}: no portfolio for the {side} side (is sending on?)")
            sides[side]["pf"] = int(a["pf"])
        print(f"{STRATEGY}: PE side PF {sides['PE']['pf']}, CE side PF {sides['CE']['pf']}")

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
            return {side: s for side, s in sides.items() if s["state"] != "IDLE"}

        def leave(side, why):
            s = sides[side]
            print(f"{STRATEGY}: {side} PF {s['pf']}: squareup ({why})")
            with lock:
                if s["state"] == "ACTIVE":
                    s.update(state="WINDING", why=why)
            svc().squareup(s["pf"], user=USER, client=STRATEGY)

        def release_all():
            for side, s in sides.items():
                if s["state"] != "IDLE" and s["token"] is not None:
                    svc().send(s["pf"], "unsubscribe", payload(s["token"]), user=USER, client=STRATEGY)
                    s.update(state="IDLE", token=None)

        def report():
            print(f"   future {FUTURE}  last di {last['di'] if last['di'] is None else format(last['di'], '+.2f')}  at {last['minute']}")
            if armed["side"]:
                t = armed["token"]
                odi = opt_di.get(t)
                print(f"   ARMED {armed['side']}: {m.symbol_of.get(t, t)} (picked at {armed['px']:g}, future di {armed['fut_di']:+.2f}), "
                      f"its di now {'-' if odi is None else format(odi, '+.2f')}, waits for {armed['side']} to be idle")
            else:
                print("   not armed")
            for side, s in sides.items():
                tok = s["token"]
                print(f"   {side}  PF {s['pf']}  {s['state']:<7}  token {tok or '-'} {m.symbol_of.get(tok, '') if tok else ''}"
                      f"  first fill {s['first_fill'] if s['first_fill'] is not None else '-'}  {s['why']}")

        self.bind(positions=positions, leave=leave, release_all=release_all, report=report, label=lambda side: f"{side} side",
                  headline=lambda: f"{UNDERLYING} di +-{DI_HIGH:g}, premium {PREMIUM}, user {USER}",
                  portfolios=lambda: [{"position": f"{side} side", "pf": s["pf"], "state": s["state"], "token": s["token"],
                                       "first_fill": s["first_fill"]} for side, s in sides.items()])



# ---- the price-band series: one copy of the class per band, each reading [nifty_di_band_<low>] --------------------------------------
BANDS = (100, 150, 200, 250)
for _lo in BANDS:
    strategy(f"nifty_di_band_{_lo}", market="india")(
        type(f"NiftyDiBand{_lo}", (NiftyDiChurn,), {"EXPORT": f"nifty_di_{_lo}"}))     # nifty_di_100_status() ...
for _lo in BANDS:
    algo_start(f"nifty_di_band_{_lo}")
