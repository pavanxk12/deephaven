# NIFTY DEPTH-IMBALANCE CHURNING, PRICE-BAND SERIES -- ONE strategy that runs the engine's Churning module in every option price band
# (BANDS) at once, switched by the candles' `di` column of the nearest NIFTY future (the bar's summed 5-level depth imbalance).
# Every number is in params.ini, section [nifty_di_churning].
#
#   BANDS: each band (e.g. "250": premium 250..300) has its own CE side and PE side (two portfolios) and its own churn values
#   (ival / jval / sval / maxqty / ...). All bands follow the same signal; each band churns ONE option at a time.
#
#   ARM, every minute (a new candle of the future), in every band:
#       di >= DI_HIGH  -> arm the band's CE side: the nearest-expiry CALL priced MIN_PREMIUM .. MAX_PREMIUM closest to the band's middle
#       di <= -DI_HIGH -> arm the band's PE side: the same for the PUT
#       otherwise      -> nothing (an arm stays)
#     A future di for the OTHER side replaces the arm. A side that is running or winding down is not armed.
#     An arm waits at most ARM_MAX_BARS bars after the arming bar (only while its side still winds down); then forgotten.
#   TRIGGER: right away, once the armed side is IDLE -> the band's other side, if running, is SQUARED UP, and this side is switched on.
#   Only inside the entry window WINDOW_START..WINDOW_END (IST); at EXIT_AT every side is squared up and unsubscribed.
#
#   A side's life:
#       IDLE    -> subscribe (T1 = the option) -> Pause -> apply CHURN -> UnPause                       -> ACTIVE
#       ACTIVE  -> first fill on orders_trade: Pause -> apply stoploss = fill - SL_OFFSET -> UnPause     (still ACTIVE; no target price)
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
        DI_HIGH = float(P["DI_HIGH"])                    # di >= DI_HIGH: CE side; di <= -DI_HIGH: PE side (every band)
        ARM_MAX_BARS = int(P["ARM_MAX_BARS"])            # an arm waits at most this many bars after the arming bar, then is forgotten
        UNSUB_AFTER_S = float(P["UNSUB_AFTER_S"])        # after the side shows flat (E = X)
        HIT_MARKERS = [str(x).lower() for x in P["HIT_MARKERS"]]
        CHURN_COMMON = dict(P["CHURN_COMMON"])           # Churning fields every band shares (gtw, ranges, jqty2, maxprofit, maxloss)
        ENGINE = dict(P.get("ENGINE", {}))               # gtw (the server code) comes from here unless CHURN_COMMON has it
        MAXLOSS_AFTER_TRAIL = float(P["MAXLOSS_AFTER_TRAIL"])
        BANDS = {}                                       # "250" -> its settings; see params.ini BANDS
        for name, b in dict(P["BANDS"]).items():
            churn = dict(CHURN_COMMON, **dict(b["CHURN"]))
            BANDS[str(name)] = dict(lo=float(b["MIN_PREMIUM"]), hi=float(b["MAX_PREMIUM"]), sl=float(b["SL_OFFSET"]),
                                    jqty_after=int(b["JQTY1_AFTER_HALF"]), trail_at=float(b.get("M2M_TRAIL_AT", 0)),
                                    churn=churn, maxqty=int(churn["maxqty"]), half=int(churn["maxqty"]) // 2 - 1)
        self.use(locals())

        app = current()
        m = app.master
        IST = self.tz
        if DI_HIGH <= 0 or not BANDS:
            raise ValueError("DI_HIGH must be above 0 and BANDS must name at least one band")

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
              f"user {USER}, di +-{DI_HIGH:g}, bands " + ", ".join(f"{b['lo']:g}-{b['hi']:g}" for b in BANDS.values()))

        # ---- state: one entry per (band, side), keyed "250 CE" -----------------------------------------------------------------
        lock = threading.RLock()
        ltp = {}                                          # token -> last 1-minute close (rupees), from the candles
        BAR_NS = int(app.shared.get("candle_seconds", 60)) * 1_000_000_000      # one candle bar, in ns
        KEYS = [f"{band} {side}" for band in BANDS for side in ("PE", "CE")]
        sides = {k: {"band": k.split()[0], "side": k.split()[1], "pf": None, "state": "IDLE", "token": None, "first_fill": None,
                     "why": "", "unsub_timer": None, "extra": {}, "bumped": False, "trailed": False,
                     "flat": False, "actpos": "", "rows": 0}       # flat / actpos / rows: from its latest strategy_events actpos row
                 for k in KEYS}
        armed = {band: {"side": None, "token": None, "px": None, "since": None, "fut_di": None} for band in BANDS}
        last = {"di": None, "minute": None}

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
        def pick(band, side):
            """The band's option of that side: priced lo <= px < hi, the closest to the band's middle. None if none qualifies yet."""
            B = BANDS[band]
            aim = (B["lo"] + B["hi"]) / 2
            best = None
            for t in (PE_TOKENS if side == "PE" else CE_TOKENS):
                px = ltp.get(t)
                if px is None or px < B["lo"] or px >= B["hi"]:
                    continue
                if best is None or abs(px - aim) < abs(best[1] - aim):
                    best = (t, px)
            return best

        # ---- switching sides -----------------------------------------------------------------------------------------------
        def activate(k, token, px):
            s = sides[k]
            s.update(state="ACTIVE", token=token, first_fill=None, why="", extra={}, bumped=False, trailed=False)
            print(f"{STRATEGY}: {k} ON -- PF {s['pf']} token {token} ({m.symbol_of.get(token, token)}) at {px:g}")
            body = payload(k, token)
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

        def on_signal(di, minute):
            """The future's di: arm (or re-arm) the wanted side in every band."""
            want = "CE" if di >= DI_HIGH else "PE" if di <= -DI_HIGH else None
            if want is None or not may_trade():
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
                        print(f"{STRATEGY}: {band} {want}: future di {di:+.2f} but no option priced {B['lo']:g}-{B['hi']:g} yet")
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
                if tok == FUTURE and d is not None:
                    di, fut_min, last["minute"] = float(d), pd.Timestamp(minute).value, minute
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
                    off = BANDS[s["band"]]["sl"]
                    sl = round(fill - off, 2) if off > 0 else 0.0               # 0 = no stoploss price
                    print(f"{STRATEGY}: {k} PF {s['pf']} first fill {fill:g} -> stoploss {sl:g}")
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
                      f"  first fill {s['first_fill'] if s['first_fill'] is not None else '-'}  {s['actpos']}  {s['why']}")

        self.bind(positions=positions, leave=leave, release_all=release_all, report=report, label=lambda k: k,
                  headline=lambda: f"{UNDERLYING} di +-{DI_HIGH:g}, bands {', '.join(BANDS)}, user {USER}",
                  portfolios=lambda: [{"position": k, "pf": s["pf"], "state": s["state"], "token": s["token"],
                                       "first_fill": s["first_fill"]} for k, s in sides.items()])


algo_start("nifty_di_churning")
