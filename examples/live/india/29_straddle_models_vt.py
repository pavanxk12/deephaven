# INDIA STRADDLE MODELS WITH A VT PAUSE -- 28 (nifty_straddle), plus: every model's portfolio is PAUSED on the engine while NIFTY's
# VT is high, and UNPAUSED once it has come back down. Every number is in params.ini, section [nifty_straddle_vt].
#
#   At start, for each model in MODELS (its own portfolio):
#       1. subscribe   {QTY, MODEL, ALGOID, ACCOUNT, M2MLIMIT, EXPIRYDATE, SERVERCODE, TIMEOFFSET, FUTURETOKEN, TURNOVERLIMIT,
#                       strategyname/module "STRADDLE"}
#       2. Pause
#       3. apply       {EXPIRYDATE, QTY, M2MLIMIT, TURNOVERLIMIT}
#       4. UnPause
#      run back to back on that portfolio's lane, each step only after the previous one was ACKed ok.
#   At EXIT_AT (15:20 IST): Pause + squareup every portfolio, then unsubscribe it UNSUB_AFTER_S later (the engine closes first).
#
#   VT PAUSE: a listener on `straddle_series` (one row a minute per series) reads the VT of each new NIFTY row of EXPIRYDATE.
#     If the table is not there yet at start, it is looked for every CHECK_EVERY_S until it is, then followed (also across a restart).
#     VT > VT_PAUSE_AT (0.98)    -> Pause to every model's portfolio (once, when it crosses)
#     VT < VT_UNPAUSE_AT (0.97)  -> UnPause to every model's portfolio (only after a VT pause; between the two nothing changes)
#     VT missing (NaN: before the VT starts in the morning, after its cutoff on expiry day) or no straddle_series: nothing changes.
#     The VT columns are there only when the series runs with VT:  vt_refresh()  then  straddle_start(0, vt=True).
#   The M2M stepped trail, the squareup and the unsubscribe are exactly 28's.
#
#   EXPIRYDATE   NIFTY's nearest option expiry from the master (today or later), as YYYYMMDD.
#   FUTURETOKEN  NIFTY's nearest future (not expired) from the master.
#
# Start: algo_start("nifty_straddle_vt"). Then algo_status / algo_exit (squareup ONLY: the portfolios stay subscribed) /
# algo_stop("nifty_straddle_vt") (Pause + squareup, then unsubscribe UNSUB_AFTER_S later, then stop),
# or nifty_straddle_vt_status() / nifty_straddle_vt_exit_all() / nifty_straddle_vt_stop().
# algo_pause("nifty_straddle_vt") pauses every model's portfolio by hand, algo_resume("nifty_straddle_vt") lets go of that hand pause.
# A portfolio is unpaused only when NEITHER holds it (no hand pause, and VT not in its pause): a resume while VT is high keeps it paused,
# and VT falling below 0.97 does not undo a hand pause. While paused, a trail step still moves the M2MLIMIT (Pause -> apply) but does not
# UnPause.

from algo.strategies import IndiaSelfClosing, strategy


@strategy("nifty_straddle_vt", market="india")
class StraddleModelsVt(IndiaSelfClosing):
    EXPORT = "nifty_straddle_vt"

    # The engine's STRADDLE module trades by itself, so the base pause (a "no new entries" flag) would change nothing here:
    # algo_pause / algo_resume also send Pause / UnPause to every model's portfolio (together with the VT pause, see above).
    def pause(self) -> None:
        super().pause()
        fn = getattr(self, "_engine_pause", None)
        if fn is not None:
            fn(True)

    def resume(self) -> None:
        super().resume()
        fn = getattr(self, "_engine_pause", None)
        if fn is not None:
            fn(False)

    def build(self):
        import math
        import threading
        import time
        from datetime import datetime, timedelta, time as dtime
        from zoneinfo import ZoneInfo

        import pandas as pd

        from algo import current
        from algo.comms.nats_service import NO_SERVICE

        from algo.strategies import ptime as _ptime

        # =============================== USER INPUT (params.ini [nifty_straddle_vt]) ===============================
        P = self.P
        USER = int(P["USER"])
        STRATEGY = P["STRATEGY"]
        UNDERLYING = str(P["UNDERLYING"]).upper()
        MODELS = {str(k): dict(v) for k, v in P["MODELS"].items()}          # {"1": dict(QTY=2), "3": dict(QTY=2)}
        M2MLIMIT = P["M2MLIMIT"]
        TURNOVERLIMIT = P["TURNOVERLIMIT"]
        TIMEOFFSET = P["TIMEOFFSET"]
        ENGINE = dict(P["ENGINE"])                                          # ALGOID, ACCOUNT, SERVERCODE
        EXIT_AT = _ptime(P, "EXIT_AT")
        UNSUB_AFTER_S = float(P["UNSUB_AFTER_S"])
        M2M_TRIGGER = P.get("M2M_TRIGGER")                                  # rupees: the FIRST trigger; None = never trail
        M2M_STEP = P.get("M2M_STEP")                                        # each trigger hit moves BOTH the limit and the next trigger up by this
        CHECK_EVERY_S = float(P.get("CHECK_EVERY_S", 5))
        FEED_TABLE = P.get("FEED_TABLE", "fo_market_data")
        VT_PAUSE_AT = P.get("VT_PAUSE_AT", 0.98)                            # VT above this -> Pause; None = no VT pause (then this is 28)
        VT_UNPAUSE_AT = P.get("VT_UNPAUSE_AT", 0.97)                        # VT below this -> UnPause (after a VT pause)
        STRADDLE_TABLE = P.get("STRADDLE_TABLE", "straddle_series")
        IST = ZoneInfo("Asia/Kolkata")
        self.use(locals())
        if (M2M_TRIGGER is None) != (M2M_STEP is None) or (M2M_STEP is not None and M2M_STEP <= 0):
            raise ValueError("M2M_TRIGGER and M2M_STEP go together (both set, M2M_STEP above 0), or both None")
        if VT_PAUSE_AT is not None and not (VT_UNPAUSE_AT is not None and 0 < float(VT_UNPAUSE_AT) < float(VT_PAUSE_AT)):
            raise ValueError("VT_UNPAUSE_AT must be above 0 and below VT_PAUSE_AT (0.97 and 0.98), or VT_PAUSE_AT None (no VT pause)")

        def limit_at(k):                                                    # after k steps: the M2MLIMIT, and the M2M that moves it again
            return M2MLIMIT + k * M2M_STEP

        def trigger_at(k):
            return M2M_TRIGGER + k * M2M_STEP

        from contextlib import nullcontext
        from algo.core.config import PF_PER_USER                            # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf
        # The checker thread has no Deephaven context of its own and reads tables, so it borrows one. A context whose query scope is
        # Deephaven's empty default ("poisoned") fails every where() with ExecutionContextRegistrationException -- that is what a
        # stop / start showed. So a context is only used after checking it has a real query scope: the one this start runs in, else the
        # session's (saved by connect() at every paste); the thread checks again at every read and says once which one it fell back to.
        def ctx_ok(c):
            try:
                return "Poisoned" not in str(c.j_exec_ctx.getQueryScope().getClass().getName())
            except Exception:
                return False

        def pick_ctx(*first):
            try:
                from deephaven.execution_context import get_exec_ctx
            except Exception:
                return first[0] if first else nullcontext()                 # no Deephaven (tests)
            try:
                here = get_exec_ctx()
            except Exception:
                here = None
            for c in (*first, here, getattr(current(), "ctx", None)):
                if c is not None and ctx_ok(c):
                    return c
            return None

        exec_ctx = pick_ctx()
        if exec_ctx is None:
            print(f"{STRATEGY}: WARNING no Deephaven context with a query scope at start -- the checks will look for one at every read")

        def read_ctx():
            ctx = pick_ctx(exec_ctx) if exec_ctx is not None else pick_ctx()
            if ctx is None:
                raise RuntimeError("no Deephaven context with a query scope (neither the start's nor the session's)")
            if ctx is not exec_ctx and not state.get("ctx_said"):
                state["ctx_said"] = True
                print(f"{STRATEGY}: the context saved at start has no query scope -- using the session's from now on")
            return ctx

        if not MODELS or any(int(m.get("QTY", 0)) < 1 for m in MODELS.values()):
            raise ValueError("MODELS needs at least one model, each with QTY of 1 or more")

        def svc():
            return current().get("nats") or NO_SERVICE

        # ---- expiry and future from the master ---------------------------------------------------------------------------
        def from_master():
            m = current().master
            today = pd.Timestamp(datetime.now(IST).date())
            exps = [pd.Timestamp(e) for e in m.expiries(UNDERLYING, "CE")]
            exps = sorted(e for e in exps if e.normalize() >= today)
            if not exps:
                raise RuntimeError(f"{UNDERLYING}: no option expiry today or later in the master")
            fut = m.nearest_future(UNDERLYING, today)
            if fut is None:
                raise RuntimeError(f"{UNDERLYING}: no future in the master")
            return int(exps[0].strftime("%Y%m%d")), int(fut)

        EXPIRYDATE, FUTURETOKEN = from_master()
        EXPIRY_TEXT = f"{EXPIRYDATE // 10000:04d}-{EXPIRYDATE // 100 % 100:02d}-{EXPIRYDATE % 100:02d}"   # straddle_series' Expiry
        print(f"{STRATEGY}: {UNDERLYING} expiry {EXPIRYDATE}, future token {FUTURETOKEN}, user {USER}, models {list(MODELS)}")

        state = {"pfs": {}, "steps": {}, "exited": False, "timer": None,   # model -> pf ; pf -> list of step results
                 "m2m": {}, "level": {}, "stop": threading.Event(),       # pf -> last M2M ; pf -> steps taken (0 = still on M2MLIMIT)
                 "paused": False,                                         # algo_pause: held paused by hand
                 "vt_paused": False,                                      # held paused by VT (above VT_PAUSE_AT, not yet below VT_UNPAUSE_AT)
                 "vt": None, "vt_time": None, "vt_said": None,            # the last VT seen, its row's Time; the last VT problem said
                 "vt_watch": None,                                        # the listener on straddle_series, once attached
                 "squared": False}                                        # algo_exit sent squareup (the portfolios stay subscribed)

        def held():
            """Paused for any reason: by hand or by VT. A portfolio is unpaused only when this is False."""
            return state["paused"] or state["vt_paused"]

        def sub_payload(model, qty):
            return {"QTY": int(qty), "MODEL": str(model), "ALGOID": str(ENGINE["ALGOID"]), "ACCOUNT": str(ENGINE.get("ACCOUNT", "")),
                    "M2MLIMIT": M2MLIMIT, "EXPIRYDATE": EXPIRYDATE, "SERVERCODE": int(ENGINE["SERVERCODE"]), "TIMEOFFSET": TIMEOFFSET,
                    "FUTURETOKEN": FUTURETOKEN, "TURNOVERLIMIT": TURNOVERLIMIT, "strategyname": "STRADDLE", "module": "STRADDLE",
                    "USERIDENTIFIER": USER, "user_id": USER}

        def apply_payload(qty, m2mlimit=None):
            return {"EXPIRYDATE": EXPIRYDATE, "QTY": int(qty), "M2MLIMIT": M2MLIMIT if m2mlimit is None else m2mlimit,
                    "TURNOVERLIMIT": TURNOVERLIMIT, "USERIDENTIFIER": USER, "user_id": USER}

        PAUSE = {"Action": "Pause", "USERIDENTIFIER": USER, "user_id": USER}
        UNPAUSE = {"Action": "UnPause", "USERIDENTIFIER": USER, "user_id": USER}

        def activate(model, pf, qty, trail_limit=None):
            """subscribe -> Pause -> apply -> UnPause on one portfolio's lane; stops at the first step that is not ok.
            trail_limit given: Pause -> apply (M2MLIMIT = trail_limit) -> UnPause, no subscribe. While held paused (by hand or by VT)
            the UnPause is left out -- of the start's sequence too: the portfolio stays paused until nothing holds it."""
            steps = state["steps"].setdefault(pf, [])
            trail = trail_limit is not None
            seq = ((("subscribe", "subscribe", sub_payload(model, qty)),) if not trail else ()) + (
                   ("pause", "pause_unpause", PAUSE),
                   (f"apply {trail_limit}" if trail else "apply", "apply", apply_payload(qty, trail_limit)),
                   ("unpause", "pause_unpause", UNPAUSE))

            async def job(call):
                r = None
                for name, cmd, payload in seq:
                    if name == "unpause" and held():                        # looked at when the step runs, not when it was queued
                        why = " and ".join(w for w, on in (("algo_pause", state["paused"]), ("VT", state["vt_paused"])) if on)
                        print(f"{STRATEGY}: model {model} PF {pf} stays paused ({why}) -- no unpause")
                        continue
                    r = await call(cmd, payload)
                    ok = bool(getattr(r, "ok", False))
                    steps.append((name, ok))
                    print(f"{STRATEGY}: model {model} PF {pf} {name} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                    if not ok:
                        return r
                return r
            return svc().submit(pf, job, user=USER, client=STRATEGY, label=f"model{model}")

        def send_all(on, why):
            """Pause (on=True) / UnPause every model's portfolio on the engine, each on its own lane (after any step already queued)."""
            what, payload = ("pause", PAUSE) if on else ("unpause", UNPAUSE)
            if state["exited"] or not state["pfs"]:
                print(f"{STRATEGY}: no portfolio to {what} (exited or none switched on)")
                return
            for model, pf in state["pfs"].items():
                print(f"{STRATEGY}: model {model} PF {pf}: {what} ({why})")

                async def job(call, m=model, p=pf):
                    r = await call("pause_unpause", payload)
                    ok = bool(getattr(r, "ok", False))
                    state["steps"].setdefault(p, []).append((what, ok))
                    print(f"{STRATEGY}: model {m} PF {p} {what} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                    return r
                svc().submit(pf, job, user=USER, client=STRATEGY, label=f"model{model}")

        hold_lock = threading.Lock()

        def set_hold(key, on, why):
            """Hand pause (key "paused") or VT pause (key "vt_paused") on / off. The engine is told only when the overall state changes:
            the first reason to pause sends Pause, the last one let go sends UnPause."""
            with hold_lock:
                before = held()
                state[key] = on
                after = held()
            if before != after:
                send_all(after, why)
            elif on:
                print(f"{STRATEGY}: {why} -- already paused, nothing sent")
            else:
                print(f"{STRATEGY}: {why} -- still paused by {'VT' if state['vt_paused'] else 'algo_pause'}, nothing sent")

        def engine_pause(on):
            """algo_pause (on=True) / algo_resume (on=False)."""
            set_hold("paused", on, "algo_pause" if on else "algo_resume")

        self._engine_pause = engine_pause

        # ---- start ------------------------------------------------------------------------------------------------------
        nats_connect(user=USER, client=STRATEGY)
        registry_connect()
        algo_start(USER, STRATEGY)
        pf_track(STRATEGY, [FUTURETOKEN], slots=len(MODELS))
        nats_send(True, client=STRATEGY)

        now = datetime.now(IST)
        if now.time() >= EXIT_AT:
            print(f"{STRATEGY}: it is already past {EXIT_AT:%H:%M} IST -- nothing is switched on today")
        else:
            for k, (model, cfg) in enumerate(MODELS.items()):
                a = pf_assign(STRATEGY, FUTURETOKEN, FUTURETOKEN, name=f"{UNDERLYING} STRADDLE VT model {model}", slot=k)
                if not a:
                    print(f"{STRATEGY}: no portfolio for model {model} -- it is not switched on")
                    continue
                state["pfs"][model] = a["pf"]
                print(f"{STRATEGY}: model {model} -> PF {a['pf']}, QTY {cfg['QTY']}")
                activate(model, a["pf"], cfg["QTY"])

        # ---- exit -------------------------------------------------------------------------------------------------------
        def squareup_all():
            """algo_exit / the console's square-up-all / nifty_straddle_vt_exit_all(): squareup to every model's portfolio, NOTHING else.
            The portfolios stay subscribed and the strategy stays active (pause / resume, the VT pause and the trail still reach them);
            only algo_stop / EXIT_AT unsubscribes. Returns [(model, pf, "squareup", future)]."""
            if state["exited"] or not state["pfs"]:
                print(f"{STRATEGY}: no portfolio to square up (stopped or none switched on)")
                return []
            state["squared"] = True
            futs = []
            for model, pf in state["pfs"].items():
                print(f"{STRATEGY}: model {model} PF {pf}: squareup (stays subscribed)")
                futs.append((model, pf, "squareup", svc().squareup(pf, user=USER, client=STRATEGY)))
            return futs

        def nifty_straddle_vt_exit():
            """Square up every model's portfolio now; no unsubscribe (algo_stop / EXIT_AT do that)."""
            for model, pf, what, f in squareup_all():
                f.add_done_callback(lambda f, m=model, p=pf: print(f"{STRATEGY}: model {m} PF {p} squareup "
                                                                    f"{'ok' if getattr(f.result(), 'ok', False) else 'FAILED'}"))

        # ---- VT -> pause / unpause --------------------------------------------------------------------------------------
        # straddle_series gets one row per series per minute, so VT is followed with a listener on it (watch(): it moves to the new table
        # by itself when the straddle is restarted), not polled. Only the NIFTY row of EXPIRYDATE counts, the last one in each update.
        def say_vt(problem):
            """A VT problem is said once, and again only when it changes; None = fine again."""
            if problem != state["vt_said"]:
                if problem is not None:
                    print(f"{STRATEGY}: VT: {problem} -- the pause stays as it is ({'paused' if state['vt_paused'] else 'not paused'} by VT)")
                elif state["vt_said"] is not None:
                    print(f"{STRATEGY}: VT is read again")
                state["vt_said"] = problem

        def vt_seen(when, vt):
            if state["exited"]:
                return
            if not math.isfinite(vt):
                say_vt(f"no value in the {when} row (before the VT starts, or past its cutoff on expiry day)")
                return
            say_vt(None)
            state["vt"], state["vt_time"] = vt, when
            if not state["vt_paused"] and vt > VT_PAUSE_AT:
                set_hold("vt_paused", True, f"VT {vt:.4f} above {VT_PAUSE_AT:g} at {when}")
            elif state["vt_paused"] and vt < VT_UNPAUSE_AT:
                set_hold("vt_paused", False, f"VT {vt:.4f} below {VT_UNPAUSE_AT:g} at {when}")

        def on_straddle(update, is_replay):
            """Listener on straddle_series: the newest UNDERLYING / EXPIRYDATE row of this update (a replay hands over the whole table)."""
            try:
                rows = update.added(["Symbol", "Expiry", "Time", "VT"])
            except Exception as e:                                          # a straddle restarted without VT has no such column
                say_vt(f"{STRADDLE_TABLE} has no VT column ({e!r}) -- vt_refresh(), then straddle_start(0, vt=True)")
                return
            if not rows:
                return
            last = None
            for s, e, t, v in zip(rows["Symbol"], rows["Expiry"], rows["Time"], rows["VT"]):
                if str(s) == UNDERLYING and str(e) == EXPIRY_TEXT:
                    last = (str(t), float(v))
            if last is not None:
                vt_seen(*last)

        def follow_vt():
            """Start the listener once straddle_series (with its VT column) is there. True when it is (or already was) attached."""
            if state["vt_watch"] is not None:
                return True
            app = current()
            t = app.tables.get(STRADDLE_TABLE, app.ns.get(STRADDLE_TABLE))
            if t is None:
                say_vt(f"no {STRADDLE_TABLE} table yet -- start it with vt_refresh(), then straddle_start(0, vt=True); looking again every "
                       f"{CHECK_EVERY_S:g}s")
                return False
            if "VT" not in [c.name for c in t.columns]:
                say_vt(f"{STRADDLE_TABLE} has no VT column -- it was started without VT: vt_refresh(), then straddle_start(0, vt=True)")
                return False
            from algo.automation import watch
            w = watch(STRADDLE_TABLE, on_straddle, replay=True, owner=STRATEGY)    # replay: the table so far gives the VT right now
            if w is None:
                return False
            if state["stop"].is_set():                   # stopped while it was being attached (from the checker): the teardown has run already
                w.stop()
                return False
            state["vt_watch"] = w
            self.on_teardown(w.stop)
            print(f"{STRATEGY}: VT -- following {UNDERLYING} {EXPIRY_TEXT} in {STRADDLE_TABLE} (a listener: every new row)")
            return True

        def vt_check():
            """From the checker thread: only until the listener is attached (straddle_series started after this strategy)."""
            if state["vt_watch"] is None:
                try:
                    with read_ctx():
                        follow_vt()
                except Exception as e:
                    say_vt(f"could not follow {STRADDLE_TABLE} ({e!r})")

        # ---- M2M trigger -> trail ---------------------------------------------------------------------------------------
        def pf_m2m():
            """{pf: M2M in rupees} of each model's portfolio: its fills from orders_trade, the open quantity valued at the feed's LTP.
            Read from the checker thread (never a listener), so a snapshot is allowed."""
            from deephaven.pandas import to_pandas
            app = current()
            trades = app.tables.get("orders_trade") or globals().get("orders_trade")
            feed = app.tables.get(FEED_TABLE) or globals().get(FEED_TABLE)
            if trades is None or feed is None or not state["pfs"]:
                return {}
            wire = {USER * PF_PER_USER + pf: pf for pf in state["pfs"].values()}
            from deephaven.liveness_scope import liveness_scope
            # the scope releases the two filtered tables when the block ends: without it each check (every CHECK_EVERY_S) left two live,
            # ticking where() tables on orders_trade and the feed behind, forever -- thousands a day, all updating and holding memory
            with read_ctx(), liveness_scope():
                df = to_pandas(trades.where([f"PF in {', '.join(str(w) for w in wire)}", "fill_quantity > 0"])
                               .view(["PF", "token", "buy_sell", "fill_quantity", "fill_price"]))
                if df.empty:
                    return {pf: 0.0 for pf in wire.values()}
                toks = sorted(set(int(t) for t in df["token"]))
                ltp = to_pandas(feed.where(f"token in {', '.join(str(t) for t in toks)}").view(["token", "ltp"]))
            last = {int(t): float(v) for t, v in zip(ltp["token"], ltp["ltp"])}
            out = {pf: 0.0 for pf in wire.values()}
            for (w, tok), g in df.groupby(["PF", "token"]):
                div = app.master.divisor_of.get(int(tok)) or app.market.price_div
                buy = g["buy_sell"] == 1
                bq, sq = int(g.loc[buy, "fill_quantity"].sum()), int(g.loc[~buy, "fill_quantity"].sum())
                bv = float((g.loc[buy, "fill_quantity"] * g.loc[buy, "fill_price"]).sum()) / div
                sv = float((g.loc[~buy, "fill_quantity"] * g.loc[~buy, "fill_price"]).sum()) / div
                px = last.get(int(tok))
                if px is None and bq != sq:
                    continue                                                # an open leg with no price: leave it out rather than guess
                out[wire[int(w)]] += sv - bv + (bq - sq) * ((px or 0.0) / div)
            return out

        def m2m_check():
            try:
                m = pf_m2m()
            except Exception as e:
                print(f"{STRATEGY}: M2M could not be read ({e!r})")
                return
            state["m2m"].update(m)
            for model, pf in state["pfs"].items():
                k = state["level"].get(pf, 0)
                if m.get(pf) is None or m[pf] < trigger_at(k):
                    continue
                new_k = k
                while m[pf] >= trigger_at(new_k):                           # a jump past several triggers goes straight to the highest step
                    new_k += 1
                state["level"][pf] = new_k
                print(f"{STRATEGY}: model {model} PF {pf} M2M {m[pf]:,.0f} reached {trigger_at(new_k - 1):,} -- "
                      f"M2MLIMIT {limit_at(k):,} -> {limit_at(new_k):,}, next trigger {trigger_at(new_k):,}")
                activate(model, pf, MODELS[model]["QTY"], trail_limit=limit_at(new_k))

        def checker():
            while True:
                if state["exited"]:
                    return
                if VT_PAUSE_AT is not None:
                    vt_check()
                if M2M_TRIGGER is not None:
                    m2m_check()
                if state["stop"].wait(CHECK_EVERY_S):
                    return

        if state["pfs"] and VT_PAUSE_AT is not None:
            follow_vt()                                  # here, on the console's thread; if the table is not there yet, the checker keeps looking
        if state["pfs"] and (M2M_TRIGGER is not None or VT_PAUSE_AT is not None):
            threading.Thread(target=checker, name=f"{STRATEGY}-check", daemon=True).start()
            self.on_teardown(state["stop"].set)      # also when the stop never reaches close_all (sending OFF): the checker must not outlive it
            if M2M_TRIGGER is not None:
                print(f"{STRATEGY}: stepped trail -- at M2M {M2M_TRIGGER:,} the M2MLIMIT moves {M2MLIMIT:,} -> {limit_at(1):,}, and both "
                      f"move up {M2M_STEP:,} at every further step (checked every {CHECK_EVERY_S:g}s)")
            if VT_PAUSE_AT is not None:
                print(f"{STRATEGY}: VT pause -- {UNDERLYING} {EXPIRY_TEXT} VT from {STRADDLE_TABLE}: above {VT_PAUSE_AT:g} -> Pause, "
                      f"below {VT_UNPAUSE_AT:g} -> UnPause (on every new row)")

        def report():
            if VT_PAUSE_AT is not None:
                vt = state["vt"]
                print(f"   VT {format(vt, '.4f') if vt is not None else '-'}" + (f" at {state['vt_time']}" if state["vt_time"] else "")
                      + f"  pause above {VT_PAUSE_AT:g}, unpause below {VT_UNPAUSE_AT:g}"
                      + ("  [PAUSED by VT]" if state["vt_paused"] else "") + ("  [PAUSED by algo_pause]" if state["paused"] else "")
                      + (f"  ({state['vt_said']})" if state["vt_said"] else ""))
            for model, pf in state["pfs"].items():
                steps = " -> ".join(f"{n} {'ok' if ok else 'FAILED'}" for n, ok in state["steps"].get(pf, [])) or "pending"
                m = state["m2m"].get(pf)
                print(f"   model {model}  PF {pf}  QTY {MODELS[model]['QTY']}  M2M {format(m, '+,.0f') if m is not None else '-'}"
                      f"  limit {limit_at(state['level'].get(pf, 0)) if M2M_STEP else M2MLIMIT}"
                      + (f"  next trigger {trigger_at(state['level'].get(pf, 0))}" if M2M_STEP else "") + f"  {steps}")

        def close_all(halted):
            """Wired by algo_closes_itself.
            halted False -- algo_exit / the console's square-up-all: squareup only (squareup_all), wait for the replies; the portfolios
                            stay subscribed and the checks (trail and VT) keep running.
            halted True  -- algo_stop / nifty_straddle_vt_stop() / EXIT_AT: Pause + squareup, wait UNSUB_AFTER_S, unsubscribe with the STRADDLE
                            payload, wait for the replies; the checks are stopped. Also after an earlier squareup-only exit."""
            if not halted:
                _report(squareup_all())
                return
            if state["timer"] is not None:
                state["timer"].cancel()
            state["stop"].set()
            if state["exited"] or not state["pfs"]:
                return
            state["exited"] = True
            futs = []
            for model, pf in state["pfs"].items():                         # Pause first (same lane, runs before the squareup):
                print(f"{STRATEGY}: model {model} PF {pf}: pause, then squareup")  # the module takes no new entry while it closes
                futs.append((model, pf, "pause", svc().send(pf, "pause_unpause", PAUSE, user=USER, client=STRATEGY)))
                futs.append((model, pf, "squareup", svc().squareup(pf, user=USER, client=STRATEGY)))
            _report(futs)
            print(f"{STRATEGY}: squared up; unsubscribing in {UNSUB_AFTER_S:g}s")
            time.sleep(UNSUB_AFTER_S)
            _report([(model, pf, "unsubscribe", svc().send(pf, "unsubscribe", sub_payload(model, MODELS[model]["QTY"]),
                                                           user=USER, client=STRATEGY))
                     for model, pf in state["pfs"].items()])

        def _report(futs, wait_s=15.0):
            for model, pf, what, f in futs:
                try:
                    ok = getattr(f.result(timeout=wait_s), "ok", False)
                except Exception as e:
                    ok = False
                    what = f"{what} ({e!r})"
                print(f"{STRATEGY}: model {model} PF {pf} {what} {'ok' if ok else 'FAILED'}")

        self.bind(positions=lambda: {} if state["exited"] else dict(state["pfs"]), label=lambda m: f"model {m}", report=report,
                  headline=lambda: (f"{UNDERLYING} expiry {EXPIRYDATE}, future {FUTURETOKEN}, user {USER}, exit {EXIT_AT:%H:%M} IST, "
                                    f"{'EXITED' if state['exited'] else 'active'}"
                                    + (", squared up (still subscribed)" if state["squared"] and not state["exited"] else "")
                                    + (f", VT {state['vt']:.4f}" if state["vt"] is not None else "")
                                    + (", PAUSED by VT" if state["vt_paused"] else "")),
                  exit=lambda underlying=None: nifty_straddle_vt_exit(), close_all=close_all,
                  portfolios=lambda: [{"model": m, "pf": pf, "qty": MODELS[m]["QTY"], "m2m": state["m2m"].get(pf)} for m, pf in state["pfs"].items()])


algo_start("nifty_straddle_vt")
