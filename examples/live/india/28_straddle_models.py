# INDIA STRADDLE MODELS -- switches on the engine's own STRADDLE module for NIFTY, one portfolio per MODEL (1 and 3), and
# switches them off again at EXIT_AT. The engine trades the straddle itself; this script only subscribes, sets the limits and
# closes. Every number is in params.ini, section [nifty_straddle].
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
#   EXPIRYDATE   NIFTY's nearest option expiry from the master (today or later), as YYYYMMDD.
#   FUTURETOKEN  NIFTY's nearest future (not expired) from the master.
#
# Start: algo_start("nifty_straddle"). Then algo_status / algo_exit (squareup ONLY: the portfolios stay subscribed) /
# algo_stop("nifty_straddle") (Pause + squareup, then unsubscribe UNSUB_AFTER_S later, then stop),
# or nifty_straddle_status() / nifty_straddle_exit_all() / nifty_straddle_stop().
# algo_pause("nifty_straddle") sends Pause to every model's portfolio, algo_resume("nifty_straddle") UnPause. While paused, a trail
# step still moves the M2MLIMIT (Pause -> apply) but does not UnPause.

from algo.strategies import IndiaSelfClosing, strategy


@strategy("nifty_straddle", market="india")
class StraddleModels(IndiaSelfClosing):
    EXPORT = "nifty_straddle"

    # The engine's STRADDLE module trades by itself, so the base pause (a "no new entries" flag) would change nothing here:
    # algo_pause / algo_resume also send Pause / UnPause to every model's portfolio.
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
        import threading
        import time
        from datetime import datetime, timedelta, time as dtime
        from zoneinfo import ZoneInfo

        import pandas as pd

        from algo import current
        from algo.comms.nats_service import NO_SERVICE

        from algo.strategies import ptime as _ptime

        # =============================== USER INPUT (params.ini [nifty_straddle]) ===============================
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
        IST = ZoneInfo("Asia/Kolkata")
        self.use(locals())
        if (M2M_TRIGGER is None) != (M2M_STEP is None) or (M2M_STEP is not None and M2M_STEP <= 0):
            raise ValueError("M2M_TRIGGER and M2M_STEP go together (both set, M2M_STEP above 0), or both None")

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
            print(f"{STRATEGY}: WARNING no Deephaven context with a query scope at start -- the M2M check will look for one at every read")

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
        print(f"{STRATEGY}: {UNDERLYING} expiry {EXPIRYDATE}, future token {FUTURETOKEN}, user {USER}, models {list(MODELS)}")

        state = {"pfs": {}, "steps": {}, "exited": False, "timer": None,   # model -> pf ; pf -> list of step results
                 "m2m": {}, "level": {}, "stop": threading.Event(),       # pf -> last M2M ; pf -> steps taken (0 = still on M2MLIMIT)
                 "paused": False,                                         # algo_pause: every portfolio paused on the engine by hand
                 "squared": False}                                        # algo_exit sent squareup (the portfolios stay subscribed)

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
            trail_limit given: Pause -> apply (M2MLIMIT = trail_limit) -> UnPause, no subscribe. While paused by hand (algo_pause) the
            trail leaves out the UnPause: the new limit is set and the portfolio stays paused until algo_resume."""
            steps = state["steps"].setdefault(pf, [])
            trail = trail_limit is not None
            seq = ((("subscribe", "subscribe", sub_payload(model, qty)),) if not trail else ()) + (
                   ("pause", "pause_unpause", PAUSE),
                   (f"apply {trail_limit}" if trail else "apply", "apply", apply_payload(qty, trail_limit)),
                   ("unpause", "pause_unpause", UNPAUSE))

            async def job(call):
                r = None
                for name, cmd, payload in seq:
                    if trail and name == "unpause" and state["paused"]:     # looked at when the step runs, not when it was queued
                        print(f"{STRATEGY}: model {model} PF {pf} stays paused (algo_pause) -- no unpause after the trail")
                        continue
                    r = await call(cmd, payload)
                    ok = bool(getattr(r, "ok", False))
                    steps.append((name, ok))
                    print(f"{STRATEGY}: model {model} PF {pf} {name} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                    if not ok:
                        return r
                return r
            return svc().submit(pf, job, user=USER, client=STRATEGY, label=f"model{model}")

        def engine_pause(on):
            """algo_pause (on=True) / algo_resume (on=False): Pause / UnPause every model's portfolio on the engine. Each goes on its
            portfolio's own lane, so it runs after any step already queued there (a trail's Pause -> apply -> UnPause)."""
            state["paused"] = on
            what, payload = ("pause", PAUSE) if on else ("unpause", UNPAUSE)
            if state["exited"] or not state["pfs"]:
                print(f"{STRATEGY}: no portfolio to {what} (exited or none switched on)")
                return
            for model, pf in state["pfs"].items():
                print(f"{STRATEGY}: model {model} PF {pf}: {what}")

                async def job(call, m=model, p=pf):
                    r = await call("pause_unpause", payload)
                    ok = bool(getattr(r, "ok", False))
                    state["steps"].setdefault(p, []).append((what, ok))
                    print(f"{STRATEGY}: model {m} PF {p} {what} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                    return r
                svc().submit(pf, job, user=USER, client=STRATEGY, label=f"model{model}")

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
                a = pf_assign(STRATEGY, FUTURETOKEN, FUTURETOKEN, name=f"{UNDERLYING} STRADDLE model {model}", slot=k)
                if not a:
                    print(f"{STRATEGY}: no portfolio for model {model} -- it is not switched on")
                    continue
                state["pfs"][model] = a["pf"]
                print(f"{STRATEGY}: model {model} -> PF {a['pf']}, QTY {cfg['QTY']}")
                activate(model, a["pf"], cfg["QTY"])

        # ---- exit -------------------------------------------------------------------------------------------------------
        def squareup_all():
            """algo_exit / the console's square-up-all / nifty_straddle_exit_all(): squareup to every model's portfolio, NOTHING else.
            The portfolios stay subscribed and the strategy stays active (pause / resume and the trail still reach them); only
            algo_stop / EXIT_AT unsubscribes. Returns [(model, pf, "squareup", future)]."""
            if state["exited"] or not state["pfs"]:
                print(f"{STRATEGY}: no portfolio to square up (stopped or none switched on)")
                return []
            state["squared"] = True
            futs = []
            for model, pf in state["pfs"].items():
                print(f"{STRATEGY}: model {model} PF {pf}: squareup (stays subscribed)")
                futs.append((model, pf, "squareup", svc().squareup(pf, user=USER, client=STRATEGY)))
            return futs

        def nifty_straddle_exit():
            """Square up every model's portfolio now; no unsubscribe (algo_stop / EXIT_AT do that)."""
            for model, pf, what, f in squareup_all():
                f.add_done_callback(lambda f, m=model, p=pf: print(f"{STRATEGY}: model {m} PF {p} squareup "
                                                                    f"{'ok' if getattr(f.result(), 'ok', False) else 'FAILED'}"))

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
            ctx = pick_ctx(exec_ctx) if exec_ctx is not None else pick_ctx()
            if ctx is None:
                raise RuntimeError("no Deephaven context with a query scope (neither the start's nor the session's)")
            if ctx is not exec_ctx and not state.get("ctx_said"):
                state["ctx_said"] = True
                print(f"{STRATEGY}: M2M check: the context saved at start has no query scope -- using the session's from now on")
            from deephaven.liveness_scope import liveness_scope
            # the scope releases the two filtered tables when the block ends: without it each check (every CHECK_EVERY_S) left two live,
            # ticking where() tables on orders_trade and the feed behind, forever -- thousands a day, all updating and holding memory
            with ctx, liveness_scope():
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

        def checker():
            while not state["stop"].wait(CHECK_EVERY_S):
                if state["exited"]:
                    return
                try:
                    m = pf_m2m()
                except Exception as e:
                    print(f"{STRATEGY}: M2M could not be read ({e!r})")
                    continue
                state["m2m"].update(m)
                for model, pf in state["pfs"].items():
                    k = state["level"].get(pf, 0)
                    if m.get(pf) is None or m[pf] < trigger_at(k):
                        continue
                    new_k = k
                    while m[pf] >= trigger_at(new_k):                       # a jump past several triggers goes straight to the highest step
                        new_k += 1
                    state["level"][pf] = new_k
                    print(f"{STRATEGY}: model {model} PF {pf} M2M {m[pf]:,.0f} reached {trigger_at(new_k - 1):,} -- "
                          f"M2MLIMIT {limit_at(k):,} -> {limit_at(new_k):,}, next trigger {trigger_at(new_k):,}")
                    activate(model, pf, MODELS[model]["QTY"], trail_limit=limit_at(new_k))

        if state["pfs"] and M2M_TRIGGER is not None:
            threading.Thread(target=checker, name=f"{STRATEGY}-m2m", daemon=True).start()
            self.on_teardown(state["stop"].set)      # also when the stop never reaches close_all (sending OFF): the checker must not outlive it
            print(f"{STRATEGY}: stepped trail -- at M2M {M2M_TRIGGER:,} the M2MLIMIT moves {M2MLIMIT:,} -> {limit_at(1):,}, and both "
                  f"move up {M2M_STEP:,} at every further step (checked every {CHECK_EVERY_S:g}s)")

        def report():
            for model, pf in state["pfs"].items():
                steps = " -> ".join(f"{n} {'ok' if ok else 'FAILED'}" for n, ok in state["steps"].get(pf, [])) or "pending"
                m = state["m2m"].get(pf)
                print(f"   model {model}  PF {pf}  QTY {MODELS[model]['QTY']}  M2M {format(m, '+,.0f') if m is not None else '-'}"
                      f"  limit {limit_at(state['level'].get(pf, 0)) if M2M_STEP else M2MLIMIT}"
                      + (f"  next trigger {trigger_at(state['level'].get(pf, 0))}" if M2M_STEP else "") + f"  {steps}")

        def close_all(halted):
            """Wired by algo_closes_itself.
            halted False -- algo_exit / the console's square-up-all: squareup only (squareup_all), wait for the replies; the portfolios
                            stay subscribed and the trail keeps running.
            halted True  -- algo_stop / nifty_straddle_stop() / EXIT_AT: Pause + squareup, wait UNSUB_AFTER_S, unsubscribe with the STRADDLE
                            payload, wait for the replies; the trail is stopped. Also after an earlier squareup-only exit."""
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
                                    + (", squared up (still subscribed)" if state["squared"] and not state["exited"] else "")),
                  exit=lambda underlying=None: nifty_straddle_exit(), close_all=close_all,
                  portfolios=lambda: [{"model": m, "pf": pf, "qty": MODELS[m]["QTY"], "m2m": state["m2m"].get(pf)} for m, pf in state["pfs"].items()])


algo_start("nifty_straddle")
