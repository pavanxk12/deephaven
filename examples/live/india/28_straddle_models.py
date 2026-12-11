# INDIA STRADDLE MODELS -- switches on the engine's own STRADDLE module for NIFTY, one portfolio per MODEL (1 and 3), and
# switches them off again at EXIT_AT. The engine trades the straddle itself; this script only subscribes, sets the limits and
# closes. Every number is in params.ini, section [straddle_models].
#
#   At start, for each model in MODELS (its own portfolio):
#       1. subscribe   {QTY, MODEL, ALGOID, ACCOUNT, M2MLIMIT, EXPIRYDATE, SERVERCODE, TIMEOFFSET, FUTURETOKEN, TURNOVERLIMIT,
#                       strategyname/module "STRADDLE"}
#       2. Pause
#       3. apply       {EXPIRYDATE, QTY, M2MLIMIT, TURNOVERLIMIT}
#       4. UnPause
#      run back to back on that portfolio's lane, each step only after the previous one was ACKed ok.
#   At EXIT_AT (15:20 IST): squareup every portfolio, then unsubscribe it UNSUB_AFTER_S later (the engine closes first).
#
#   EXPIRYDATE   NIFTY's nearest option expiry from the master (today or later), as YYYYMMDD.
#   FUTURETOKEN  NIFTY's nearest future (not expired) from the master.
#
# Terminal: straddle_models_status()   straddle_models_exit()   (square up + unsubscribe now)   straddle_models_stop()

def run_straddle_models():
    import threading
    import time
    from datetime import datetime, timedelta, time as dtime
    from zoneinfo import ZoneInfo

    import pandas as pd

    from algo import current
    from algo.comms.nats_service import NO_SERVICE

    _INI_NAME = "params.ini"

    def _params(section):
        """Every USER INPUT value, from params.ini section [section]: Python literals only (and dict(a=1)); anything else stays text."""
        import ast, configparser, os

        def value_of(n):
            if isinstance(n, ast.Constant):
                return n.value
            if isinstance(n, ast.Dict):
                return {value_of(k): value_of(v) for k, v in zip(n.keys, n.values)}
            if isinstance(n, ast.List):
                return [value_of(x) for x in n.elts]
            if isinstance(n, ast.Tuple):
                return tuple(value_of(x) for x in n.elts)
            if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
                v = value_of(n.operand)
                return -v if isinstance(n.op, ast.USub) else +v
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "dict" and not n.args:
                return {kw.arg: value_of(kw.value) for kw in n.keywords}
            raise ValueError("not a literal")

        here = globals().get("__file__")
        for path in (os.environ.get("ALGO_PARAMS", ""), "/app/scripts/strategies/" + _INI_NAME,
                     os.path.join(os.path.dirname(os.path.abspath(here)), _INI_NAME) if here else "", _INI_NAME):
            if path and os.path.isfile(path):
                break
        else:
            raise FileNotFoundError(f"{_INI_NAME} not found")
        cfg = configparser.ConfigParser(inline_comment_prefixes=None, interpolation=None)
        cfg.optionxform = str
        with open(path, encoding="utf-8") as fh:
            cfg.read_file(fh)
        if not cfg.has_section(section):
            raise KeyError(f"{path}: no section [{section}]")
        out = {}
        for key, text in cfg.items(section):
            try:
                out[key] = value_of(ast.parse(text.strip(), mode="eval").body)
            except (ValueError, SyntaxError, TypeError):
                out[key] = text.strip()
        print(f"{section}: {len(out)} parameters from {path}")
        return out

    # =============================== USER INPUT (params.ini [straddle_models]) ===============================
    P = _params("straddle_models")
    USER = int(P["USER"])
    STRATEGY = P["STRATEGY"]
    UNDERLYING = str(P["UNDERLYING"]).upper()
    MODELS = {str(k): dict(v) for k, v in P["MODELS"].items()}          # {"1": dict(QTY=2), "3": dict(QTY=2)}
    M2MLIMIT = P["M2MLIMIT"]
    TURNOVERLIMIT = P["TURNOVERLIMIT"]
    TIMEOFFSET = P["TIMEOFFSET"]
    ENGINE = dict(P["ENGINE"])                                          # ALGOID, ACCOUNT, SERVERCODE
    EXIT_AT = dtime(*[int(x) for x in str(P["EXIT_AT"]).split(":")])
    UNSUB_AFTER_S = float(P["UNSUB_AFTER_S"])
    M2M_TRIGGER = P.get("M2M_TRIGGER")                                  # rupees: the FIRST trigger; None = never trail
    M2M_STEP = P.get("M2M_STEP")                                        # each trigger hit moves BOTH the limit and the next trigger up by this
    CHECK_EVERY_S = float(P.get("CHECK_EVERY_S", 5))
    FEED_TABLE = P.get("FEED_TABLE", "fo_market_data")
    IST = ZoneInfo("Asia/Kolkata")
    if (M2M_TRIGGER is None) != (M2M_STEP is None) or (M2M_STEP is not None and M2M_STEP <= 0):
        raise ValueError("M2M_TRIGGER and M2M_STEP go together (both set, M2M_STEP above 0), or both None")

    def limit_at(k):                                                    # after k steps: the M2MLIMIT, and the M2M that moves it again
        return M2MLIMIT + k * M2M_STEP

    def trigger_at(k):
        return M2M_TRIGGER + k * M2M_STEP

    from contextlib import nullcontext
    from algo.ui.filters import PF_PER_USER                            # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf
    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                                       # the checker thread has none of its own and reads tables
    except Exception:
        exec_ctx = nullcontext()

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
             "m2m": {}, "level": {}, "stop": threading.Event()}       # pf -> last M2M ; pf -> steps taken (0 = still on M2MLIMIT)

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
        trail_limit given: Pause -> apply (M2MLIMIT = trail_limit) -> UnPause, no subscribe."""
        steps = state["steps"].setdefault(pf, [])
        trail = trail_limit is not None
        seq = ((("subscribe", "subscribe", sub_payload(model, qty)),) if not trail else ()) + (
               ("pause", "pause_unpause", PAUSE),
               (f"apply {trail_limit}" if trail else "apply", "apply", apply_payload(qty, trail_limit)),
               ("unpause", "pause_unpause", UNPAUSE))

        async def job(call):
            for name, cmd, payload in seq:
                r = await call(cmd, payload)
                ok = bool(getattr(r, "ok", False))
                steps.append((name, ok))
                print(f"{STRATEGY}: model {model} PF {pf} {name} {'ok' if ok else 'FAILED: ' + str(getattr(r, 'status', r))}")
                if not ok:
                    return r
            return r
        return svc().submit(pf, job, user=USER, client=STRATEGY, label=f"model{model}")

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
    def straddle_models_exit():
        """Square up every model's portfolio now, then unsubscribe each UNSUB_AFTER_S later."""
        if state["exited"]:
            print(f"{STRATEGY}: already exited")
            return
        state["exited"] = True
        for model, pf in state["pfs"].items():
            qty = MODELS[model]["QTY"]
            print(f"{STRATEGY}: model {model} PF {pf}: squareup")
            svc().squareup(pf, user=USER, client=STRATEGY).add_done_callback(
                lambda f, m=model, p=pf: print(f"{STRATEGY}: model {m} PF {p} squareup "
                                               f"{'ok' if getattr(f.result(), 'ok', False) else 'FAILED'}"))

            def unsub(m=model, p=pf, q=qty):
                svc().send(p, "unsubscribe", sub_payload(m, q), user=USER, client=STRATEGY).add_done_callback(
                    lambda f: print(f"{STRATEGY}: model {m} PF {p} unsubscribe {'ok' if getattr(f.result(), 'ok', False) else 'FAILED'}"))
            t = threading.Timer(UNSUB_AFTER_S, unsub)
            t.daemon = True
            t.start()
        print(f"{STRATEGY}: squared up; unsubscribing in {UNSUB_AFTER_S:g}s")

    def arm_exit():
        now = datetime.now(IST)
        at = datetime.combine(now.date(), EXIT_AT, tzinfo=IST)
        if now >= at:
            return
        t = threading.Timer((at - now).total_seconds(), straddle_models_exit)
        t.daemon = True
        t.start()
        state["timer"] = t
        print(f"{STRATEGY}: squareup + unsubscribe at {EXIT_AT:%H:%M} IST")

    if state["pfs"]:
        arm_exit()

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
        with exec_ctx:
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
        print(f"{STRATEGY}: stepped trail -- at M2M {M2M_TRIGGER:,} the M2MLIMIT moves {M2MLIMIT:,} -> {limit_at(1):,}, and both "
              f"move up {M2M_STEP:,} at every further step (checked every {CHECK_EVERY_S:g}s)")

    def straddle_models_status():
        print(f"{STRATEGY}: {UNDERLYING} expiry {EXPIRYDATE}, future {FUTURETOKEN}, user {USER}, exit {EXIT_AT:%H:%M} IST, "
              f"{'EXITED' if state['exited'] else 'active'}")
        for model, pf in state["pfs"].items():
            steps = " -> ".join(f"{n} {'ok' if ok else 'FAILED'}" for n, ok in state["steps"].get(pf, [])) or "pending"
            m = state["m2m"].get(pf)
            print(f"   model {model}  PF {pf}  QTY {MODELS[model]['QTY']}  M2M {format(m, '+,.0f') if m is not None else '-'}"
                  f"  limit {limit_at(state['level'].get(pf, 0)) if M2M_STEP else M2MLIMIT}"
                  + (f"  next trigger {trigger_at(state['level'].get(pf, 0))}" if M2M_STEP else "") + f"  {steps}")

    def close_all(halted):
        """Square up every model's portfolio, wait UNSUB_AFTER_S, unsubscribe them with the STRADDLE payload, and wait for the replies.
        Wired by algo_closes_itself, so algo_stop(STRATEGY), straddle_models_stop() and the console's square-up-all all run THIS.
        The trail and the 15:20 timer are stopped either way: there is nothing left to trail."""
        if state["timer"] is not None:
            state["timer"].cancel()
        state["stop"].set()
        if state["exited"] or not state["pfs"]:
            return
        state["exited"] = True
        futs = []
        for model, pf in state["pfs"].items():
            print(f"{STRATEGY}: model {model} PF {pf}: squareup")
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

    straddle_models_stop = algo_closes_itself(STRATEGY, close_all)  # == algo_stop(STRATEGY)

    g = globals()
    g["straddle_models_status"], g["straddle_models_exit"], g["straddle_models_stop"] = (
        straddle_models_status, straddle_models_exit, straddle_models_stop)


run_straddle_models()
