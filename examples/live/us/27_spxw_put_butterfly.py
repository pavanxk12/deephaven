# US SPXW PUT BUTTERFLY + LimitOrder: a plain script (functions, no class). Paste in the US server's terminal after the services
# are up (init.py). Its execution half -- LimitOrder per leg, the spread gate, the chase, exits on NEW portfolios sized from
# CONFIRMED fills, the measured fill unit, nothing ever squared up -- is 24's, unchanged in design. See docs/US.md.
#
#   The idea          the index is low in its day while its straddle is DEAR and getting dearer: buy a cheap PUT BUTTERFLY whose
#                     body sits where the straddle says the index could reach -- Synthetic minus V. Defined risk: the most it can
#                     lose is the debit paid.
#   Where it reads    EVERY live filter is a column of `straddle_series` -- Synthetic, V and VT -- and the one historical filter
#                     ranks V against the SAVED straddle_<day>.parquet files. The candles are not read at all.
#   The signal        on EVERY new straddle_series point (about once a minute), all FOUR on the same point:
#                       1. the Synthetic sits in the BOTTOM SYNTH_RANGE_MAX (50%) of its own range so far today
#                       2. V sits in the TOP (1 - V_RANGE_MIN) (50%) of ITS own range so far today
#                       3. V's % change from today's open ranks ABOVE PCTILE_MIN (50th) against the same minute of the previous
#                          V_CYCLES (22) SAME-DTE sessions, with at least V_MIN_SESSIONS (11) usable
#                       4. VT is above its own trailing VT_MA (10)-point moving average on this point AND on each of the VT_RUN
#                          (5) points before it. The average is the plain mean of the VT_MA points ENDING AT that point (the
#                          point itself included -- a pandas rolling(10).mean()). Every VT in that stretch must be KNOWN, so the
#                          first entry needs VT_MA + VT_RUN = 15 known points that day.
#   The gates         VT KNOWN and ABOVE VT_MIN (1.00) on the entry point; the nearest OPTION expiry is ONLY_DTE (0) days away;
#                     inside the WINDOW (09:35-14:30 New York) and before EXIT_AT; ONE position at a time across every underlying;
#                     and, with STOP_DAY_ON_PROFIT, nothing more once a trade has closed in profit that day.
#   The position      BODY = the strike nearest (Synthetic - V) on the entry point. WING strikes either side (5 = 25 points on
#                     SPXW's 5-point grid -- the actual widths are printed at every entry):
#                         BUY  QTY       PE at body + wing
#                         SELL 2 x QTY   PE at body
#                         BUY  QTY       PE at body - wing
#   The exits         on every TICK of any leg, as a % of the DEBIT paid (value now = upper + lower - 2 x body):
#                       stop      the fly has lost STOP_PCT (75%) of the debit
#                       trail     once it has been up TRAIL_TRIGGER_PCT (50%) at any point, there is NO target any more: it exits
#                                 when it gives back TRAIL_DROP_PCT (20%) OF THE DEBIT from its best, the floor ratcheting up with
#                                 every new peak. So a peak of +80% exits at +60%.
#                       time      EXIT_AT (15:10 New York): everything is closed with LIMIT ORDERS, then the script stops.
#
# THE LEGS ARE SEQUENTIAL, FOR THE SAME REASON 24's ARE -- never short an option without already holding its cover:
#
#     stage 1   BUY both wings, and nothing else.
#     stage 2   only once BOTH wings' fills are CONFIRMED by orders_trade, SELL the body -- 2 x the SMALLER of the two wing fills,
#               never 2 x what was ordered. So every body put sold is covered by a put already held on each side.
#
# If stage 1 never completes, whatever wing filled is closed and nothing is sold. If stage 2 never fills, two long puts are held --
# a small defined debit -- and the script closes them. On the way out the body is bought back FIRST, then the wings are sold, so a
# failed second send leaves long puts rather than naked shorts.
#
# WHAT IT COSTS: the debit is not locked in at the signal. The body goes out seconds later at whatever it is then worth. fire_body()
# re-checks that the fly is still worth buying (debit below the wing width -- at or above it the fly cannot make money at all) and
# unwinds the wings rather than complete a structure that is a guaranteed loss. The body is FORCED at its spread deadline rather
# than dropped: two lone long puts are not the trade, and on DTE 0 they only decay.
#
# THE VT CUT-OFF: VT stops being published after bar 380 of 390 on US (15:50 ET). EXIT_AT is 15:10 and the window closes 14:30, so
# that cut-off is never reached while this script can enter. No exit here reads VT.
#
# BEFORE THIS CAN TRADE the US box needs the saved straddle history 24 also needs (filter 3, and vt_refresh()'s variance clock) --
# 24's header explains it. Until it exists this script runs, prints why, and enters nothing.
#
# EVERYTHING is inside the function run_fly_us(). The only names left in the terminal:
#   fly_us_status()   fly_us_exit_all()   fly_us_stop()
# Positions are kept in the script only: if you stop it or Deephaven restarts while a position is open, it no longer knows about
# it (close it from the console).

def run_fly_us():
    import queue
    import threading
    import time
    from collections import deque
    from contextlib import nullcontext
    from datetime import date, datetime, time as dtime
    from zoneinfo import ZoneInfo

    import numpy as np

    from algo import current
    from algo.comms.nats_service import NO_SERVICE
    from algo.ui.filters import PF_PER_USER             # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf

    _INI_NAME = "params.ini"
    NY = ZoneInfo("America/New_York")

    def _params(section):
        """Every USER INPUT value of this script, from params.ini, section [section]. Values are Python
        literals: numbers, strings, True/False/None, lists, tuples, dicts, and dict(a=1) -- no other call is
        accepted, so a params.ini can never run anything. A value that is not a literal is kept as text, which
        is how a time like 15:10 survives for _ptime(). '#' is NOT an inline comment here, so a value keeps any
        '#' it contains; put comments on their own line.
        init.py exec()s this script, so __file__ may not exist: the file is looked for in $ALGO_PARAMS, then
        the container's strategies folder, then beside this script, then the working directory."""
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
            if isinstance(n, ast.Set):
                return {value_of(x) for x in n.elts}
            if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
                v = value_of(n.operand)
                return -v if isinstance(n.op, ast.USub) else +v
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "dict" and not n.args:
                return {kw.arg: value_of(kw.value) for kw in n.keywords}
            raise ValueError(f"not a literal: {ast.dump(n)[:60]}")

        def literal(text):
            return value_of(ast.parse(text.strip(), mode="eval").body)

        here = globals().get("__file__")
        for path in (os.environ.get("ALGO_PARAMS", ""),
                     "/app/scripts/strategies/" + _INI_NAME,
                     os.path.join(os.path.dirname(os.path.abspath(here)), _INI_NAME) if here else "",
                     _INI_NAME):
            if path and os.path.isfile(path):
                break
        else:
            raise FileNotFoundError(f"{_INI_NAME} not found: looked at $ALGO_PARAMS, /app/scripts/strategies/, "
                                    f"beside this script, and {os.getcwd()}")
        cfg = configparser.ConfigParser(inline_comment_prefixes=None, interpolation=None)
        cfg.optionxform = str
        with open(path, encoding="utf-8") as fh:
            cfg.read_file(fh)
        if not cfg.has_section(section):
            raise KeyError(f"{path}: no section [{section}]; it has {cfg.sections()}")
        out = {}
        for key, text in cfg.items(section):
            text = text.strip()
            try:
                out[key] = literal(text)
            except (ValueError, SyntaxError, TypeError):
                out[key] = text
        print(f"{section}: {len(out)} parameters from {path}")
        return out

    def _ptime(P, key):
        """A HH:MM or HH:MM:SS value from params.ini as a datetime.time."""
        from datetime import time as _t
        parts = [int(x) for x in str(P[key]).strip().split(":")]
        if not 2 <= len(parts) <= 3:
            raise ValueError(f"params.ini: {key} = {P[key]!r} is not HH:MM")
        return _t(*parts)

    # =============================== USER INPUT ===============================
    # Every value below is read from params.ini in this folder, section [fly_us].
    PARAMS_SECTION = "fly_us"
    P = _params(PARAMS_SECTION)

    USER = P["USER"]
    STRATEGY = P["STRATEGY"]
    UNDERLYINGS = P["UNDERLYINGS"]
    V_MIN_SESSIONS = P["V_MIN_SESSIONS"]
    V_LEVEL = P["V_LEVEL"]
    V_CYCLES = P["V_CYCLES"]
    PCTILE_MIN = P["PCTILE_MIN"]
    V_RANGE_MIN = P["V_RANGE_MIN"]
    SYNTH_RANGE_MAX = P["SYNTH_RANGE_MAX"]
    VT_MIN = P["VT_MIN"]
    VT_MA = P["VT_MA"]
    VT_RUN = P["VT_RUN"]
    ONLY_DTE = tuple(P["ONLY_DTE"])
    WINDOW = (_ptime(P, "WINDOW_START"), _ptime(P, "WINDOW_END"))
    EXIT_AT = _ptime(P, "EXIT_AT")
    STOP_PCT = P["STOP_PCT"]
    TRAIL_TRIGGER_PCT = P["TRAIL_TRIGGER_PCT"]
    TRAIL_DROP_PCT = P["TRAIL_DROP_PCT"]
    MAX_ENTRIES_PER_DAY = P["MAX_ENTRIES_PER_DAY"]
    STOP_DAY_ON_PROFIT = P["STOP_DAY_ON_PROFIT"]
    STRADDLE_N = P["STRADDLE_N"]
    ENGINE = P["ENGINE"]
    MAX_PORTFOLIOS = P["MAX_PORTFOLIOS"]
    UNSUB_AFTER_S = P["UNSUB_AFTER_S"]
    EXIT_SETTLE_TRIES = P["EXIT_SETTLE_TRIES"]
    CLOSE_WAIT_S = P["CLOSE_WAIT_S"]
    SPREAD_MAX = P["SPREAD_MAX"]
    SPREAD_WAIT_S = P["SPREAD_WAIT_S"]
    CHASE_TRIES = P["CHASE_TRIES"]
    CHASE_EVERY_S = P["CHASE_EVERY_S"]
    FEED_TABLE = P["FEED_TABLE"]
    FAIL_COOLDOWN_S = P["FAIL_COOLDOWN_S"]
    # ==========================================================================

    for name, cfg in UNDERLYINGS.items():
        if not (int(cfg.get("QTY", 0)) >= 1 and int(cfg.get("WING", 0)) >= 1):
            raise ValueError(f"{name!r}: QTY (flies; the body sells 2 x QTY) must be at least 1, and WING (strikes from the body to "
                             f"each wing) at least 1")
    if not (isinstance(VT_MA, int) and VT_MA >= 1 and isinstance(VT_RUN, int) and VT_RUN >= 0):
        raise ValueError("VT_MA must be at least 1 and VT_RUN at least 0 (whole numbers of straddle points)")
    if not (STOP_PCT is None or STOP_PCT > 0) or ((TRAIL_TRIGGER_PCT is None) != (TRAIL_DROP_PCT is None)):
        raise ValueError("STOP_PCT must be above 0 (or None), and TRAIL_TRIGGER_PCT / TRAIL_DROP_PCT both set or both None")
    if not WINDOW[0] < WINDOW[1] <= EXIT_AT:
        raise ValueError("WINDOW_START < WINDOW_END <= EXIT_AT")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                                  # taken here, in the terminal: the listener threads have none
    except Exception:
        exec_ctx = nullcontext()

    nats_connect(user=USER, client=STRATEGY)
    registry_connect()
    algo_start(USER, STRATEGY)                                     # its book and its own sending switch, which starts OFF
    my_app, my_run = current(), current().get(STRATEGY)            # THIS paste's session and automation (release timers check both)

    # ---- the straddle, WITH its VT columns ------------------------------------------------------------------------------------------
    def start_straddle_with_vt(n, symbols=None):
        """vt_refresh() first -- straddle_start(vt=True) only READS what it last wrote, and without it the VT column exists but is
        EMPTY on every row, so filter 4 silently refuses everything -- then straddle_start(n, vt=True)."""
        try:
            vt_refresh()
        except Exception as e:
            print(f"{STRATEGY}: vt_refresh() failed ({e}); the straddle is still started with vt=True, but VT may be empty -- run "
                  f"vt_refresh() by hand")
        straddle_start(n, symbols=symbols, vt=True)

    straddle_svc = current().get("straddle")
    straddle_cfg = getattr(straddle_svc, "cfg", None)
    if straddle_svc is None:
        try:
            start_straddle_with_vt(STRADDLE_N)
            print(f"{STRATEGY}: the straddle was not running: straddle_start({STRADDLE_N}, vt=True) sent from here (it needs the "
                  f"candles WITH the options)")
        except Exception as e:
            print(f"{STRATEGY}: the straddle could not be started ({e}); nothing can be entered until it runs: "
                  f"straddle_start({STRADDLE_N}, vt=True)")
    elif getattr(straddle_cfg, "vt", None) is None:
        # Running WITHOUT the VT columns, which cannot be added to a running series: restart it with them, keeping the expiries and
        # symbols it already covered. The TABLE is replaced, so anything already listening to straddle_series must be pasted again.
        n = max(int(getattr(straddle_cfg, "expiries", 1) or 1) - 1, STRADDLE_N)
        symbols = list(straddle_cfg.symbols) if getattr(straddle_cfg, "symbols", None) else None
        try:
            straddle_stop()
            start_straddle_with_vt(n, symbols)
            print(f"{STRATEGY}: *** the straddle was running WITHOUT its VT columns, so it was restarted: straddle_start({n}, "
                  f"symbols={symbols}, vt=True). straddle_series is a NEW table now -- PASTE ANY OTHER STRATEGY THAT LISTENS TO "
                  f"IT AGAIN (24, ...), or it is watching a table that no longer updates. ***")
        except Exception as e:
            print(f"{STRATEGY}: the straddle is running WITHOUT its VT columns and the restart failed ({e}); nothing can be entered "
                  f"until it runs with them: straddle_stop() then straddle_start({n}, vt=True)")
    else:
        print(f"{STRATEGY}: the straddle is already running with its VT columns, used as it is")

    # ---- the nearest option expiry --------------------------------------------------------------------------------------------------
    def setup(name):
        exp = expiries(name, "OPT", show=False)
        if not exp:
            print(f"{name}: no option expiry found in the master, left out of the trading. The name must match TckrSymb -- SPXW, "
                  f"not SPX.")
            return None
        return {"key": (name.upper(), exp[0]), "qty": int(UNDERLYINGS[name]["QTY"]), "wing": int(UNDERLYINGS[name]["WING"])}

    def pick_legs(name):
        """The three PE strikes, picked FRESH at the signal: the body nearest (Synthetic - V) of the point that fired, the wings
        `wing` strikes either side of it on the CURRENT chain. Called from the straddle_series listener thread, so it needs the
        terminal's query context explicitly."""
        with exec_ctx:
            table = strikes(name, expiry=0, type="PE", show=False)
            if table is None or not len(table):
                return None
            table = table.sort_values("strike").reset_index(drop=True)
        st = state[name]
        synth, v = st.get("last_synth"), st.get("last_v")
        if not synth or v is None:
            return None
        target = float(synth) - float(v)
        ks = table["strike"].to_numpy(dtype=float)
        ib = int(np.argmin(np.abs(ks - target)))
        iu, il = ib + st["wing"], ib - st["wing"]
        if not (0 <= il and iu < len(table)):
            return None
        return {"target": target,
                "upper_token": int(table.iloc[iu]["token"]), "body_token": int(table.iloc[ib]["token"]),
                "lower_token": int(table.iloc[il]["token"]),
                "upper_strike": float(ks[iu]), "body_strike": float(ks[ib]), "lower_strike": float(ks[il])}

    state = {}
    for name in UNDERLYINGS:
        info = setup(name)
        if info is None:
            continue
        info.update(day=None, synth_open=None, v_open=None, v_lo=None, v_hi=None, synth_lo=None, synth_hi=None,
                    last_synth_range_pos=None, last_range_pos=None, last_v_pct=None, last_vt=None, last_synth=None, last_v=None,
                    vt_hist=deque(maxlen=VT_MA + VT_RUN), position=None)
        state[name] = info
        print(f"{name}: ready, nearest option expiry {info['key'][1]}; BUY {info['qty']} PE body+{info['wing']} / SELL "
              f"{2 * info['qty']} PE body / BUY {info['qty']} PE body-{info['wing']}, body = strike nearest Synthetic - V, picked "
              f"fresh at each entry")
    if not state:
        raise ValueError("no underlying could be set up (see the messages above): nothing to trade")

    key_of = {s["key"]: name for name, s in state.items()}
    day_state = {"day": None, "entries": 0, "won": False}
    has_vt = [False]

    pf_track(STRATEGY, [], slots=100)
    next_slot = {}

    def day_now():
        today = datetime.now(NY).date()
        if day_state["day"] != today:
            day_state.update(day=today, entries=0, won=False)
        return day_state

    def dte_of(name):
        try:
            return (date.fromisoformat(str(state[name]["key"][1])[:10]) - datetime.now(NY).date()).days
        except Exception:
            return None

    LEGS = ("body", "upper", "lower")                              # the CLOSE order too: the body is bought back first
    WINGS = ("upper", "lower")

    leg_of = {}                                                    # leg token -> (underlying name, leg name)
    last_tick = {}                                                 # leg token -> latest ltp, RAW
    last_px = {}                                                   # leg token -> latest price in currency (ltp / divisor)
    best = {}                                                      # leg token -> (bid, ask), raw
    filled = {}                                                    # pf -> the REAL net filled quantity, from orders_trade
    pf_side = {}                                                   # pf -> the side that OPENS exposure on it, so closing fills SUBTRACT
    pf_token = {}
    pf_ordered = {}                                                # pf -> the LOTS its order asked for (learn_unit divides by it)
    pf_unit = {}                                                   # pf -> quantity per lot, MEASURED on its first fill (see lots_filled)
    chase = {}
    pending_entry = {}                                             # name -> {legs, deadline}: waiting for BOTH wings' spreads
    pending_body = {}                                              # name -> {qty, deadline}: both wings FILLED, waiting for the body's spread
    pending_exit = {}
    last_fail = {}
    trade_listener = [None]
    counts = {}

    def count(key):
        counts[key] = counts.get(key, 0) + 1

    def in_window():
        now = datetime.now(NY).time()
        return WINDOW[0] <= now <= WINDOW[1] and now < EXIT_AT

    def past_exit():
        return datetime.now(NY).time() >= EXIT_AT

    # ---- the live tracking ----------------------------------------------------------------------------------------------------------
    def update_tracking(name, synth, v, vt=None):
        """One straddle_series point: the running ranges, the open, and the VT history filter 4 reads. Used for the backfill too
        (which never calls check_entry, so no stale signal fires -- but the VT history is right from the first live point)."""
        st = state[name]
        today = datetime.now(NY).date()
        if st["day"] != today:
            st.update(day=today, synth_open=None, v_open=None, v_lo=None, v_hi=None, synth_lo=None, synth_hi=None,
                      last_synth_range_pos=None, last_range_pos=None, last_vt=None, vt_hist=deque(maxlen=VT_MA + VT_RUN))
        synth, v = float(synth), float(v)
        if not (synth == synth and synth > 0 and v == v):
            return
        if st["synth_open"] is None:
            st["synth_open"] = synth
        if st["v_open"] is None:
            st["v_open"] = v
        st["synth_lo"] = synth if st["synth_lo"] is None else min(st["synth_lo"], synth)
        st["synth_hi"] = synth if st["synth_hi"] is None else max(st["synth_hi"], synth)
        st["last_synth_range_pos"] = (((synth - st["synth_lo"]) / (st["synth_hi"] - st["synth_lo"]))
                                      if st["synth_hi"] > st["synth_lo"] else None)
        st["v_lo"] = v if st["v_lo"] is None else min(st["v_lo"], v)
        st["v_hi"] = v if st["v_hi"] is None else max(st["v_hi"], v)
        st["last_v_pct"] = (v / st["v_open"] - 1.0) * 100.0
        st["last_range_pos"] = ((v - st["v_lo"]) / (st["v_hi"] - st["v_lo"])) if st["v_hi"] > st["v_lo"] else None
        vt = None if vt is None or vt != vt else float(vt)         # NaN = not known yet
        st["vt_hist"].append(vt)                                   # THIS point included: the MA and the run both end on it
        st["last_vt"] = vt
        st["last_synth"], st["last_v"] = synth, v

    def vt_trend_ok(st):
        """Filter 4: VT above its trailing VT_MA-point mean on this point AND on each of the VT_RUN points before it. The mean for
        a point is over the VT_MA points ending at it (itself included). Needs VT_MA + VT_RUN consecutive KNOWN values."""
        hist = list(st["vt_hist"])
        need = VT_MA + VT_RUN
        if len(hist) < need or any(h is None for h in hist[-need:]):
            return False
        h = hist[-need:]
        for k in range(VT_RUN + 1):                                # k = 0 is this point, k = VT_RUN the earliest checked
            end = len(h) - k
            if not h[end - 1] > sum(h[end - VT_MA:end]) / VT_MA:
                return False
        return True

    def backfill_straddle():
        """straddle_series' points published today BEFORE this paste, so the open / ranges / VT history start at the session open."""
        table = current().tables.get("straddle_series")
        if table is None:
            return
        has_vt[0] = "VT" in list(getattr(table, "column_names", []) or [])
        if not has_vt[0]:
            print(f"{STRATEGY}: straddle_series has no VT column, so NOTHING will be entered. Restart it with "
                  f"straddle_start({STRADDLE_N}, vt=True), after vt_refresh().")
        from deephaven.pandas import to_pandas
        cols = ["Time", "Symbol", "Expiry", "Synthetic", "V"] + (["VT"] if has_vt[0] else [])
        with exec_ctx:
            df = to_pandas(table.view(cols))
        if df.empty:
            return
        df["__key"] = list(zip(df["Symbol"].astype(str), df["Expiry"].astype(str)))
        df = df[df["__key"].isin(set(key_of))].sort_values("Time")
        if df.empty:
            return
        vts = df["VT"] if has_vt[0] else [None] * len(df)
        for sym, exp, synth, v, vt in zip(df["Symbol"], df["Expiry"], df["Synthetic"], df["V"], vts):
            name = key_of.get((str(sym), str(exp)))
            if name:
                update_tracking(name, synth, v, vt)
        print(f"{STRATEGY}: backfilled {len(df)} straddle_series point(s) from earlier today")

    def on_straddle(update, is_replay):
        cols = ["Time", "Symbol", "Expiry", "Synthetic", "V"] + (["VT"] if has_vt[0] else [])
        ch = update.added(cols)
        if ch is not None:
            vts = ch["VT"] if has_vt[0] else [None] * len(ch["Symbol"])
            for sym, exp, synth, v, vt in zip(ch["Symbol"], ch["Expiry"], ch["Synthetic"], ch["V"], vts):
                name = key_of.get((str(sym), str(exp)))
                if name is None:
                    continue
                update_tracking(name, synth, v, vt)
                check_entry(name)
        if past_exit() and not stopping:
            stopping.append(True)
            threading.Thread(target=time_stop, name=f"{STRATEGY}-time-exit", daemon=True).start()

    def check_entry(name):
        st = state[name]
        day = day_now()
        if any(s2["position"] is not None for s2 in state.values()) or pending_entry:   # one position at a time
            return
        if not in_window() or not algo_sending(STRATEGY):
            return
        if MAX_ENTRIES_PER_DAY is not None and day["entries"] >= MAX_ENTRIES_PER_DAY:
            return
        if STOP_DAY_ON_PROFIT and day["won"]:
            return
        if time.time() - last_fail.get(name, 0.0) < FAIL_COOLDOWN_S:
            return
        dte = dte_of(name)
        if dte is None or dte not in ONLY_DTE:
            count(f"refused by DTE {dte}")
            return
        if not (st.get("last_synth_range_pos") is not None and st["last_synth_range_pos"] <= SYNTH_RANGE_MAX):
            return                                                          # 1. the Synthetic is low in its day
        if not (st.get("last_range_pos") is not None and st["last_range_pos"] >= V_RANGE_MIN):
            return                                                          # 2. V is high in its day
        vt = st.get("last_vt")
        if vt is None:
            count("refused by VT (not known)")
            return
        if not vt > VT_MIN:
            count(f"refused by VT (not above {VT_MIN})")                    # gate: vol must be being BID
            return
        if not vt_trend_ok(st):
            count(f"refused by the VT trend (needs {VT_RUN + 1} points above their {VT_MA}-point mean)")
            return                                                          # 4.
        count("looked at")
        try:
            with exec_ctx:
                r_v = absolute("v", V_LEVEL, name, V_CYCLES, ref="open")
        except Exception as e:
            count("ranking errors")
            print(f"{name}: the ranking of the earlier sessions is not available ({e}); no trade this time")
            return
        if r_v.n_valid < V_MIN_SESSIONS:
            count("refused by own days (too few sessions)")
            return
        if r_v[1] < 0 or not (r_v.pctile > PCTILE_MIN):
            count("refused by own days (V)")                                # 3. V must be RISING faster than usual for this minute
            return
        if arm_entry(name):
            count("armed")
            print(f"{name}: signal (DTE {dte}, VT {vt:.3f}, Synthetic {st['last_synth_range_pos']:.2f} and V "
                  f"{st['last_range_pos']:.2f} of today's range, V percentile {r_v.pctile:.0f} of {r_v.n_valid} sessions); "
                  f"waiting up to {SPREAD_WAIT_S}s for BOTH wings' spreads")

    # ---- the orders (24's, unchanged) -----------------------------------------------------------------------------------------------
    def limit_order(token, side, qty, price):
        return {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty), "PRICE": int(price)}

    def send_place(pf, token, side, qty, price):
        """The one subscribe that starts a LimitOrder instance. QTY on the wire is LOTS."""
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "subscribe", limit_order(token, side, qty, price), user=USER, client=STRATEGY)

    def send_modify(pf, qty, price):
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "apply", {"QTY": int(qty), "PRICE": int(price), "MAX_TRIES": ENGINE["MAX_TRIES"]}, user=USER, client=STRATEGY)

    def send_cancel(pf):
        svc = current().get("nats") or NO_SERVICE
        return svc.pause(pf, user=USER, client=STRATEGY)

    def divisor_of(token):
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    _lots = {}
    _lot_src = [""]

    def lot_of(token):
        """The contract's LOT SIZE from the master (100 for SPXW), 0 when not known. Used for CASH figures and as a cross-check on
        the measured fill unit -- NOT as the divisor of fills (see lots_filled)."""
        token = int(token)
        if not _lots:
            try:
                opt = current().master.opt
                _lots.update(zip(opt["Token"].astype("int64").tolist(),
                                 [int(x) if x == x and x >= 1 else 0 for x in opt["lot"].tolist()]))
                known = sum(1 for v in _lots.values() if v > 0)
                _lot_src[0] = f"master ({known} of {len(_lots)} option rows have a LotSize)"
            except Exception as e:
                _lots[0] = 0
                _lot_src[0] = f"unavailable ({e})"
        return _lots.get(token, 0)

    fill_val = {}                                                  # pf -> [sum(qty * raw fill_price), sum(qty)] over OPENING fills

    def avg_fill(pf, token):
        v = fill_val.get(pf)
        if not v or v[1] <= 0:
            return None
        div = divisor_of(token)
        return (v[0] / v[1]) / div if div else None

    def lots_filled(pf, token):
        """A portfolio's confirmed fills AS LOTS. The unit fills arrive in is MEASURED per portfolio by learn_unit() -- this engine
        has been seen reporting both lots and exchange quantity on adjacent SPXW strikes (see 24 and CLAUDE.md rule 4). Until
        measured the factor is 1, which can only UNDER-state what is open. leg_open_qty() also clamps to the lots ordered."""
        raw = filled.get(pf, 0)
        unit = pf_unit.get(pf) or 1
        return int(raw // unit) if unit > 1 else raw

    _said_lots = set()

    def learn_unit(pf, ovol):
        o, want = int(ovol or 0), pf_ordered.get(pf, 0)
        if pf in _said_lots or o <= 0 or want <= 0:
            return
        _said_lots.add(pf)
        lot = lot_of(pf_token.get(pf, 0))
        unit, rem = divmod(o, want)
        if rem or unit < 1:
            print(f"{STRATEGY}: *** PF {pf} original_volume {o} is not a whole multiple of the {want} lot(s) ordered, so the fill unit "
                  f"cannot be worked out. Fills are taken at face value and every exit is clamped to the lots ordered, but CHECK "
                  f"THIS POSITION BY HAND. ***")
            return
        pf_unit[pf] = unit
        if unit not in (1, lot):
            print(f"{STRATEGY}: *** PF {pf} is counting {unit} quantity per lot (original_volume {o} / {want} lot(s)), neither 1 nor "
                  f"the master's lot size of {lot or 'unknown'}. Exits are sized on {unit}; check it by hand. ***")

    def best_price(token, order_side):
        b, a = best.get(token, (0, 0))
        return a if order_side == 1 else b

    def spread_ok(token, order_side):
        ref = best_price(token, order_side)
        ltp = last_tick.get(token, 0)
        div = divisor_of(token)
        if ref <= 0 or ltp <= 0 or not div:
            return False
        return abs(ref - ltp) / float(div) <= SPREAD_MAX

    live = set()
    at_limit_said = []
    timers = set()

    def pf_state(pf):
        try:
            return current().get("nats").states.get(USER, pf)
        except Exception:
            return None

    def later(fn, *args):
        """fn(*args) UNSUB_AFTER_S from now, on a timer THIS script can cancel, and only while THIS paste is still the one running."""
        delay = UNSUB_AFTER_S if UNSUB_AFTER_S is not None else 60.0

        def fire():
            timers.discard(timer)
            if current() is not my_app or my_app.get(STRATEGY) is not my_run:
                return
            fn(*args)

        timer = threading.Timer(delay, fire)
        timer.daemon = True
        timers.add(timer)
        timer.start()
        return timer

    def release(pf, token):
        try:
            svc = current().get("nats") or NO_SERVICE
            fut = svc.unsubscribe(pf, token, user=USER, client=STRATEGY)
            fut.add_done_callback(lambda f: (live.discard(pf), at_limit_said.clear()))
            return fut
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); it keeps its slot until the stop")

    def slot_of(token):
        if token not in next_slot:
            try:
                pf_track(STRATEGY, [int(token)], slots=100)
            except Exception as e:
                print(f"{STRATEGY}: token {token} could not be added to the book ({e})")
            next_slot[token] = 0
        return next_slot[token]

    def legs(pos):
        """All three legs, in CLOSE order: the body is bought back first, so a failed later send leaves long puts, never a short."""
        return tuple((w, pos[w]) for w in LEGS)

    def fly_value(pos):
        """What ONE fly is worth now: upper + lower - 2 x body, from the latest ticks. None while any leg has no price."""
        u, b, l = (last_px.get(pos[w]["token"]) for w in ("upper", "body", "lower"))
        return None if not (u and b and l) else u + l - 2.0 * b

    def exit_reason(pos, move):
        """`move` is the fly's P&L as a % of the DEBIT. Hard stop at -STOP_PCT until the trail has armed; once the move has reached
        +TRAIL_TRIGGER_PCT there is no target, only a floor TRAIL_DROP_PCT (of the debit) under the best move seen."""
        pos["peak"] = move if pos.get("peak") is None else max(pos["peak"], move)
        if TRAIL_TRIGGER_PCT is not None and pos["peak"] >= TRAIL_TRIGGER_PCT:
            if not pos["trailing"]:
                pos["trailing"] = True
                print(f"{pos['name']}: up {move:+.1f}% of the debit -- the trailing stop is armed (floor {pos['peak'] - TRAIL_DROP_PCT:+.1f}%)")
        if pos["trailing"]:
            if move <= pos["peak"] - TRAIL_DROP_PCT:
                return f"trail {move:+.1f}% (peak {pos['peak']:+.1f}%, floor {pos['peak'] - TRAIL_DROP_PCT:+.1f}%)"
        elif STOP_PCT is not None and move <= -STOP_PCT:
            return f"stop-loss {move:+.1f}%"
        return None

    def manage_exit(name):
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open" or not pos.get("debit"):
            return
        val = fly_value(pos)
        if val is None:
            return
        why = exit_reason(pos, 100.0 * (val - pos["debit"]) / pos["debit"])
        if why is not None:
            leave(name, why)

    def untrack_tokens(*tokens):
        for tok in tokens:
            leg_of.pop(tok, None)
            last_px.pop(tok, None)
            last_tick.pop(tok, None)
            best.pop(tok, None)
            tick_track(tok, False)

    def untrack_legs(pos):
        untrack_tokens(*(leg["token"] for _, leg in legs(pos)))

    # ---- entry ----------------------------------------------------------------------------------------------------------------------
    def arm_entry(name):
        legs_ = pick_legs(name)
        if legs_ is None:
            print(f"{name}: could not pick the PE strikes right now (no Synthetic/V, or not {state[name]['wing']} strikes either "
                  f"side of the body), no trade")
            last_fail[name] = time.time()
            return False
        pending_entry[name] = {"legs": legs_, "deadline": time.time() + SPREAD_WAIT_S, "spot": float(state[name]["last_synth"])}
        for w in LEGS:
            tok = legs_[f"{w}_token"]
            leg_of[tok] = (name, w)
            tick_track(tok, True)
        return True

    def drop_entry(name, why):
        p = pending_entry.pop(name, None)
        if p is None:
            return
        untrack_tokens(*(p["legs"][f"{w}_token"] for w in LEGS))
        count(why)
        print(f"{name}: {why}, no trade this signal")

    def entry_spreads_ok(p):
        """Both WINGS tight enough to buy (side 1, against the ask). The body is not sent until the wings have filled, so its spread
        gets its own gate in pump_pending() when its turn comes."""
        return all(spread_ok(p["legs"][f"{w}_token"], 1) for w in WINGS)

    def new_leg(token, side, qty, strike):
        return {"token": token, "pf": None, "side": side, "qty": qty, "ordered": qty, "entry": None, "strike": strike,
                "closed": 0, "ok": None, "done": False, "sent": False, "final": False, "exit_pf": None, "exit_qty": 0}

    def fire_entry(name):
        """STAGE ONE: BUY both wings, nothing else. The body is sold only once BOTH wings' fills are confirmed (wings_ready)."""
        p = pending_entry.pop(name, None)
        if p is None:
            return
        L = p["legs"]
        toks = [L[f"{w}_token"] for w in LEGS]
        if len(live) + 3 > MAX_PORTFOLIOS:                         # room for ALL THREE legs up front: legging in and then finding no
            if not at_limit_said:                                  # slot for the body is worse than not trading
                at_limit_said.append(True)
                print(f"{STRATEGY}: {len(live)} portfolios held (MAX_PORTFOLIOS {MAX_PORTFOLIOS}); no new entry until an exit has been "
                      f"unsubscribed")
            count("at the portfolio limit")
            untrack_tokens(*toks)
            return
        if any(slot_of(t) >= 100 for t in toks):
            print(f"{name}: all 100 portfolios of the day are used on one of the legs, no trade")
            untrack_tokens(*toks)
            return
        px = {w: last_px.get(L[f"{w}_token"]) for w in LEGS}
        if not all(px.values()):
            print(f"{name}: no feed price yet for one of the legs, no trade")
            untrack_tokens(*toks)
            return
        debit = px["upper"] + px["lower"] - 2.0 * px["body"]
        width = min(L["upper_strike"] - L["body_strike"], L["body_strike"] - L["lower_strike"])
        if not 0 < debit < width:
            print(f"{name}: the fly is quoted at {debit:+.2f} on a {width:g} pt wing -- "
                  + ("a credit, which a butterfly should never be: the quotes are wrong" if debit <= 0 else "at or above the most it can ever be worth")
                  + ", no trade")
            untrack_tokens(*toks)
            return
        st = state[name]
        qty = st["qty"]
        pos = {"name": name, "state": "legging", "debit": None, "quoted_debit": debit, "spot": p["spot"], "target": L["target"],
               "width": width, "trailing": False, "peak": None, "abort": None,
               "upper": new_leg(L["upper_token"], 1, qty, L["upper_strike"]),
               "body": new_leg(L["body_token"], 2, 2 * qty, L["body_strike"]),
               "lower": new_leg(L["lower_token"], 1, qty, L["lower_strike"])}
        assigned = {}
        for w in WINGS:
            a = pf_assign(STRATEGY, pos[w]["token"], pos[w]["token"], name=f"{name} {w} PE", slot=slot_of(pos[w]["token"]))
            if not a:
                print(f"{name}: no portfolio for the {w} wing, no trade")
                untrack_tokens(*toks)
                return
            next_slot[pos[w]["token"]] += 1
            assigned[w] = a["pf"]
        st["position"] = pos
        day_now()["entries"] += 1
        lot = lot_of(pos["body"]["token"])
        d = day_now()
        print(f"{name}: stage 1 of 2 -- BUY {qty} lot(s) each of the {pos['upper']['strike']:g} and {pos['lower']['strike']:g} PE "
              f"(PF {assigned['upper']} / {assigned['lower']}). The {pos['body']['strike']:g} PE x{2 * qty} is SOLD only once BOTH "
              f"have FILLED. Body target Synthetic {p['spot']:.0f} - V = {L['target']:.0f}; wings "
              f"{L['upper_strike'] - L['body_strike']:g} / {L['body_strike'] - L['lower_strike']:g} pts; quoted debit {debit:.2f}"
              + (f" = {debit * lot * qty:,.0f} at a lot size of {lot}" if lot > 1 else "")
              + f"; entry {d['entries']}" + ("" if MAX_ENTRIES_PER_DAY is None else f" of {MAX_ENTRIES_PER_DAY}") + " today")
        for w in WINGS:
            leg, pf = pos[w], assigned[w]
            leg["pf"], leg["sent"], leg["entry"] = pf, True, px[w]
            live.add(pf)
            pf_side[pf], pf_token[pf], pf_ordered[pf] = 1, leg["token"], qty
            price = best_price(leg["token"], 1)
            chase[pf] = {"token": leg["token"], "side": 1, "qty": qty, "price": price, "tries": 0, "kind": "entry",
                         "last": time.time(), "forced": False}
            send_place(pf, leg["token"], 1, qty, price).add_done_callback(lambda f, n=name, w_=w: settled_entry(n, w_, f))

    def abort_wings(name, why):
        """Stage one will not complete: cancel whatever wing is still resting. Each wing becomes FINAL with what it really filled
        (now, if nothing is resting; else at its release timer), and wings_ready() then closes whatever was bought."""
        pos = state[name]["position"]
        if pos is None or pos["body"]["sent"]:
            return
        if pos["abort"] is None:
            pos["abort"] = why
            print(f"{name}: {why} -- the body will NOT be sold; any wing that filled is closed")
        for w in WINGS:
            leg = pos[w]
            if leg["final"] or leg["pf"] is None:
                continue
            if leg["pf"] in chase:
                chase.pop(leg["pf"], None)
                send_cancel(leg["pf"])
        wings_ready(name)

    def wings_ready(name):
        """Once BOTH wings are final: arm the body at 2 x the SMALLER wing fill -- or, if stage one was aborted or a wing got
        nothing, close what is held instead."""
        pos = state[name]["position"]
        if pos is None or pos["body"]["sent"] or name in pending_body or pos["state"] != "legging":
            return
        if not all(pos[w]["final"] for w in WINGS):
            return
        got = {w: lots_filled(pos[w]["pf"], pos[w]["token"]) if pos[w]["pf"] is not None else 0 for w in WINGS}
        n = min(got.values())
        if pos["abort"] is not None or n <= 0:
            pos["body"]["done"] = True                             # never sent
            if not any(got.values()):
                state[name]["position"] = None
                untrack_legs(pos)
                last_fail[name] = time.time()
                print(f"{name}: no wing filled; nothing is open")
                return
            pos["state"] = "open"
            leave(name, pos["abort"] or "a wing never filled; the other is held alone and is closed", urgent=True)
            return
        if got["upper"] != got["lower"]:
            print(f"{name}: the wings filled {got['upper']} / {got['lower']} lot(s); the body is sized to the smaller ({n}), the extra "
                  f"long put is held with the position and closed with it")
        pos["body"]["qty"] = pos["body"]["ordered"] = 2 * n
        pending_body[name] = {"qty": 2 * n, "deadline": time.time() + SPREAD_WAIT_S}
        print(f"{name}: both wings have filled; now selling {2 * n} x the {pos['body']['strike']:g} PE against them (waiting up to "
              f"{SPREAD_WAIT_S}s for its spread, then forced)")
        pump_pending()

    def fire_body(name, forced=False):
        """STAGE TWO: SELL the body against wings that are already held. Forced at its deadline rather than dropped. The one thing
        that stops it: the fly would cost at least its wing width -- a structure that cannot make money -- so the wings are unwound."""
        p = pending_body.pop(name, None)
        if p is None:
            return
        pos = state[name]["position"]
        if pos is None or pos["body"]["sent"]:
            return
        leg = pos["body"]
        qty = p["qty"]
        body_px = last_px.get(leg["token"])
        u_px = avg_fill(pos["upper"]["pf"], pos["upper"]["token"]) or pos["upper"]["entry"]
        l_px = avg_fill(pos["lower"]["pf"], pos["lower"]["token"]) or pos["lower"]["entry"]
        debit = (u_px + l_px - 2.0 * body_px) if (body_px and u_px and l_px) else None
        if debit is not None and debit >= pos["width"]:
            count("body refused (debit >= wing)")
            print(f"{name}: selling the body now would make the fly cost {debit:.2f} on a {pos['width']:g} pt wing -- at or above "
                  f"the most it can be worth. The body is NOT sent; the wings are closed instead.")
            pos["state"] = "open"
            leg["done"] = True
            leave(name, "the fly would cost more than it can pay", urgent=True)
            return
        a = pf_assign(STRATEGY, leg["token"], leg["token"], name=f"{name} body PE", slot=slot_of(leg["token"]))
        if not a:
            print(f"{name}: no portfolio for the body; the wings are closed rather than held alone")
            pos["state"] = "open"
            leg["done"] = True
            leave(name, "no portfolio for the body", urgent=True)
            return
        next_slot[leg["token"]] += 1
        pf = a["pf"]
        leg["pf"], leg["sent"], leg["ordered"], leg["entry"] = pf, True, qty, body_px
        pos["debit"] = debit if debit is not None else pos["quoted_debit"]
        live.add(pf)
        pf_side[pf], pf_token[pf], pf_ordered[pf] = 2, leg["token"], qty
        price = best_price(leg["token"], 2)
        chase[pf] = {"token": leg["token"], "side": 2, "qty": qty, "price": price, "tries": 0, "kind": "entry",
                     "last": time.time(), "forced": bool(forced)}
        print(f"{name}: stage 2 of 2 -- SELL {qty} lot(s) {leg['strike']:g} PE at {price} on PF {pf}"
              f"{' (forced, its spread never tightened)' if forced else ''}; debit {pos['debit']:.2f} per fly")
        send_place(pf, leg["token"], 2, qty, price).add_done_callback(lambda f, n=name: settled_entry(n, "body", f))

    def settled_entry(name, which, future):
        """One entry leg's own pf answered (NATS thread). An ack only says the order is WORKING."""
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        pos = state[name]["position"]
        if pos is None:
            return
        leg = pos[which]
        leg["ok"] = ok
        if ok:
            later(release_entry, name, which, leg["pf"], leg["token"], leg["qty"], 1)
            if which == "body":
                pos["state"] = "open"                              # all three legs are working: the tick exits may act from here
            return
        print(f"{name}: {which} leg entry FAILED ({why})")
        live.discard(leg["pf"])
        chase.pop(leg["pf"], None)
        last_fail[name] = time.time()
        if which in WINGS:
            leg["final"] = True                                    # it holds nothing
            abort_wings(name, f"the {which} wing's entry was refused")
            return
        pos["state"] = "open"                                      # the BODY was refused: the wings are held alone -- close them
        leg["done"] = True
        leave(name, "the body's entry was refused; the wings are held alone and are closed", urgent=True)

    def release_entry(name, which, pf, token, qty, attempt=1):
        """An ENTRY portfolio, UNSUB_AFTER_S after its ack: let go once it has filled; while short, wait again (up to
        EXIT_SETTLE_TRIES), then cancel the rest and keep what really filled. A wing's settlement is what arms the body."""
        got = lots_filled(pf, token)
        pos = state[name]["position"]
        if pos is None or pos[which]["pf"] != pf:
            chase.pop(pf, None)
            release(pf, token)
            return
        leg = pos[which]
        aborting = which in WINGS and pos["abort"] is not None
        if got < qty and attempt < EXIT_SETTLE_TRIES and not aborting:
            print(f"{name}: {which} entry PF {pf} has filled {got} of {qty}; waiting before its unsubscribe ({attempt} of {EXIT_SETTLE_TRIES})")
            later(release_entry, name, which, pf, token, qty, attempt + 1)
            return
        if got < qty:
            chase.pop(pf, None)
            send_cancel(pf)
        else:
            chase.pop(pf, None)
        release(pf, token)
        if which in WINGS:
            if not leg["final"]:
                leg["final"] = True
                if got < qty:
                    print(f"{name}: {which} wing PF {pf} filled {got} of {qty} lot(s); the rest is cancelled")
                if got <= 0 and pos["abort"] is None:
                    abort_wings(name, f"the {which} wing never filled")
                else:
                    wings_ready(name)
            return
        if got <= 0:                                               # the body never filled: the wings alone are held -- close them
            print(f"{name}: body PF {pf} never filled after {EXIT_SETTLE_TRIES} waits; cancelled")
            leg["done"] = True
            pos["state"] = "open"
            leave(name, "the body never filled; the wings are held alone and are closed", urgent=True)
            return
        if got < qty:
            leg["qty"] = got                                       # fewer shorts than wings: still fully covered, just a different shape
            print(f"{name}: body PF {pf} filled {got} of {qty} lot(s); the rest is cancelled. Every short is still covered by the wings.")
        settle_entry(name)

    def settle_entry(name):
        """All three legs filled: the DEBIT every exit is measured against becomes the one the fills really went through at."""
        pos = state[name]["position"]
        if pos is None or pos.get("settled"):
            return
        px = {w: avg_fill(pos[w]["pf"], pos[w]["token"]) if pos[w]["pf"] is not None else None for w in LEGS}
        if not all(px.values()):
            return
        pos["settled"] = True
        was = pos.get("debit") or pos.get("quoted_debit")
        for w in LEGS:
            pos[w]["entry"] = px[w]
        pos["debit"] = px["upper"] + px["lower"] - 2.0 * px["body"]
        lot = lot_of(pos["body"]["token"]) or 1
        nfly = min(pos["upper"]["qty"], pos["lower"]["qty"])
        print(f"{name}: all legs filled -- bought {pos['upper']['strike']:g} at {px['upper']:.2f} and {pos['lower']['strike']:g} at "
              f"{px['lower']:.2f}, sold {pos['body']['strike']:g} at {px['body']:.2f}: the REAL debit is {pos['debit']:.2f}"
              + (f" (quoted {was:.2f})" if was else "")
              + (f" = {pos['debit'] * lot * nfly:,.0f} at risk" if lot > 1 else "")
              + (f". Stop at -{STOP_PCT:g}%" if STOP_PCT is not None else ". No hard stop")
              + (f", trail arms at +{TRAIL_TRIGGER_PCT:g}% and gives back {TRAIL_DROP_PCT:g}%." if TRAIL_TRIGGER_PCT is not None else "."))
        if pos["debit"] <= 0 or pos["debit"] >= pos["width"]:
            print(f"{name}: WARNING -- the fly actually opened at {pos['debit']:+.2f} on a {pos['width']:g} pt wing, outside 0..width. "
                  f"Its %-of-debit exits are meaningless: consider fly_us_exit_all().")

    # ---- exit: a NEW portfolio per leg, opposite side, spread-gated then forced (24's) ----------------------------------------------
    def leg_open_qty(leg):
        """What of this leg is really open, IN LOTS, CLAMPED to what was ordered -- the guard that stops a mis-measured fill unit
        from ever multiplying a close. Keep it."""
        if leg["pf"] is None:
            return 0
        got = lots_filled(leg["pf"], leg["token"]) - leg.get("closed", 0)
        return max(0, min(got, leg["ordered"] - leg.get("closed", 0)))

    def leave(name, why, urgent=False):
        pos = state[name]["position"]
        if pos is None or pos["state"] not in ("open", "legging"):
            return
        if name in pending_exit:
            return
        pending_body.pop(name, None)                               # whatever happens now, the body is not going out any more
        if not pos["body"]["sent"]:
            for w in WINGS:                                        # a wing still resting must not fill after its close is sized
                leg = pos[w]
                if leg["pf"] in chase and chase[leg["pf"]]["kind"] == "entry":
                    chase.pop(leg["pf"], None)
                    send_cancel(leg["pf"])
        bad = False
        for which, leg in legs(pos):
            if leg["pf"] is None:
                leg["done"] = True
                continue
            st_pf = pf_state(leg["pf"])
            if st_pf is not None and st_pf.squared:
                print(f"{name}: {why}, but {which} PF {leg['pf']} was squared up by {st_pf.by}; that leg is dropped")
                leg["done"] = True
            if not leg["done"] and leg_open_qty(leg) <= 0:
                leg["done"] = True
            if not leg["done"]:
                bad = True
        if not bad:
            state[name]["position"] = None
            untrack_legs(pos)
            print(f"{name}: {why}; nothing confirmed open on any leg")
            return
        pos["state"] = "exiting"
        val, debit = fly_value(pos), pos.get("debit")
        if STOP_DAY_ON_PROFIT and val is not None and debit and val - debit > 0:
            day_now()["won"] = True
            print(f"{STRATEGY}: {name} is closing in profit -- no more entries today (STOP_DAY_ON_PROFIT)")
        print(f"{name}: {why}, closing ("
              + ("only wings held, no fly" if not debit else f"debit {debit:.2f}, worth "
                 + ("unknown" if val is None else f"{val:.2f} now, {100.0 * (val - debit) / debit:+.1f}%"))
              + ")")
        pending_exit[name] = {"why": why, "deadline": time.time() + (0.0 if urgent else SPREAD_WAIT_S), "urgent": bool(urgent)}
        if urgent:
            pump_pending()

    def exit_spreads_ok(pos):
        return all(spread_ok(leg["token"], 1 if leg["side"] == 2 else 2)
                   for _, leg in legs(pos) if not leg["done"] and leg["exit_pf"] is None)

    def fire_exit(name, forced=False):
        pos = state[name]["position"]
        if pos is None:
            pending_exit.pop(name, None)
            return
        for which, leg in legs(pos):                               # the BODY is bought back FIRST
            if leg["done"] or leg["exit_pf"] is not None:
                continue
            qty = leg_open_qty(leg)
            if qty <= 0:
                leg["done"] = True
                continue
            closing_side = 1 if leg["side"] == 2 else 2
            price = best_price(leg["token"], closing_side)
            if price <= 0:
                pending_exit[name] = {"why": "no quote yet", "deadline": time.time() + SPREAD_WAIT_S, "urgent": True}
                return
            a = pf_assign(STRATEGY, leg["token"], leg["token"], name=f"{name} {which} PE exit", slot=slot_of(leg["token"]))
            if not a:
                pending_exit[name] = {"why": "no portfolio yet", "deadline": time.time() + SPREAD_WAIT_S, "urgent": True}
                return
            next_slot[leg["token"]] += 1
            pf = a["pf"]
            live.add(pf)
            pf_side[pf], pf_token[pf], pf_ordered[pf] = closing_side, leg["token"], qty
            leg["exit_pf"], leg["exit_qty"] = pf, qty
            chase[pf] = {"token": leg["token"], "side": closing_side, "qty": qty, "price": price, "tries": 0,
                         "kind": "exit", "last": time.time(), "forced": bool(forced)}
            print(f"{name}: closing {qty} of the {which} {leg['strike']:g} PE ({'BUY' if closing_side == 1 else 'SELL'}) on NEW PF "
                  f"{pf} at {price}{' (forced, spread never tightened)' if forced else ''}")
            send_place(pf, leg["token"], closing_side, qty, price).add_done_callback(
                lambda f, n=name, w=which, p=pf, q=qty: settled_exit(n, w, p, f, q))
        pending_exit.pop(name, None)
        legs_closed(name)

    def settled_exit(name, which, pf, future, qty=0):
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        pos = state[name]["position"]
        if ok:
            if pos is not None:
                pos["state"] = "exiting"
            later(release_exit, name, which, pf, qty, 1)
            return
        live.discard(pf)
        chase.pop(pf, None)
        if pos is not None:
            pos[which]["exit_pf"], pos[which]["exit_qty"] = None, 0
            pos["state"] = "open"
        print(f"{name}: {which} leg exit FAILED ({why}); still open, it is armed again")

    def release_exit(name, which, pf, qty, attempt=1):
        token = pf_token.get(pf)
        got = lots_filled(pf, token) if token is not None else filled.get(pf, 0)
        pos = state[name]["position"]
        if pos is None or (pos[which]["done"] and pos[which]["exit_pf"] is None):
            if UNSUB_AFTER_S is None:
                live.discard(pf)
            elif token is not None:
                release(pf, token)
            return
        leg = pos[which]
        if qty <= 0 or got >= qty:
            leg["closed"] = leg.get("closed", 0) + got
            leg["done"], leg["exit_pf"] = True, None
            if UNSUB_AFTER_S is None:
                live.discard(pf)
            elif token is not None:
                release(pf, token)
            legs_closed(name)
            return
        if attempt < EXIT_SETTLE_TRIES:
            print(f"{name}: {which} exit PF {pf} has filled {got} of {qty}; waiting before its unsubscribe ({attempt} of {EXIT_SETTLE_TRIES})")
            later(release_exit, name, which, pf, qty, attempt + 1)
            return
        chase.pop(pf, None)
        send_cancel(pf)
        if UNSUB_AFTER_S is None:
            live.discard(pf)
        elif token is not None:
            release(pf, token)
        leg["closed"] = leg.get("closed", 0) + got
        leg["exit_pf"], leg["exit_qty"] = None, 0
        pos["state"] = "open"
        print(f"{name}: {which} exit PF {pf} filled only {got} of {qty} after {EXIT_SETTLE_TRIES} waits; {qty - got} is STILL OPEN "
              f"and will be exited again")
        leave(name, f"re-exit of the {which} leg")                 # the close was already decided: send the rest again now, rather
                                                                   # than wait for a stop/trail that may not fire a second time

    def legs_closed(name):
        pos = state[name]["position"]
        if pos is None or not all(leg["done"] for _, leg in legs(pos)):
            return
        state[name]["position"] = None
        untrack_legs(pos)
        pending_exit.pop(name, None)
        print(f"{name}: every leg is closed; flat")

    # ---- the chase (24's) -----------------------------------------------------------------------------------------------------------
    def chase_check(pf):
        c = chase.get(pf)
        if c is None:
            return
        if time.time() - c["last"] < CHASE_EVERY_S:
            return
        st_pf = pf_state(pf)
        if st_pf is not None and (st_pf.paused or st_pf.squared):
            chase.pop(pf, None)
            print(f"{STRATEGY}: PF {pf} {'squared up' if st_pf.squared else 'paused'} by {st_pf.by}; chase stopped")
            return
        if lots_filled(pf, c["token"]) >= c["qty"]:
            chase.pop(pf, None)
            return
        if c["tries"] >= CHASE_TRIES:
            chase.pop(pf, None)
            send_cancel(pf)
            print(f"{STRATEGY}: PF {pf} {c['kind']} chase used up {CHASE_TRIES} tries, cancelled (filled "
                  f"{lots_filled(pf, c['token'])} of {c['qty']} lot(s))")
            return
        if not spread_ok(c["token"], c["side"]) and not c["forced"]:
            return
        price = best_price(c["token"], c["side"])
        if price == c["price"] or price <= 0:
            return
        send_modify(pf, c["qty"], price)
        c["price"] = price
        c["tries"] += 1
        c["last"] = time.time()

    def pump_pending():
        for name, p in list(pending_entry.items()):                # stage 1: both wings, dropped if their spreads never tighten
            if not (in_window() and algo_sending(STRATEGY)):
                drop_entry(name, "the window closed or sending went OFF while waiting for the spread")
            elif entry_spreads_ok(p):
                fire_entry(name)
            elif time.time() >= p["deadline"]:
                drop_entry(name, "the wings' spreads never tightened")
        for name, p in list(pending_body.items()):                 # stage 2: the body, FORCED at its deadline
            pos = state[name]["position"]
            if pos is None:
                pending_body.pop(name, None)
            elif spread_ok(pos["body"]["token"], 2):
                fire_body(name)
            elif time.time() >= p["deadline"]:
                fire_body(name, forced=True)
        for name, px in list(pending_exit.items()):
            pos = state[name]["position"]
            if pos is None:
                pending_exit.pop(name, None)
                continue
            if px.get("urgent") or exit_spreads_ok(pos):
                fire_exit(name, forced=bool(px.get("urgent")))
            elif time.time() >= px["deadline"]:
                fire_exit(name, forced=True)
        for pf in list(chase):
            chase_check(pf)

    # ---- the ticks (24's) -----------------------------------------------------------------------------------------------------------
    tick_state = []

    def on_tick(update, is_replay):
        touched = set()
        for ch in (update.added(["token", "ltp", "b0p", "a0p"]), update.modified(["token", "ltp", "b0p", "a0p"])):
            if ch is None:
                continue
            for tok, ltp, b, a in zip(ch["token"], ch["ltp"], ch["b0p"], ch["a0p"]):
                tok = int(tok)
                if tok not in leg_of:
                    continue
                if ltp > 0:
                    last_tick[tok] = float(ltp)
                    div = divisor_of(tok)
                    if div:
                        last_px[tok] = float(ltp) / float(div)
                if b > 0 and a > 0:
                    best[tok] = (float(b), float(a))
                touched.add(leg_of[tok][0])
        pump_pending()
        for name in touched:
            manage_exit(name)

    tick_jobs = queue.Queue()

    def tick_worker():
        while True:
            item = tick_jobs.get()
            if item is None:
                return
            token, on = item
            if not tick_state:
                continue
            try:
                from deephaven import new_table
                from deephaven.column import int_col
                with exec_ctx:
                    (tick_state[0].add if on else tick_state[0].delete)(new_table([int_col("token", [token])]))
            except Exception as e:
                print(f"{STRATEGY}: token {token} could not be {'added' if on else 'removed'} ({e})")

    def tick_track(token, on):
        if tick_state:
            tick_jobs.put((int(token), bool(on)))

    def tick_start():
        feed = globals().get(FEED_TABLE)
        if feed is None:
            raise RuntimeError(f"no table {FEED_TABLE!r} in this session: start the feed before pasting this script")
        from deephaven import dtypes, input_table
        from deephaven.table_listener import listen
        keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
        ticks = feed.where_in(keys, "token").where("ltp > 0").view(["token", "ltp", "b0p", "a0p"])
        old = current().shared.setdefault("tick_handles", {}).pop(STRATEGY, None)
        if old is not None:
            old.stop()
        handle = listen(ticks, on_tick)
        current().shared["tick_handles"][STRATEGY] = handle
        old_jobs = current().shared.setdefault("tick_workers", {}).pop(STRATEGY, None)
        if old_jobs is not None:
            old_jobs.put(None)
        current().shared["tick_workers"][STRATEGY] = tick_jobs
        tick_state[:] = [keys, handle]
        threading.Thread(target=tick_worker, name=f"{STRATEGY}-tick-keys", daemon=True).start()
        print(f"{STRATEGY}: spread gate (SPREAD_MAX {SPREAD_MAX}) / chase ({CHASE_TRIES} tries every {CHASE_EVERY_S}s) / stop-trail "
              f"live on {FEED_TABLE}")

    def on_trade(update, is_replay):
        """orders_trade drives the legging and sizes every exit."""
        ch = update.added(["PF", "buy_sell", "fill_quantity", "fill_price", "original_volume"])
        if ch is None:
            return
        for wire_pf, bs, qty, px, ovol in zip(ch["PF"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"],
                                              ch["original_volume"]):
            pf = int(wire_pf) - USER * PF_PER_USER
            if pf not in pf_side:
                continue
            q = int(qty)
            opens = pf_side[pf]
            filled[pf] = filled.get(pf, 0) + (q if int(bs) == opens else -q)
            if int(bs) == opens and q > 0 and float(px) > 0:
                v = fill_val.setdefault(pf, [0.0, 0])
                v[0] += float(px) * q
                v[1] += q
            tok = pf_token.get(pf)
            if tok is not None:
                learn_unit(pf, ovol)                                # MUST precede `got`
            got = lots_filled(pf, tok) if tok is not None else filled[pf]
            c = chase.get(pf)
            if c is not None and got >= c["qty"] > 0:
                chase.pop(pf, None)
            for name, s in list(state.items()):
                pos = s["position"]
                if pos is None:
                    continue
                for w in WINGS:                                     # STAGE TWO is armed by BOTH wings' fills
                    leg = pos[w]
                    if leg["pf"] == pf and not leg["final"] and got >= leg["ordered"] > 0:
                        leg["final"] = True
                        wings_ready(name)
                if pos["body"]["pf"] == pf and pos["body"]["sent"] and got >= pos["body"]["ordered"] > 0:
                    settle_entry(name)
                pos = s["position"]
                if pos is None:
                    continue
                for which, leg in legs(pos):
                    if leg["exit_pf"] == pf and got >= leg.get("exit_qty", 0) > 0:
                        leg["closed"] = leg.get("closed", 0) + leg["exit_qty"]
                        leg["done"], leg["exit_pf"] = True, None
                        legs_closed(name)
                        if s["position"] is None:
                            break

    def start_trade_listener():
        from deephaven.table_listener import listen
        table = globals().get("orders_trade")
        if table is None:
            return None
        old = current().shared.setdefault("trade_handles", {}).pop(STRATEGY, None)
        if old is not None:
            old.stop()
        handle = listen(table, on_trade, do_replay=False)
        current().shared["trade_handles"][STRATEGY] = handle
        print(f"{STRATEGY}: following orders_trade -- the legging and every exit run on its confirmed fills")
        return handle

    def trade_listener_retry(attempt=1):
        if trade_listener[0] is not None:
            return
        try:
            trade_listener[0] = start_trade_listener()
        except Exception as e:
            print(f"{STRATEGY}: could not follow orders_trade ({e})")
        if trade_listener[0] is None:
            if attempt <= 60:
                t = threading.Timer(10.0, trade_listener_retry, (attempt + 1,))
                t.daemon = True
                t.start()
                if attempt == 1:
                    print(f"{STRATEGY}: orders_trade is not in the session yet -- the body can never be sold and nothing can be "
                          f"exited until it is; looked for every 10s")
            else:
                print(f"{STRATEGY}: orders_trade never arrived. Close any position from the console.")

    stopping = []

    def time_stop():
        print(f"{STRATEGY}: time exit {EXIT_AT:%H:%M}: closing every open position with limit orders (never a squareup), then stopping")
        try:
            stop()
        except Exception as e:
            print(f"{STRATEGY}: the time exit could not stop the automation ({e}); run fly_us_stop() by hand")

    # ---- by hand --------------------------------------------------------------------------------------------------------------------
    def exit_all():
        for name in list(state):
            pos = state[name]["position"]
            if pos is not None and pos["state"] == "legging" and not pos["body"]["sent"]:
                abort_wings(name, "exit_all")
            else:
                leave(name, "exit_all")

    def release_remaining():
        busy = set()
        for s in state.values():
            pos = s["position"]
            if pos is None:
                continue
            for _, leg in legs(pos):
                if leg["pf"] is not None:
                    busy.add(leg["pf"])
                if leg.get("exit_pf"):
                    busy.add(leg["exit_pf"])
        futures = []
        for pf in sorted(live - busy):
            if pf in chase:
                chase.pop(pf, None)
                send_cancel(pf)
            token = pf_token.get(pf)
            if token is None:
                continue
            fut = release(pf, token)
            if fut is not None:
                futures.append(fut)
        if futures:
            from concurrent.futures import wait as _wait
            _, pend = _wait(futures, timeout=15.0)
            if pend:
                print(f"{STRATEGY}: {len(pend)} of {len(futures)} unsubscribe(s) had not gone out after 15s; check the log and the console")
        if busy:
            print(f"{STRATEGY}: {len(busy)} portfolio(s) left subscribed because their leg is still open: "
                  + ", ".join(str(p) for p in sorted(busy)))

    def close_out(why):
        """Close everything with THIS script's limit-order exit, never a squareup. Runs BEFORE the listeners go."""
        def open_names():
            return [n for n, s in state.items() if s["position"] is not None]

        for name in list(pending_entry):
            drop_entry(name, f"{why}: the pending entry is dropped")
        for name in list(pending_body):
            pending_body.pop(name, None)
            print(f"{name}: {why}: the body is not sold; the wings already held are closed instead")
        if not open_names():
            return []
        print(f"{STRATEGY}: {why}: closing {len(open_names())} position(s) with limit orders (waiting up to {CLOSE_WAIT_S:g}s)")
        for name in open_names():
            pos = state[name]["position"]
            if pos is not None and pos["state"] == "legging":
                pos["state"] = "open"                              # close what is held now; do not wait for stage one to settle
            leave(name, why)
        wait_spread = min(SPREAD_WAIT_S, CLOSE_WAIT_S / 2.0)
        for px in pending_exit.values():
            px["deadline"] = min(px["deadline"], time.time() + wait_spread)
        deadline = time.time() + CLOSE_WAIT_S
        while time.time() < deadline and (open_names() or pending_exit) and current() is my_app and my_app.get(STRATEGY) is my_run:
            pump_pending()
            time.sleep(1.0)
        left = open_names()
        if left:
            print(f"{STRATEGY}: STILL OPEN after {CLOSE_WAIT_S:g}s: {', '.join(left)}. Nothing was squared up: close them from the "
                  f"console, or run fly_us_exit_all() again")
        return left

    def status():
        d = day_now()
        open_n = sum(1 for s in state.values() if s["position"] is not None)
        print(f"{STRATEGY}: sending {'ON' if algo_sending(STRATEGY) else 'OFF'}, {open_n} open position(s); {d['entries']}"
              + ("" if MAX_ENTRIES_PER_DAY is None else f"/{MAX_ENTRIES_PER_DAY}") + " entries today"
              + (", a trade closed green so the day is over" if d["won"] else "")
              + ("" if has_vt[0] else ", straddle_series has NO VT column so nothing can be entered")
              + ("" if trade_listener[0] is not None else ", orders_trade is NOT being followed"))
        for name, s in state.items():
            pos = s["position"]
            if pos is not None:
                val, debit = fly_value(pos), pos.get("debit")
                got = "/".join(str(lots_filled(pos[w]["pf"], pos[w]["token"])) if pos[w]["pf"] is not None else "-"
                               for w in ("upper", "body", "lower"))
                print(f"   {name:6} +{pos['upper']['strike']:g} -2x{pos['body']['strike']:g} +{pos['lower']['strike']:g} PE, filled {got}  "
                      + ("legging in" if not debit else
                         f"debit {debit:.2f} now " + ("?" if val is None else f"{val:.2f} ({100.0 * (val - debit) / debit:+.1f}%)")
                         + f" peak {pos['peak'] if pos['peak'] is not None else float('nan'):+.1f}%"
                         + (" TRAILING" if pos["trailing"] else ""))
                      + f"  PF {'/'.join(str(pos[w]['pf']) for w in ('upper', 'body', 'lower'))}  {pos['state']}")
            else:
                def _f(x):
                    return "-" if x is None else f"{x:.2f}"
                print(f"   {name:6} flat  DTE {dte_of(name)}  synth-range {_f(s.get('last_synth_range_pos'))} (<= {SYNTH_RANGE_MAX})  "
                      f"v-range {_f(s.get('last_range_pos'))} (>= {V_RANGE_MIN})  VT {_f(s.get('last_vt'))} (> {VT_MIN})  "
                      f"VT trend {'ok' if vt_trend_ok(s) else 'no'}")
        print(f"   waiting on spread: {len(pending_entry)} entry, {len(pending_body)} body, {len(pending_exit)} exit(s); chasing "
              f"{len(chase)} order(s)")
        print("   signals: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none yet"))

    try:
        absolute_warm("v", V_LEVEL, sorted(state), V_CYCLES, ref="open")
    except Exception as e:
        print(f"absolute(): the earlier sessions could not be preloaded ({e}); they are read at the first signal instead")
    try:
        backfill_straddle()
    except Exception as e:
        print(f"{STRATEGY}: the straddle_series backfill failed ({e}); tracking starts from the first live point instead")

    tick_start()
    straddle_listener = watch("straddle_series", on_straddle, owner=STRATEGY)
    trade_listener_retry()

    def stop():
        close_out("stop")
        for timer in list(timers):
            timer.cancel()
        timers.clear()
        release_remaining()
        straddle_listener.stop()
        if trade_listener[0] is not None:
            trade_listener[0].stop()
        if tick_state:
            tick_state[1].stop()
            tick_jobs.put(None)
        algo_stop(STRATEGY, unsubscribe=False)                     # NO squareup: every position was closed above with limit orders

    algo_on_close(STRATEGY, lambda: close_out("square up all"))
    shared = globals()
    shared["fly_us_status"], shared["fly_us_exit_all"], shared["fly_us_stop"] = status, exit_all, stop
    nats_send(True, client=STRATEGY)


run_fly_us()
