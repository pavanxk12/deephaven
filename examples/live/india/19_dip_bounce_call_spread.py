# INDIA "OVERSOLD BOUNCE" BULL CALL SPREAD + CrossOrder: a plain script (functions, no class). Paste in the India server's
# terminal after the services are up (init.py). It needs the straddle running WITH ITS VT COLUMNS -- straddle_start(0, vt=True),
# which the script sends itself, running vt_refresh() first to build the variance clock. If a straddle is already running
# WITHOUT the VT columns it is restarted with them (they cannot be added to a running series) -- and anything else that
# listens to straddle_series must then be pasted again, because the table is replaced. The script says so when it happens.
#
#   The idea          an underlying that has been sold off, with its straddle cheap and NOT being bid: buy the bounce with a BULL
#                     CALL SPREAD (defined risk -- the most it can lose is the net premium paid). Long CE one strike above the
#                     strike nearest the Synthetic, short CE three strikes above, same expiry, same lot count.
#   Where it reads    EVERY live filter is a column of `straddle_series` itself -- Synthetic, V and VT -- and the one historical
#                     filter ranks V against the SAVED straddle_<day>.parquet files. The candles are not read for the signal at
#                     all, and nor are they for the strikes: the legs are anchored on the same Synthetic the filters fired on.
#   The signal        on EVERY new straddle_series point (about once a minute), all three together:
#                       1. the Synthetic (the put-call-parity future) sits in the bottom SYNTH_RANGE_MAX (25%) of its own range
#                          so far today: (synth - today's low) / (today's high - today's low) <= 0.25
#                       2. V (the straddle's cost) sits in the bottom V_RANGE_MAX (25%) of ITS own range so far today
#                       3. V's % change from today's open ranks at or below PCTILE_MAX (50th percentile) against the same minute
#                          of the previous V_CYCLES (22) SAME-DTE sessions, and at least V_MIN_SESSIONS (11) of them had a usable
#                          value. V is priced off time to expiry, so the comparison is one day per expiry cycle -- the day of each
#                          whose DAYS TO EXPIRY is nearest today's (V_LEVEL="intradte") -- not 22 calendar days.
#   The gates         every one of these must hold as well:
#                       * inside the WINDOW, 09:20 to 14:30 India time (checked each minute, not just on a bar close)
#                       * at most MAX_ENTRIES_PER_DAY (3) entries in a day
#                       * STOP_DAY_ON_PROFIT: once any trade has closed in profit, the day is over -- nothing more is entered
#                       * VT is KNOWN and <= VT_MAX (1.00) on the entry bar. VT is V with its time decay removed, so above 1 is
#                         vol being BID -- the opposite of the dip this is trying to buy. VT is empty before 09:30, after the
#                         expiry-day cut-off, and whenever the straddle was started without vt=True: then nothing is entered.
#                       * the nearest OPTION expiry is not SKIP_DTE (0 or 6) calendar days away: 0 is expiry day itself, where V
#                         is all bid/ask floor, and 6 is the first day of a fresh weekly cycle
#                       * ONE position at a time, across every underlying
#   The exit          TICK-BASED, and the only exit there is: the SPREAD's combined P&L as a % of its net entry debit (long leg
#                     price - short leg price), recomputed on every price TICK of EITHER leg from the live feed (fo_market_data;
#                     the entry fill price comes from there too -- the CE legs have no candles). First to fire wins:
#                       target   +TARGET_PCT (50%)
#                       stop     -STOP_PCT (20%), watched until the trail arms
#                       trail    arms once the move has reached TRAIL_TRIGGER_PCT (25%), then closes at peak - TRAIL_DROP_PCT (10%)
#                     Then `squareup` on BOTH legs' portfolios, each unsubscribed UNSUB_AFTER_S seconds later.
#   The time exit     EXIT_AT (15:10 India time): the automation is stopped the way algo_stop does it (pause, square up, a minute
#                     later unsubscribe every portfolio, then the script stops). No entry is made after it.
#   The order         TWO NEW portfolios per trade (one per leg), each ONE `subscribe` with the CrossOrder fields:
#                     {"strategyname": "CrossOrder", "TOKEN": <the CE>, "SIDE": 1|2, "QTY": n lots, "SERVERCODE": 26286, ...}
#   Needs             the master; the candles for the FUTURES (the straddle is built from them); the straddle running with
#                     vt=True; vt_refresh() run before the open; and saved straddle_<day>.parquet files reaching back far enough
#                     for V_CYCLES expiry cycles (absolute_warm() preloads them). A cycle with no saved day is a NaN, and fewer
#                     than V_MIN_SESSIONS usable ones refuses the trade rather than ranking against two days -- with monthly
#                     underlyings, keep V_CYCLES to what is really saved.
#
# EVERYTHING is inside the function run_dipbounce() (not named like the strategy: its console window is published under the
# strategy name): the terminal has ONE set of names shared by every script you paste. The only names left in the terminal:
#   dipbounce_status()   dipbounce_exit_all()   dipbounce_stop()   (stop pauses, squares up and unsubscribes every portfolio,
#                                                                     then stops; it refuses while sending is OFF)
# Positions are kept in the script only: if you stop it or Deephaven restarts while a position is open, it no longer knows about
# it (square it up from the console).

def run_dipbounce():
    import queue
    import threading
    import time
    from contextlib import nullcontext
    from datetime import date, datetime, time as dtime
    from zoneinfo import ZoneInfo

    import numpy as np

    from algo import current
    from algo.comms.nats_service import NO_SERVICE
    from algo.ui.filters import PF_PER_USER             # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf

    _INI_NAME = "params.ini"
    
    def _params(section):
        """Every USER INPUT value of this script, from params.ini, section [section]. Values are Python
        literals: numbers, strings, True/False/None, lists, tuples, dicts, and dict(a=1) -- no other call is
        accepted, so a params.ini can never run anything. A value that is not a literal is kept as text, which
        is how a time like 15:45 survives for _ptime(). '#' is NOT an inline comment here, so a value keeps any
        '#' it contains; put comments on their own line.
        init.py exec()s this script, so __file__ may not exist: the file is looked for in $ALGO_PARAMS, then
        the container's strategies folder, then beside this script, then the working directory."""
        import ast, configparser, os
    
        def value_of(n):
            """One parsed node as a value. Literals, and dict(a=1) because the scripts already spelled some
            settings that way. Any other call, name or operator is refused, so nothing in a params.ini runs."""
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
                v = value_of(n.operand)                                # -2000, -0.1 ...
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
        cfg.optionxform = str                                          # keys stay UPPER CASE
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
                out[key] = text                                        # a time like 15:45, or plain text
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
    # Every value below is read from params.ini in this folder, section [dipbounce].
    # Change a number there, not here; this block only names what the script needs.
    PARAMS_SECTION = "dipbounce"
    P = _params(PARAMS_SECTION)
    
    USER = P["USER"]
    STRATEGY = P["STRATEGY"]
    UNDERLYINGS = P["UNDERLYINGS"]
    V_MIN_SESSIONS = P["V_MIN_SESSIONS"]
    V_LEVEL = P["V_LEVEL"]
    V_CYCLES = P["V_CYCLES"]
    PCTILE_MAX = P["PCTILE_MAX"]
    V_RANGE_MAX = P["V_RANGE_MAX"]
    WINDOW = (_ptime(P, "WINDOW_START"), _ptime(P, "WINDOW_END"))
    EXIT_AT = _ptime(P, "EXIT_AT")
    STOP_PCT = P["STOP_PCT"]
    TRAIL_TRIGGER_PCT = P["TRAIL_TRIGGER_PCT"]
    TRAIL_DROP_PCT = P["TRAIL_DROP_PCT"]
    TARGET_PCT = P["TARGET_PCT"]
    SYNTH_RANGE_MAX = P["SYNTH_RANGE_MAX"]
    MAX_ENTRIES_PER_DAY = P["MAX_ENTRIES_PER_DAY"]
    STOP_DAY_ON_PROFIT = P["STOP_DAY_ON_PROFIT"]
    VT_MAX = P["VT_MAX"]
    SKIP_DTE = tuple(P["SKIP_DTE"])
    STRADDLE_N = P["STRADDLE_N"]
    ENGINE = P["ENGINE"]
    MAX_PORTFOLIOS = P["MAX_PORTFOLIOS"]
    UNSUB_AFTER_S = P["UNSUB_AFTER_S"]
    TICK_EXITS = P["TICK_EXITS"]
    FEED_TABLE = P["FEED_TABLE"]
    FAIL_COOLDOWN_S = P["FAIL_COOLDOWN_S"]
    LEG_FILL_WAIT_S = P["LEG_FILL_WAIT_S"]
    # ==========================================================================

    if not TICK_EXITS:
        raise ValueError("TICK_EXITS must be True: the CE legs' prices come from fo_market_data only (not candles), so it is the only way an open position's exit is ever checked")
    if not (0 <= PCTILE_MAX <= 100) or not (0 <= V_RANGE_MAX <= 1) or not (0 <= SYNTH_RANGE_MAX <= 1):
        raise ValueError("PCTILE_MAX must be 0 to 100, and V_RANGE_MAX / SYNTH_RANGE_MAX 0 to 1")
    if not (isinstance(MAX_ENTRIES_PER_DAY, int) and MAX_ENTRIES_PER_DAY >= 1) or not (isinstance(V_MIN_SESSIONS, int) and 1 <= V_MIN_SESSIONS <= V_CYCLES):
        raise ValueError("MAX_ENTRIES_PER_DAY must be a whole number from 1, and V_MIN_SESSIONS from 1 to V_CYCLES")
    if V_LEVEL not in ("intraday", "intraweek", "intramonth", "intradte") or not (isinstance(V_CYCLES, int) and 1 <= V_CYCLES <= 400):
        raise ValueError("V_LEVEL must be 'intradte' (one day per expiry cycle, same days to expiry as today -- what V should be ranked against) or one of "
                          "'intraday' / 'intraweek' / 'intramonth', and V_CYCLES a whole number from 1 to 400")
    if not (STOP_PCT > 0 and WINDOW[0] < EXIT_AT and isinstance(MAX_PORTFOLIOS, int) and MAX_PORTFOLIOS >= 0 and (UNSUB_AFTER_S is None or UNSUB_AFTER_S >= 0)
            and ((TRAIL_TRIGGER_PCT is None) == (TRAIL_DROP_PCT is None)) and (TRAIL_TRIGGER_PCT is None or (TRAIL_TRIGGER_PCT > 0 and TRAIL_DROP_PCT > 0))
            and (TARGET_PCT is None or TARGET_PCT > 0)):
        raise ValueError("STOP_PCT must be above 0, EXIT_AT after the window opens, TRAIL_TRIGGER_PCT and TRAIL_DROP_PCT must both be None or both set "
                          "and above 0, and TARGET_PCT (if set) above 0")
    if not (LEG_FILL_WAIT_S > 0):
        raise ValueError("LEG_FILL_WAIT_S must be above 0: how long the long CE has to fill before the trade is given up on. The short "
                          "CE is only sold once the long is CONFIRMED FILLED, so nothing is ever naked while this is waiting")
    for name, cfg in UNDERLYINGS.items():
        if not (cfg.get("QTY", 0) >= 1 and 1 <= cfg.get("OTM1_STEPS", 0) < cfg.get("OTM3_STEPS", 0)):
            raise ValueError(f"{name!r}: QTY must be at least 1 lot, and 0 < OTM1_STEPS < OTM3_STEPS (how many CE strikes out of the money each leg is)")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                                  # taken here, in the terminal: the table listener threads have none, and absolute() reads tables
    except Exception:                                              # (not in Deephaven, such as in a test)
        exec_ctx = nullcontext()

    nats_connect(user=USER, client=STRATEGY)                       # only checks the NATS service is up and this user may send
    registry_connect()                                             # ... and the portfolio registry. Neither starts anything.
    algo_start(USER, STRATEGY)                                     # its book (portfolio numbers) and its own sending switch, which starts OFF

    def start_straddle_with_vt(n, symbols=None):
        """straddle_start(n, vt=True), with the variance clock built first.

        vt_refresh() is what writes the clock and the strike steps that the VT column is computed from, and
        straddle_start(vt=True) only READS whatever it last wrote: start the series before it has run and the VT
        column exists but is EMPTY on every row, so the VT gate refuses every entry and the reason is not obvious.
        It is run here even though the day sequence (day_auto / init.py) runs it too -- it is idempotent, the daily
        part costs about a second, and the rho part rebuilds itself only when it has gone stale."""
        try:
            vt_refresh()                                           # prints what it built; a failure is not fatal, VT is then weak or empty and says so
        except Exception as e:
            print(f"{STRATEGY}: vt_refresh() failed ({e}); the straddle is still started with vt=True, but VT may be empty -- run vt_refresh() by hand")
        straddle_start(n, symbols=symbols, vt=True)             # vt=True: the VT gate below reads the straddle series own VT column

    straddle_svc = current().get("straddle")
    straddle_cfg = getattr(straddle_svc, "cfg", None)
    if straddle_svc is None:                                       # the Synthetic/V filters come from the straddle series: start it here (it builds the whole day from the candles first)
        try:
            start_straddle_with_vt(STRADDLE_N)
            print(f"{STRATEGY}: the straddle was not running: straddle_start({STRADDLE_N}, vt=True) sent from here (it needs the candles WITH the options; it is stopped by the end-of-day step)")
        except Exception as e:
            print(f"{STRATEGY}: the straddle could not be started ({e}); nothing can be entered until it runs: straddle_start({STRADDLE_N}, vt=True), with the options in the candles")
    elif getattr(straddle_cfg, "vt", None) is None:
        # Running, but WITHOUT the VT columns: they cannot be added to a series that is already going, so it is
        # restarted with them. Nothing is lost by that -- a straddle rebuilds the whole day from the candles when it
        # starts -- but the TABLE is replaced, so anything already listening to straddle_series (13, 23, ...) must be
        # pasted again afterwards. That is why this says so loudly instead of doing it quietly.
        n = max(int(getattr(straddle_cfg, "expiries", 1) or 1) - 1, STRADDLE_N)     # keep at least the expiries it already covered
        symbols = list(straddle_cfg.symbols) if getattr(straddle_cfg, "symbols", None) else None
        try:
            straddle_stop()
            start_straddle_with_vt(n, symbols)
            print(f"{STRATEGY}: *** the straddle was running WITHOUT its VT columns, which cannot be added to a running "
                  f"series, so it was restarted: straddle_start({n}, symbols={symbols}, vt=True). The straddle_series "
                  f"TABLE is a new one now -- PASTE ANY OTHER STRATEGY THAT LISTENS TO IT AGAIN (13, 23, ...), or it is "
                  f"watching a table that no longer updates. ***")
        except Exception as e:
            print(f"{STRATEGY}: the straddle is running WITHOUT its VT columns and the restart failed ({e}); nothing can "
                  f"be entered until it runs with them: straddle_stop() then straddle_start({n}, vt=True)")
    else:
        print(f"{STRATEGY}: the straddle is already running with its VT columns, its Synthetic/V/VT are used as they are")

    # ---- the nearest option expiry (fixed for the day: this is what straddle_series and `strikes()` are both read against) -------------
    def setup(name):
        exp = expiries(name, "OPT", show=False)
        if not exp:
            print(f"{name}: no option expiry found, left out of the trading")
            return None
        return {"key": (name.upper(), exp[0]), "qty": int(UNDERLYINGS[name]["QTY"])}

    def pick_legs(name):
        """OTM1 / OTM3 CE, picked FRESH off the CURRENT Synthetic and CURRENT strike chain: called only when an entry actually fires,
        never cached from startup, so the strikes match where the underlying really is at that moment, not wherever it was hours earlier
        when the script was pasted. Called from the straddle_series listener thread, so (like the absolute() calls in check_entry) it
        needs the terminal's query context explicitly -- without it, `strikes()`/`last_price()` fail with "no ExecutionContext registered"
        and silently return None, which looked like "no price" rather than the real cause."""
        with exec_ctx:
            table = strikes(name, expiry=0, type="CE", show=False)
            if table is None or not len(table):
                return None
            table = table.sort_values("strike").reset_index(drop=True)
        price = state[name].get("last_synth")                      # the SYNTHETIC of the bar that fired, not a candle close:
        if not price:                                              # every filter above is read off the straddle series, so the
            return None                                            # strikes are anchored on the same number
        atm = int(np.argmin(np.abs(table["strike"].to_numpy(dtype=float) - float(price))))
        cfg = UNDERLYINGS[name]
        i1, i3 = atm + cfg["OTM1_STEPS"], atm + cfg["OTM3_STEPS"]
        if i3 >= len(table):
            return None
        return {
            "long_token": int(table.iloc[i1]["token"]), "short_token": int(table.iloc[i3]["token"]),
            "long_strike": float(table.iloc[i1]["strike"]), "short_strike": float(table.iloc[i3]["strike"]),
        }

    state = {}                                                     # underlying name -> setup() dict, plus the live tracking fields below
    filled = {}                                                    # pf -> the REAL net filled quantity, from orders_trade, in the units the exchange reports

    # ---- fills come back in QTY (units), NOT lots ---------------------------------------------------------------------
    # The India engine reports orders_trade.fill_quantity in the EXCHANGE's quantity: one NIFTY lot fills as 65, not as 1.
    # Orders are sent the other way round -- "QTY" is a LOT count. So anything that compares a fill with the lots ordered
    # has to divide first, or a single filled lot of a multi-lot order already looks like the whole thing. That matters
    # here because a confirmed fill on the long leg is what releases the short one: released early, the short would be
    # sold in full against a long leg that is only partly filled, and the difference is a NAKED short option.
    _lots = {}

    def lot_of(token):
        """The contract's lot size from the master's `lot` column (the contract file's LotSize). 0 when it is not known --
        0 and not 1, because 1 would silently claim fills are already in lots, which is the wrong way to be wrong."""
        token = int(token)
        if not _lots:
            try:
                opt = current().master.opt                  # app.master IS the MasterData (app.py: self["master"].data)
                _lots.update(zip(opt["Token"].astype("int64").tolist(),
                                 [int(x) if x == x and x >= 1 else 0 for x in opt["lot"].tolist()]))
                if not any(v > 0 for v in _lots.values()):
                    print(f"{STRATEGY}: the master has no LotSize for any option, so fills cannot be converted to lots. "
                          f"With 1 lot per trade that is harmless (any fill is a full fill); above 1 it is not.")
            except Exception as e:
                _lots[0] = 0
                print(f"{STRATEGY}: the lot sizes could not be read from the master ({e})")
        return _lots.get(token, 0)

    def lots_filled(pf, token):
        """A portfolio's confirmed fills AS LOTS -- the unit orders are sent in, so the only unit worth comparing."""
        raw = filled.get(pf, 0)
        lot = lot_of(token)
        return raw if lot <= 1 else int(raw // lot)
    fill_val = {}                                                  # pf -> [sum(qty * raw fill_price), sum(qty)] over OPENING fills only

    def avg_fill(pf, token):
        """The quantity-weighted average price a leg's OPENING fills REALLY went through at, in rupees, from orders_trade's own
        `fill_price`. That is the execution price; feed_price() is only a last-trade guess taken BEFORE the order went out, and the
        difference is a systematic bias in the denominator of every %-of-entry exit (measured on 130: 0.10 on a 44.65 credit).
        Raw in the table, so the contract's divisor is applied here. None until something has filled."""
        v = fill_val.get(pf)
        if not v or v[1] <= 0:
            return None
        div = divisor_of(token)
        return (v[0] / v[1]) / div if div else None

    pf_side = {}                                                   # pf -> the side that OPENED that leg (1 the long CE, 2 the short CE). Fills are NETTED against it,
                                                                   # so the closing fills of a squareup (ours, or an operator's) SUBTRACT instead of adding
    trade_listener = [None]                                        # [handle] for orders_trade; None until it is up (it may not be in the session yet)
    for name in UNDERLYINGS:
        info = setup(name)
        if info is None:
            continue
        info.update(day=None, synth_open=None, synth_pct_values=[], v_open=None, v_lo=None, v_hi=None,
                    last_synth_pct=None, last_v_pct=None, last_range_pos=None,
                    position=None)
        state[name] = info
        print(f"{name}: ready, nearest option expiry {info['key'][1]}, {info['qty']} lot(s); OTM1/OTM3 CE are picked fresh at each entry")
    if not state:
        raise ValueError("no underlying could be set up (see the messages above): nothing to trade")

    key_of = {s["key"]: name for name, s in state.items()}
    day_state = {"day": None, "entries": 0, "won": False}           # the per-day gates: how many entries so far, and whether one has closed green
    has_vt = [False]                                                # does straddle_series carry the VT column? (straddle_start(vt=True))

    def day_now():
        """Today's counters, reset on the first look of a new day."""
        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
        if day_state["day"] != today:
            day_state.update(day=today, entries=0, won=False)
        return day_state

    def dte_of(name):
        """Calendar days to the nearest OPTION expiry -- SKIP_DTE leaves some of them alone."""
        try:
            exp = state[name]["key"][1]
            return (date.fromisoformat(str(exp)[:10]) - datetime.now(ZoneInfo("Asia/Kolkata")).date()).days
        except Exception:
            return None
    leg_tokens = {}                                                 # leg token -> underlying name: only the legs of a CURRENTLY open position (filled in by enter()/cleared on exit)
    next_slot = {}                                                  # leg token -> its next free portfolio slot (a token picked again later in the day resumes its own count)

    last_px = {}                                                    # leg token -> its latest known price (fo_market_data only: entry fill price, then every tick)
    last_fail = {}                                                  # underlying name -> when its last entry attempt failed (FAIL_COOLDOWN_S)
    counts = {}

    def count(key):
        counts[key] = counts.get(key, 0) + 1

    def in_window():
        now = datetime.now(ZoneInfo("Asia/Kolkata")).time()
        return WINDOW[0] <= now <= WINDOW[1] and now < EXIT_AT

    def past_exit():
        return datetime.now(ZoneInfo("Asia/Kolkata")).time() >= EXIT_AT

    # ---- the live tracking: Synthetic/V from every new straddle_series point -------------------------------------------------------------
    def update_tracking(name, synth, v, vt=None):
        """One straddle_series point (Synthetic, V) for `name`: update its running-low / open / today's-range trackers. Used both for the
        backfill (today's points published before this script was pasted) and for every new live point; the backfill does not call
        check_entry, so it never fires a stale signal from earlier in the day."""
        st = state[name]
        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
        if st["day"] != today:                                 # a new day: the running trackers restart from this first point
            st.update(day=today, synth_open=None, synth_pct_values=[], v_open=None, v_lo=None, v_hi=None,
                      synth_lo=None, synth_hi=None, last_synth_range_pos=None, last_vt=None)
        synth, v = float(synth), float(v)
        if not (synth == synth and synth > 0 and v == v):       # NaN or a non-positive Synthetic: cannot use this point
            return
        if st["synth_open"] is None:
            st["synth_open"] = synth
        if st["v_open"] is None:
            st["v_open"] = v
        synth_pct = (synth / st["synth_open"] - 1.0) * 100.0
        prev_values = st["synth_pct_values"]
        st["last_synth_pct"] = synth_pct
        prev_values.append(synth_pct)                              # kept for status() only: the entry now reads the Synthetic's
        del prev_values[:-500]                                     # position in today's RANGE, not whether it is a new low
        st["synth_lo"] = synth if st.get("synth_lo") is None else min(st["synth_lo"], synth)
        st["synth_hi"] = synth if st.get("synth_hi") is None else max(st["synth_hi"], synth)
        st["last_synth_range_pos"] = (((synth - st["synth_lo"]) / (st["synth_hi"] - st["synth_lo"]))
                                      if st["synth_hi"] > st["synth_lo"] else None)
        st["v_lo"] = v if st["v_lo"] is None else min(st["v_lo"], v)
        st["v_hi"] = v if st["v_hi"] is None else max(st["v_hi"], v)
        st["last_v_pct"] = (v / st["v_open"] - 1.0) * 100.0
        st["last_range_pos"] = ((v - st["v_lo"]) / (st["v_hi"] - st["v_lo"])) if st["v_hi"] > st["v_lo"] else None
        vt = None if vt is None or vt != vt else float(vt)         # the straddle series own VT column; NaN = not known yet
        st["last_vt"] = vt
        st["last_synth"] = synth

    def backfill_straddle():
        """straddle_series' points published today BEFORE this script was pasted (the header requires the straddle to already be running):
        without this, `update_tracking`'s open / running-low / today's-range trackers would wrongly start from paste time instead of the
        session's actual open, since `watch()` below only sees NEW points from here on (replay=False)."""
        table = current().tables.get("straddle_series")
        if table is None:
            return
        has_vt[0] = "VT" in list(getattr(table, "column_names", []) or [])
        if not has_vt[0]:
            print(f"{STRATEGY}: straddle_series has no VT column, so the VT gate can never pass and NOTHING will be "
                  f"entered. Restart the straddle with straddle_start({STRADDLE_N}, vt=True) -- and vt_refresh() must "
                  f"have run, or VT is empty even then.")
        from deephaven.pandas import to_pandas
        cols = ["Time", "Symbol", "Expiry", "Synthetic", "V"] + (["VT"] if has_vt[0] else [])
        with exec_ctx:
            df = to_pandas(table.view(cols))
        if df.empty:
            return
        df["__key"] = list(zip(df["Symbol"].astype(str), df["Expiry"].astype(str)))
        wanted = set(key_of)
        df = df[df["__key"].isin(wanted)].sort_values("Time")
        if df.empty:
            return
        vts = df["VT"] if has_vt[0] else [None] * len(df)
        for sym, exp, synth, v, vt in zip(df["Symbol"], df["Expiry"], df["Synthetic"], df["V"], vts):
            name = key_of.get((str(sym), str(exp)))
            if name:
                update_tracking(name, synth, v, vt)
        print(f"{STRATEGY}: backfilled {len(df)} straddle_series point(s) from earlier today")

    def on_straddle(update, is_replay):
        """Every new straddle_series point (about once a minute): update the tracking, look for an entry, and check the time exit here too
        (nothing else runs on a fixed schedule in this script, since the CE legs' prices come from fo_market_data, not candles)."""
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
        """Every live filter below is a column of the straddle series itself -- Synthetic, V and VT -- and the one
        historical filter ranks V against the SAVED straddle days. Nothing here reads the candles."""
        st = state[name]
        day = day_now()
        if any(s2["position"] is not None for s2 in state.values()):       # one position at a time, across every underlying
            return
        if not in_window() or not algo_sending(STRATEGY):
            return
        if day["entries"] >= MAX_ENTRIES_PER_DAY:
            return
        if STOP_DAY_ON_PROFIT and day["won"]:                              # a trade closed green: the day is over
            return
        if time.time() - last_fail.get(name, 0.0) < FAIL_COOLDOWN_S:
            return
        dte = dte_of(name)
        if dte is None or dte in SKIP_DTE:
            count(f"refused by DTE {dte}")
            return
        if not (st.get("last_synth_range_pos") is not None and st["last_synth_range_pos"] <= SYNTH_RANGE_MAX):
            return                                                          # 1. the Synthetic is in the bottom of its own day
        if not (st.get("last_range_pos") is not None and st["last_range_pos"] <= V_RANGE_MAX):
            return                                                          # 2. ... and so is V
        vt = st.get("last_vt")
        if vt is None:
            count("refused by VT (not known)")                              # before bar 15, after the expiry cut-off, or vt=False
            return
        if vt > VT_MAX:
            count("refused by VT (vol being bid)")                          # VT above 1 is the opposite of the dip being bought
            return
        count("looked at")
        try:
            with exec_ctx:                                                  # reads the saved straddle_<day>.parquet files
                r_v = absolute("v", V_LEVEL, name, V_CYCLES, ref="open")     # V is a straddle COST: same days to expiry, not calendar days
        except Exception as e:
            count("ranking errors")
            print(f"{name}: the ranking of the earlier sessions is not available ({e}); no trade this time")
            return
        if r_v.n_valid < V_MIN_SESSIONS:
            count("refused by own days (too few sessions)")
            return
        if r_v[1] < 0 or not (r_v.pctile <= PCTILE_MAX):
            count("refused by own days (V)")                                # 3. V is not cheap for this point in the cycle
            return
        if enter(name):
            day["entries"] += 1
            count("entered")
            print(f"{name}: entry {day['entries']} of {MAX_ENTRIES_PER_DAY} today (DTE {dte}, VT {vt:.3f}, "
                  f"Synthetic {st['last_synth_range_pos']:.2f} and V {st['last_range_pos']:.2f} of today's range, "
                  f"V percentile {r_v.pctile:.0f} of {r_v.n_valid} sessions)")

    # ---- the orders ------------------------------------------------------------------------------------------------------------------
    def cross_order(token, side, qty):
        return {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty)}

    def send_leg(pf, token, side, qty):
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "subscribe", cross_order(token, side, qty), user=USER, client=STRATEGY)       # honours this strategy's own switch

    def send_exit(pf):
        svc = current().get("nats") or NO_SERVICE
        return svc.squareup(pf, user=USER, client=STRATEGY)                              # the plugin's SquareUpEvent closes the position

    live = set()                                                   # portfolios this script holds in the engine: open legs, and closed ones waiting for their unsubscribe
    at_limit_said = []

    def release(pf, token):
        try:
            svc = current().get("nats") or NO_SERVICE
            fut = svc.unsubscribe(pf, token, user=USER, client=STRATEGY)
            fut.add_done_callback(lambda f: (live.discard(pf), at_limit_said.clear()))
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); it keeps its slot until the stop")

    def exit_reason(pos, move):
        """Why `move` (the spread's % P&L against its net entry debit) should exit now, or None.
        Target first, then the trail: it ARMS at TRAIL_TRIGGER_PCT and closes once the move has fallen
        TRAIL_DROP_PCT below its best reading. Until it arms, the plain stop is what is watched."""
        pos["peak"] = move if pos.get("peak") is None else max(pos["peak"], move)
        if TARGET_PCT is not None and move >= TARGET_PCT:
            return f"target {move:+.2f}%"
        if TRAIL_TRIGGER_PCT is not None and pos["peak"] >= TRAIL_TRIGGER_PCT:
            pos["trailing"] = True
        if pos["trailing"]:
            if move <= pos["peak"] - TRAIL_DROP_PCT:
                return f"trail {move:+.2f}% (peak {pos['peak']:+.2f}%)"
        elif move <= -STOP_PCT:
            return f"stop-loss {move:+.2f}%"
        return None

    def divisor_of(token):
        """The contract's own divisor from the master (100 for NSE options), else the market's default."""
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    def feed_price(token):
        """A CE leg's current price straight from the live feed (fo_market_data), not candles: a one-off snapshot read, used only to get
        the entry fill price at the moment a leg is sent (after that, on_tick keeps last_px current for the same token).

        A SNAPSHOT of a live table, so it must NEVER be called from inside a table listener. Deephaven refuses to snapshot a
        refreshing table from its own update-processing thread and raises "Previous values requested or inconsistent"; `exec_ctx`
        supplies the query context but does not make that legal. A listener that raises is then DROPPED, so the strategy would
        silently stop seeing the table it depends on. Hence the guard: this returns None rather than raising, and the callers treat
        None as "no price yet" and skip."""
        feed = current().tables.get(FEED_TABLE) or globals().get(FEED_TABLE)
        if feed is None:
            return None
        try:
            from deephaven.pandas import to_pandas
            with exec_ctx:
                df = to_pandas(feed.where(f"token == {int(token)}").view(["ltp"]))
        except Exception as e:
            print(f"{STRATEGY}: the feed price of token {token} could not be read ({e!r}); treated as 'no price yet'. If this "
                  f"says 'Previous values requested or inconsistent', something called feed_price from inside a listener thread.")
            return None
        if df.empty:
            return None
        ltp = float(df["ltp"].iloc[-1])
        div = divisor_of(token)
        return ltp / div if ltp > 0 and div else None

    def manage_exit(name):
        """The spread's combined move against its net entry debit, from the two legs' latest known fo_market_data prices."""
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open":
            return
        long_px, short_px = last_px.get(pos["long_token"]), last_px.get(pos["short_token"])
        if not long_px or not short_px or not pos["entry_net"]:
            return
        move = 100.0 * ((long_px - short_px) / pos["entry_net"] - 1.0)
        why = exit_reason(pos, move)
        if why is not None:
            leave(name, why)

    def untrack_legs(pos):
        """Drop a closed position's leg tokens from candle/tick routing (a later entry of the same underlying picks its own strikes again)."""
        for tok in (pos["long_token"], pos["short_token"]):
            leg_tokens.pop(tok, None)
            last_px.pop(tok, None)
        tick_track((pos["long_token"], pos["short_token"]), False)

    def settled(name, leg, what, future):
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        st = state[name]
        pos = st["position"]
        if pos is None:
            return
        if what == "enter":
            pos[f"{leg}_ok"] = ok
            if not ok:
                print(f"{name}: {leg} leg entry FAILED ({why})")
                last_fail[name] = time.time()
                if leg == "long":                                   # the LONG CE is leg 1: nothing was sold against it, so nothing can
                    st["position"] = None                           # be naked and nothing is open. This is why it goes first.
                    live.discard(pos["pf_long"]); live.discard(pos["pf_short"])
                    untrack_legs(pos)
                else:                                               # the SHORT was refused while the long is already filled and held:
                    pos["state"] = "open"                           # a lone long CE. Not naked, but not the trade -- close it.
                    leave(name, "the short leg's entry was refused; the long leg is held alone and is closed")
            elif pos.get("long_ok") and pos.get("short_ok"):
                pos["state"] = "open"
        elif ok:
            pos[f"{leg}_closed"] = True
            if pos.get("long_closed") and pos.get("short_closed"):
                st["position"] = None
                untrack_legs(pos)
                if UNSUB_AFTER_S is not None:
                    for tok, pf in ((pos["long_token"], pos["pf_long"]), (pos["short_token"], pos["pf_short"])):
                        timer = threading.Timer(UNSUB_AFTER_S, release, (pf, tok))
                        timer.daemon = True
                        timer.start()
        else:
            last_fail[name] = time.time()
            print(f"{name}: {leg} leg exit FAILED ({why}); the position is still open, it is tried again")

    def enter(name):
        """LEG 1 of the entry: pick OTM1/OTM3 CE fresh off the current price (pick_legs) and BUY the long CE, and nothing else.

        The short CE is sold only once the long one is CONFIRMED FILLED (on_trade -> send_short), so there is never a moment when this
        strategy is short a call without already holding the one that caps the loss -- a naked short call's loss is unbounded. True
        when leg 1 was sent (not necessarily filled); False when it was not (the limit, no strikes, no portfolio numbers)."""
        if len(live) + 2 > MAX_PORTFOLIOS:
            if not at_limit_said:
                at_limit_said.append(True)
                print(f"{STRATEGY}: {len(live)} portfolios held (MAX_PORTFOLIOS {MAX_PORTFOLIOS}); no new entry until an exit has been unsubscribed")
            return False
        legs = pick_legs(name)
        if legs is None:
            print(f"{name}: could not pick OTM1/OTM3 CE strikes right now (no price or not enough strikes above the ATM), no trade")
            return False
        s = state[name]
        long_token, short_token = legs["long_token"], legs["short_token"]
        if next_slot.get(long_token, 0) >= 100 or next_slot.get(short_token, 0) >= 100:
            print(f"{name}: all 100 portfolios of the day are used on one of the legs, no trade")
            return False
        a_long = pf_assign(STRATEGY, long_token, long_token, name=f"{name} OTM1 CE", slot=next_slot.get(long_token, 0))
        if not a_long:
            return False
        a_short = pf_assign(STRATEGY, short_token, short_token, name=f"{name} OTM3 CE", slot=next_slot.get(short_token, 0))
        if not a_short:
            return False
        next_slot[long_token] = next_slot.get(long_token, 0) + 1
        next_slot[short_token] = next_slot.get(short_token, 0) + 1
        live.add(a_long["pf"]); live.add(a_short["pf"])
        entry_long, entry_short = feed_price(long_token), feed_price(short_token)
        if not entry_long or not entry_short:
            print(f"{name}: no feed price yet for one of the legs, no trade")
            live.discard(a_long["pf"]); live.discard(a_short["pf"])
            return False
        leg_tokens[long_token], leg_tokens[short_token] = name, name
        last_px[long_token], last_px[short_token] = entry_long, entry_short
        s["position"] = pos = {"pf_long": a_long["pf"], "pf_short": a_short["pf"], "qty": s["qty"],
                                "long_token": long_token, "short_token": short_token,
                                "long_strike": legs["long_strike"], "short_strike": legs["short_strike"],
                                "entry_long": entry_long, "entry_short": entry_short, "entry_net": entry_long - entry_short,
                                "state": "entering", "trailing": False, "peak": None, "long_ok": None, "short_ok": None,
                                "short_sent": False}
        pf_side[a_long["pf"]], pf_side[a_short["pf"]] = 1, 2       # so on_trade can net each leg's fills: the long CE is bought, the short CE sold
        tick_track((long_token, short_token), True)
        print(f"{name}: BUY {s['qty']} lot(s) {legs['long_strike']:g} CE at {entry_long:g}, SELL {s['qty']} lot(s) {legs['short_strike']:g} CE "
              f"at {entry_short:g} (net debit {pos['entry_net']:+.2f}), PF {a_long['pf']}/{a_short['pf']}")
        send_leg(a_long["pf"], long_token, 1, s["qty"]).add_done_callback(lambda f: settled(name, "long", "enter", f))
        t = threading.Timer(LEG_FILL_WAIT_S, long_fill_timeout, (name, a_long["pf"]))
        t.daemon = True
        t.start()
        return True

    def send_short(name):
        """LEG 2: SELL the OTM3 CE, now that the OTM1 CE is CONFIRMED FILLED. Called from on_trade, so it runs the moment the fills land.

        The spread is legged in on purpose. Until the long CE is really held, selling the short one would leave a NAKED SHORT CALL,
        whose loss is unbounded -- the long CE is what caps it. The cost is that the net debit is not locked in at the signal: the short
        goes out at whatever it is worth when the long fills, so the debit paid can differ from the one the signal saw."""
        pos = state[name]["position"]
        if pos is None or pos["short_sent"] or pos["state"] not in ("entering", "open"):
            return
        short_px = last_px.get(pos["short_token"]) or pos["entry_short"]
        long_px = last_px.get(pos["long_token"]) or pos["entry_long"]
        pos["short_sent"] = True
        if short_px and long_px:
            pos["entry_net"] = long_px - short_px                  # the debit really paid, against the long's own entry
        print(f"{name}: leg 2 of 2 -- the long {pos['long_strike']:g} CE has filled, SELL {pos['qty']} lot(s) "
              f"{pos['short_strike']:g} CE at {short_px:g} on PF {pos['pf_short']} (net debit {pos['entry_net']:+.2f})")
        send_leg(pos["pf_short"], pos["short_token"], 2, pos["qty"]).add_done_callback(
            lambda f: settled(name, "short", "enter", f))

    def settle_entry(name):
        """Both legs are confirmed filled: replace the pre-trade ESTIMATES with the real execution prices, and with them the NET DEBIT
        that every %-of-entry exit is measured against. Printed once, so the real debit is in the log beside the quoted one."""
        pos = state[name]["position"]
        if pos is None or pos.get("settled"):
            return
        l_px = avg_fill(pos["pf_long"], pos["long_token"])
        s_px = avg_fill(pos["pf_short"], pos["short_token"])
        if not l_px or not s_px:
            return
        pos["settled"] = True
        was = pos["entry_net"]
        pos["entry_long"], pos["entry_short"] = l_px, s_px
        pos["entry_net"] = l_px - s_px
        print(f"{name}: both legs filled -- bought {pos['long_strike']:g} at {l_px:g}, sold {pos['short_strike']:g} at {s_px:g}, so "
              f"the REAL net debit is {pos['entry_net']:+.2f} (quoted {was:+.2f}, {pos['entry_net'] - was:+.2f} of legging-in slip). "
              f"The target, stop and trail are all measured against the real one from here.")
        if pos["entry_net"] <= 0:
            print(f"{name}: WARNING -- the spread actually opened for a CREDIT ({pos['entry_net']:+.2f}), so a %-of-debit move has no "
                  f"meaning. The exits will read oddly: watch it, or close with dipbounce_exit_all().")

    def long_fill_timeout(name, pf):
        """The long CE never filled inside LEG_FILL_WAIT_S, so the short was never sold. Nothing is naked -- that is the point of buying
        first -- but a long CE alone is not the trade, so it is closed and the filters are waited for again."""
        pos = state[name]["position"]
        if pos is None or pos["pf_long"] != pf or pos["short_sent"]:
            return
        got, raw = lots_filled(pf, pos["long_token"]), filled.get(pf, 0)
        pos["short_sent"], pos["short_ok"] = True, False
        pos["state"] = "open"
        if got >= pos["qty"] > 0:                                  # the market did its part: something on OUR side did not
            print(f"{name}: the long leg FILLED IN FULL ({got} of {pos['qty']} lot(s) = {raw} qty) but the short was never sold "
                  f"inside {LEG_FILL_WAIT_S}s. That is not a market problem -- the fill arrived and nothing acted on it. Look for "
                  f"a listener error in the log. Closing the long leg.")
        else:
            print(f"{name}: the long leg "
                  + (f"filled only {got} of {pos['qty']} lot(s) ({raw} qty)" if got > 0 else f"did not fill at all ({raw} qty)")
                  + f" inside {LEG_FILL_WAIT_S}s and the short was never sold; closing the long leg rather than hold half a spread")
        leave(name, f"the long leg did not complete inside {LEG_FILL_WAIT_S}s")

    def leave(name, why):
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open":
            return
        pos["state"] = "exiting"
        if STOP_DAY_ON_PROFIT and (pos.get("peak") is not None) and not why.startswith("stop-loss"):
            long_px, short_px = last_px.get(pos["long_token"]), last_px.get(pos["short_token"])
            if long_px and short_px and pos["entry_net"]:
                if 100.0 * ((long_px - short_px) / pos["entry_net"] - 1.0) > 0:
                    day_now()["won"] = True                        # closed green: no further entry today
                    print(f"{STRATEGY}: {name} closed in profit -- no more entries today (STOP_DAY_ON_PROFIT)")
        sold = bool(pos.get("short_ok"))                           # whether the short CE was ever actually sold (leg 2 may never have gone)
        print(f"{name}: {why}, closing ("
              + (f"net now {last_px.get(pos['long_token'], float('nan')):g} - "
                 f"{last_px.get(pos['short_token'], float('nan')):g}" if sold
                 else "the short leg was never sold, so only the long leg is held")
              + ")")
        if sold:                                                   # buy the SHORT back first: squaring the long first and then failing
            send_exit(pos["pf_short"]).add_done_callback(lambda f: settled(name, "short", "exit", f))      # on the short would leave a
        else:                                                      # NAKED SHORT CALL, which is what this ordering exists to prevent
            pos["short_closed"] = True                             # nothing was ever sold on it: it needs no exit
        send_exit(pos["pf_long"]).add_done_callback(lambda f: settled(name, "long", "exit", f))

    # ---- tick exits: the combined spread move, checked on every price tick of EITHER leg (the CE legs' only price source) ----------------
    tick_state = []                                                # [the table of open legs' tokens, the tick listener] once the tick exits are on

    def on_tick(update, is_replay):
        """Every price tick of a leg token with an open position (the engine filters the feed; the other ticks never reach Python).
        fo_market_data is a last_by("PF") table: a token's first tick arrives as an added row, every one after that as a
        modified row (same row, updated in place) -- both must be read or only the very first tick of each leg is seen."""
        touched = set()
        for ch in (update.added(["token", "ltp"]), update.modified(["token", "ltp"])):
            if ch is None:
                continue
            for tok, ltp in zip(ch["token"], ch["ltp"]):
                tok = int(tok)
                name = leg_tokens.get(tok)
                if name is None or ltp <= 0:
                    continue
                div = divisor_of(tok)
                if div:
                    last_px[tok] = float(ltp) / float(div)
                    touched.add(name)
        for name in touched:
            manage_exit(name)

    tick_jobs = queue.Queue()                                      # (token, add?) jobs for the one worker thread: Deephaven refuses an input-table edit made from inside a listener or a callback

    def tick_worker():
        """Adds / removes the leg tokens of open positions, one at a time and in order, outside any listener."""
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
                print(f"{STRATEGY}: tick exits: token {token} could not be {'added' if on else 'removed'} ({e})")

    def tick_track(tokens, on):
        """Add / remove the given leg tokens to the set whose ticks are followed. Only queued here: the worker does it."""
        if tick_state:
            for tok in tokens:
                tick_jobs.put((int(tok), bool(on)))

    def tick_start():
        """There is no candle-close backup in this script (the CE legs' prices are fo_market_data only): if this cannot be set up, no
        open position would ever be checked for its exit, so a failure here is fatal, not just a logged warning."""
        feed = globals().get(FEED_TABLE)
        if feed is None:
            raise RuntimeError(f"no table {FEED_TABLE!r} in this session: start the feed before pasting this script")
        from deephaven import dtypes, input_table
        from deephaven.table_listener import listen
        keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
        ticks = feed.where_in(keys, "token").where("ltp > 0").view(["token", "ltp"])           # in the engine: only the open legs' ticks come through
        old = current().shared.setdefault("tick_handles", {}).pop(STRATEGY, None)
        if old is not None:
            old.stop()                                                                      # pasted again: the old listener goes
        handle = listen(ticks, on_tick)
        current().shared["tick_handles"][STRATEGY] = handle
        old_jobs = current().shared.setdefault("tick_workers", {}).pop(STRATEGY, None)
        if old_jobs is not None:
            old_jobs.put(None)                                                              # pasted again: the old worker goes too
        current().shared["tick_workers"][STRATEGY] = tick_jobs
        tick_state[:] = [keys, handle]
        threading.Thread(target=tick_worker, name=f"{STRATEGY}-tick-keys", daemon=True).start()
        print(f"{STRATEGY}: the spread's exit is checked on every price tick of {FEED_TABLE} (its only price source for the CE legs)")

    stopping = []

    def time_stop():
        print(f"{STRATEGY}: time exit {EXIT_AT:%H:%M}: pausing, squaring up and unsubscribing every portfolio, then stopping")
        try:
            stop()
        except Exception as e:
            print(f"{STRATEGY}: the time exit could not stop the automation ({e}); run {STRATEGY}_stop() by hand")

    # ---- by hand ---------------------------------------------------------------------------------------------------------------------
    def exit_all():
        for name in list(state):
            leave(name, "exit_all")

    def on_trade(update, is_replay):
        """orders_trade: token, buy_sell, fill_quantity, fill_price, response_order_number, PF, activity_time. Its PF is wire-level
        (USER * PF_PER_USER + the book's pf), converted back before matching. DISPLAY ONLY: both legs are closed with `squareup`, which
        closes whatever the engine really holds, so no quantity decision depends on this -- it is here because status() used to show the
        ORDERED size, which on a partly filled leg is simply wrong (and a spread can fill one leg and not the other)."""
        ch = update.added(["PF", "buy_sell", "fill_quantity", "fill_price"])
        if ch is None:
            return
        for wire_pf, bs, qty, px in zip(ch["PF"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"]):
            try:                                                   # NEVER let one row kill this listener: Deephaven DROPS a listener
                pf = int(wire_pf) - USER * PF_PER_USER             # that raises, and from then on no fill is seen at all -- which
                if pf not in pf_side:                              # would leave leg 2 unreleased and the position untracked for the
                    continue                                       # rest of the session. (Seen on 130: one UnboundLocalError in this
                q = int(qty)                                       # function silently stopped every later fill.)
                filled[pf] = filled.get(pf, 0) + (q if int(bs) == pf_side[pf] else -q)
                if int(bs) == pf_side[pf] and q > 0 and float(px) > 0:        # OPENING fills only: a squareup must not move the
                    v = fill_val.setdefault(pf, [0.0, 0])                     # entry price the exits are measured against
                    v[0] += float(px) * q
                    v[1] += q
                for nm, s2 in list(state.items()):                 # LEG 2: the long leg's fills are in, so the short may now be sold
                    p2 = s2["position"]
                    if (p2 is not None and not p2["short_sent"] and p2["pf_long"] == pf
                            and lots_filled(pf, p2["long_token"]) >= p2["qty"] > 0):
                        send_short(nm)
                    elif p2 is not None and p2["pf_short"] == pf and lots_filled(pf, p2["short_token"]) >= p2["qty"] > 0:
                        settle_entry(nm)                           # both legs in: the REAL net debit replaces the quoted one
            except Exception as e:
                print(f"{STRATEGY}: a fill row could not be handled ({e!r}); the listener is kept alive so later fills still "
                      f"arrive, but check this -- leg 2's release and the position's size both read these numbers")

    def start_trade_listener(attempt=1):
        """orders_trade is a plain console table, not a service's own, so it may not be in the session yet when this script starts.
        Keep looking in the background rather than giving up: until it is found, status() says so instead of showing a wrong number."""
        table = globals().get("orders_trade")
        if table is None:
            if attempt <= 60:                                      # about ten minutes of looking, then one line and no more
                t = threading.Timer(10.0, start_trade_listener, (attempt + 1,))
                t.daemon = True
                t.start()
            else:
                print(f"{STRATEGY}: orders_trade never arrived; status() shows the ORDERED quantity, not the filled one")
            return None
        try:
            from deephaven.table_listener import listen
            trade_listener[0] = listen(table, on_trade, do_replay=False)
            print(f"{STRATEGY}: following orders_trade -- status() shows the real filled quantity of each leg")
        except Exception as e:
            print(f"{STRATEGY}: could not follow orders_trade ({e}); status() shows the ORDERED quantity")
        return trade_listener[0]

    def legs_filled(pos):
        """(long, short) really filled, or ('?', '?') while orders_trade is not being followed. A spread is only
        properly on when BOTH legs filled: one leg short of the other is a naked option, so it is shown per leg."""
        if trade_listener[0] is None:
            return "?", "?"
        return lots_filled(pos["pf_long"], pos["long_token"]), lots_filled(pos["pf_short"], pos["short_token"])

    def status():
        open_n = sum(1 for s in state.values() if s["position"] is not None)
        d = day_now()
        print(f"{STRATEGY}: sending {'ON' if algo_sending(STRATEGY) else 'OFF'}, {open_n} open position(s), {len(state)} underlying(s); "
              f"{d['entries']}/{MAX_ENTRIES_PER_DAY} entries today"
              + (", a trade closed green so the day is over" if d["won"] else "")
              + ("" if has_vt[0] else ", straddle_series has NO VT column so nothing can be entered"))
        for name, s in state.items():
            pos = s["position"]
            if pos is not None:
                long_px, short_px = last_px.get(pos["long_token"], float("nan")), last_px.get(pos["short_token"], float("nan"))
                move = 100.0 * ((long_px - short_px) / pos["entry_net"] - 1.0) if pos["entry_net"] else float("nan")
                got_long, got_short = legs_filled(pos)
                print(f"   {name:12} {pos['qty']} lot(s) ordered, filled {got_long}/{got_short} {pos['long_strike']:g}/{pos['short_strike']:g} CE "
                      f"net entry {pos['entry_net']:+.2f} now {long_px - short_px:+.2f} ({move:+.2f}%) PF {pos['pf_long']}/{pos['pf_short']} {pos['state']}")
            else:
                def _f(x):
                    return "-" if x is None else f"{x:.2f}"
                print(f"   {name:12} flat   DTE {dte_of(name)}  synth-range {_f(s.get('last_synth_range_pos'))}  "
                      f"v-range {_f(s.get('last_range_pos'))}  VT {_f(s.get('last_vt'))}  (need <= {SYNTH_RANGE_MAX}, "
                      f"<= {V_RANGE_MAX}, <= {VT_MAX})")
        print("   signals: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none yet"))

    try:                                                           # read the earlier sessions of every underlying NOW (one read per day file for all of them), not at the first signal
        absolute_warm("v", V_LEVEL, sorted(state), V_CYCLES, ref="open")               # the V days are the expiry cycles', not the last V_CYCLES days
    except Exception as e:
        print(f"absolute(): the earlier sessions could not be preloaded ({e}); they are read at the first signal instead")
    try:
        backfill_straddle()
    except Exception as e:
        print(f"{STRATEGY}: the straddle_series backfill failed ({e}); today's open/range tracking starts from the first live point instead")

    tick_start()
    straddle_listener = watch("straddle_series", on_straddle, owner=STRATEGY)

    start_trade_listener()                                         # real fill tracking for status(), retried in the background if orders_trade is late

    def stop():
        if trade_listener[0] is not None:
            trade_listener[0].stop()
        straddle_listener.stop()
        tick_state[1].stop()
        tick_jobs.put(None)
        algo_stop(STRATEGY, pause=False)                           # square up + unsubscribe every portfolio (no pause step), wait for it, then stop (refuses while sending is OFF)

    shared = globals()
    shared["dipbounce_status"], shared["dipbounce_exit_all"], shared["dipbounce_stop"] = status, exit_all, stop
    nats_send(True, client=STRATEGY)                               # NOW it may send. Stop just this automation: nats_send(False, client=STRATEGY)


run_dipbounce()
