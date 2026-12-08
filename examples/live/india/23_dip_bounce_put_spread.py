# INDIA "OVERSOLD BOUNCE" PUT CREDIT SPREAD + CrossOrder: a plain script (functions, no class). Paste in the India server's
# terminal after the services are up (init.py). It needs the straddle running WITH ITS VT COLUMNS -- straddle_start(0, vt=True),
# which the script sends itself if nothing is running -- and vt_refresh() to have built the variance clock before the open.
#
# This is the PUT SPREAD twin of 19_dip_bounce_call_spread.py, and it is the live form of the backtested DTE-0 book
# (plotf4nifty.py / f4_nifty_dte0.pdf): 42 positions, gross +Rs 19,497, costs Rs 6,253, NET +Rs 13,244 on Rs 40,000 of
# SPAN margin, Sharpe 3.51, max drawdown -9.35%.  THE ROLL IS THE EDGE: without it the same book was -82.70 points gross.
#
#   The idea          an underlying that has been sold off, with its straddle cheap and NOT being bid: SELL the bounce's premium
#                     with a PUT CREDIT SPREAD (defined risk -- the most it can lose is the strike width minus the credit taken).
#                     SHORT PE one strike ABOVE the strike nearest the Synthetic, LONG PE one strike BELOW it, same expiry, same
#                     lot count.  The strikes STRADDLE the money, so the credit is about half the width and the payoff is 1:1.
#   Where it reads    EVERY live filter is a column of `straddle_series` itself -- Synthetic, V and VT -- and the one historical
#                     filter ranks V against the SAVED straddle_<day>.parquet files. The candles are not read for the signal at
#                     all, and nor are they for the strikes: the legs are anchored on the same Synthetic the filters fired on.
#   The signal        on EVERY new straddle_series point (about once a minute), all FIVE together:
#                       1. the Synthetic (the put-call-parity future) sits in the bottom SYNTH_RANGE_MAX (25%) of its own range
#                          so far today: (synth - today's low) / (today's high - today's low) <= 0.25
#                       2. V (the straddle's cost) sits in the bottom V_RANGE_MAX (25%) of ITS own range so far today
#                       3. V's % change from today's open ranks at or below PCTILE_MAX (50th percentile) against the same minute
#                          of the previous V_CYCLES (22) SAME-DTE sessions, and at least V_MIN_SESSIONS (11) of them had a usable
#                          value.  V is priced off time to expiry, so the comparison is one day per expiry cycle (V_LEVEL="intradte").
#                       4. VT is KNOWN and <= VT_MAX (1.00) on the entry bar.  VT is V with its time decay removed, so above 1 is
#                          vol being BID -- the opposite of the dip this is selling into.
#                       5. and VT was KNOWN and STRICTLY BELOW VT_MAX on each of the VT_RUN (5) straddle points immediately
#                          before it: the calm has to have lasted, not just touched.  A single point under 1.00 is not a signal.
#   The gates         every one of these must hold as well:
#                       * the nearest OPTION expiry is ONLY_DTE days away (0: expiry day itself -- this book was measured on
#                          DTE 0 alone and on nothing else)
#                       * inside the WINDOW (checked each minute, not just on a bar close), and before EXIT_AT
#                       * at most MAX_ENTRIES_PER_DAY entries in a day
#                       * ONE position at a time, across every underlying
#   The exits         first to fire.  The two that carry the book are VT and the ROLL; the tick-based target/stop are OPTIONAL
#                     and were NOT part of the measured book (leave them None in params.ini to match it):
#                       VT        the position is CLOSED the moment VT reaches VT_OUT (1.025): vol is being bid, the premium
#                                 sold is no longer cheap.  Then the five filters are waited for all over again.
#                       ROLL      if the Synthetic has fallen ROLL_DROP (50) points from the level it was at when THIS position
#                                 opened, the spread is closed and a FRESH one is opened AT THAT SAME MINUTE around the new
#                                 money.  The roll does NOT wait for the filters: the position follows the index down.  The roll
#                                 leg itself nets about zero -- what it does is stop the short strike going deep in the money,
#                                 which is what turned this book from a loss into a profit.
#                       target    +TARGET_PCT of the credit taken, on every TICK of either leg.  None = off.
#                       stop      -STOP_PCT of the credit taken, with the usual trail if TRAIL_TRIGGER_PCT is set.  None = off.
#                       time      EXIT_AT (15:10): the automation is stopped the way algo_stop does it (pause, square up, a
#                                 minute later unsubscribe every portfolio, then the script stops).  No entry is made after it.
#   The order         TWO NEW portfolios per trade (one per leg), each ONE `subscribe` with the CrossOrder fields:
#                     {"strategyname": "CrossOrder", "TOKEN": <the PE>, "SIDE": 1|2, "QTY": n lots, "SERVERCODE": 26286, ...}
#                     The SHORT leg is sent SIDE 2 (sell) and the LONG leg SIDE 1 (buy): this is a CREDIT spread.
#   Needs             the master; the candles for the FUTURES (the straddle is built from them); the straddle running with
#                     vt=True; vt_refresh() run before the open; and saved straddle_<day>.parquet files reaching back far enough
#                     for V_CYCLES expiry cycles (absolute_warm() preloads them).
#
# MARGIN, not max loss: SPAN blocks about Rs 40,000 against a 100-point NIFTY vertical whose own worst case is about Rs 4,400.
# One position at a time, so one lot of that margin funds the whole book.
#
# EVERYTHING is inside the function run_dipbounce_put(). The only names left in the terminal:
#   dipput_status()   dipput_exit_all()   dipput_stop()
# Positions are kept in the script only: if you stop it or Deephaven restarts while a position is open, it no longer knows about
# it (square it up from the console).

def run_dipbounce_put():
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
    # Every value below is read from params.ini in this folder, section [dipput].
    # Change a number there, not here; this block only names what the script needs.
    PARAMS_SECTION = "dipput"
    P = _params(PARAMS_SECTION)

    USER = P["USER"]
    STRATEGY = P["STRATEGY"]
    UNDERLYINGS = P["UNDERLYINGS"]
    V_MIN_SESSIONS = P["V_MIN_SESSIONS"]
    V_LEVEL = P["V_LEVEL"]
    V_CYCLES = P["V_CYCLES"]
    PCTILE_MAX = P["PCTILE_MAX"]
    V_RANGE_MAX = P["V_RANGE_MAX"]
    SYNTH_RANGE_MAX = P["SYNTH_RANGE_MAX"]
    VT_MAX = P["VT_MAX"]
    VT_RUN = P["VT_RUN"]
    VT_OUT = P["VT_OUT"]
    ROLL_DROP = P["ROLL_DROP"]
    ONLY_DTE = tuple(P["ONLY_DTE"])
    WINDOW = (_ptime(P, "WINDOW_START"), _ptime(P, "WINDOW_END"))
    EXIT_AT = _ptime(P, "EXIT_AT")
    STOP_PCT = P["STOP_PCT"]
    TRAIL_TRIGGER_PCT = P["TRAIL_TRIGGER_PCT"]
    TRAIL_DROP_PCT = P["TRAIL_DROP_PCT"]
    TARGET_PCT = P["TARGET_PCT"]
    MAX_ENTRIES_PER_DAY = P["MAX_ENTRIES_PER_DAY"]
    STOP_DAY_ON_PROFIT = P["STOP_DAY_ON_PROFIT"]
    STRADDLE_N = P["STRADDLE_N"]
    ENGINE = P["ENGINE"]
    MAX_PORTFOLIOS = P["MAX_PORTFOLIOS"]
    UNSUB_AFTER_S = P["UNSUB_AFTER_S"]
    TICK_EXITS = P["TICK_EXITS"]
    FEED_TABLE = P["FEED_TABLE"]
    FAIL_COOLDOWN_S = P["FAIL_COOLDOWN_S"]
    LEG_FILL_WAIT_S = P["LEG_FILL_WAIT_S"]
    # ==========================================================================

    if not (0 <= PCTILE_MAX <= 100) or not (0 <= V_RANGE_MAX <= 1) or not (0 <= SYNTH_RANGE_MAX <= 1):
        raise ValueError("PCTILE_MAX must be 0 to 100, and V_RANGE_MAX / SYNTH_RANGE_MAX 0 to 1")
    if not (isinstance(VT_RUN, int) and VT_RUN >= 0) or not (VT_OUT > VT_MAX):
        raise ValueError("VT_RUN must be a whole number from 0, and VT_OUT above VT_MAX (the exit is a RISE in VT, the entry needs it low)")
    if ROLL_DROP is not None and not ROLL_DROP > 0:
        raise ValueError("ROLL_DROP must be above 0 (points the Synthetic falls before the spread is rolled down), or None for no roll")
    if not (isinstance(MAX_ENTRIES_PER_DAY, int) and MAX_ENTRIES_PER_DAY >= 1) or not (isinstance(V_MIN_SESSIONS, int) and 1 <= V_MIN_SESSIONS <= V_CYCLES):
        raise ValueError("MAX_ENTRIES_PER_DAY must be a whole number from 1, and V_MIN_SESSIONS from 1 to V_CYCLES")
    if V_LEVEL not in ("intraday", "intraweek", "intramonth", "intradte") or not (isinstance(V_CYCLES, int) and 1 <= V_CYCLES <= 400):
        raise ValueError("V_LEVEL must be 'intradte' (one day per expiry cycle, same days to expiry as today -- what V should be ranked "
                         "against) or one of 'intraday' / 'intraweek' / 'intramonth', and V_CYCLES a whole number from 1 to 400")
    if not ONLY_DTE:
        raise ValueError("ONLY_DTE must name at least one days-to-expiry value; this book was measured on (0,) and on nothing else")
    if not (LEG_FILL_WAIT_S > 0):
        raise ValueError("LEG_FILL_WAIT_S must be above 0: how long the long PE has to fill before the trade is given up on. The short "
                         "PE is only sold once the long is CONFIRMED FILLED, so nothing is ever naked while this is waiting")
    if not (WINDOW[0] < EXIT_AT and isinstance(MAX_PORTFOLIOS, int) and MAX_PORTFOLIOS >= 0 and (UNSUB_AFTER_S is None or UNSUB_AFTER_S >= 0)
            and ((TRAIL_TRIGGER_PCT is None) == (TRAIL_DROP_PCT is None)) and (TRAIL_TRIGGER_PCT is None or (TRAIL_TRIGGER_PCT > 0 and TRAIL_DROP_PCT > 0))
            and (TARGET_PCT is None or TARGET_PCT > 0) and (STOP_PCT is None or STOP_PCT > 0)):
        raise ValueError("EXIT_AT must be after the window opens, TRAIL_TRIGGER_PCT and TRAIL_DROP_PCT must both be None or both set and "
                         "above 0, and TARGET_PCT / STOP_PCT (if set) above 0")
    if (TARGET_PCT is not None or STOP_PCT is not None) and not TICK_EXITS:
        raise ValueError("a TARGET_PCT or STOP_PCT needs TICK_EXITS True: the PE legs have no candles, so ticks are the only price source "
                         "an open position's %-of-credit exit can be checked on")
    for name, cfg in UNDERLYINGS.items():
        if not (cfg.get("QTY", 0) >= 1 and cfg.get("SHORT_OFF") is not None and cfg.get("LONG_OFF") is not None
                and cfg["SHORT_OFF"] > cfg["LONG_OFF"]):
            raise ValueError(f"{name!r}: QTY must be at least 1 lot, and SHORT_OFF must be ABOVE LONG_OFF -- the SHORT PE is the HIGHER "
                             f"strike, which is what makes this a CREDIT spread (+1 / -1 straddles the money, the 1:1 pair)")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                                  # taken here, in the terminal: the table listener threads have none, and absolute() reads tables
    except Exception:                                              # (not in Deephaven, such as in a test)
        exec_ctx = nullcontext()

    nats_connect(user=USER, client=STRATEGY)                       # only checks the NATS service is up and this user may send
    registry_connect()                                             # ... and the portfolio registry. Neither starts anything.
    algo_start(USER, STRATEGY)                                     # its book (portfolio numbers) and its own sending switch, which starts OFF

    if current().get("straddle") is None:                          # the Synthetic/V/VT filters come from the straddle series: start it here
        try:
            straddle_start(STRADDLE_N, vt=True)                    # vt=True: the VT gate and the VT exit both read the straddle's own VT column
            print(f"{STRATEGY}: the straddle was not running: straddle_start({STRADDLE_N}, vt=True) sent from here (it needs the candles WITH "
                  f"the options; it is stopped by the end-of-day step)")
        except Exception as e:
            print(f"{STRATEGY}: the straddle could not be started ({e}); nothing can be entered until it runs: "
                  f"straddle_start({STRADDLE_N}, vt=True), with the options in the candles")
    else:
        print(f"{STRATEGY}: the straddle is already running, its Synthetic/V/VT are used as they are")

    # ---- the nearest option expiry (fixed for the day: what straddle_series and `strikes()` are both read against) --------------------
    def setup(name):
        exp = expiries(name, "OPT", show=False)
        if not exp:
            print(f"{name}: no option expiry found, left out of the trading")
            return None
        return {"key": (name.upper(), exp[0]), "qty": int(UNDERLYINGS[name]["QTY"])}

    def pick_legs(name):
        """The SHORT / LONG PE, picked FRESH off the CURRENT Synthetic and CURRENT strike chain: called only when an entry (or a ROLL)
        actually fires, never cached from startup, so the strikes match where the index really is at that moment.  Called from the
        straddle_series listener thread, so (like the absolute() calls in check_entry) it needs the terminal's query context explicitly."""
        with exec_ctx:
            table = strikes(name, expiry=0, type="PE", show=False)
            if table is None or not len(table):
                return None
            table = table.sort_values("strike").reset_index(drop=True)
        price = state[name].get("last_synth")                      # the SYNTHETIC of the bar that fired, not a candle close
        if not price:
            return None
        atm = int(np.argmin(np.abs(table["strike"].to_numpy(dtype=float) - float(price))))
        cfg = UNDERLYINGS[name]
        ish, il = atm + int(cfg["SHORT_OFF"]), atm + int(cfg["LONG_OFF"])
        if not (0 <= il < len(table) and 0 <= ish < len(table)):
            return None
        return {
            "short_token": int(table.iloc[ish]["token"]), "long_token": int(table.iloc[il]["token"]),
            "short_strike": float(table.iloc[ish]["strike"]), "long_strike": float(table.iloc[il]["strike"]),
        }

    state = {}                                                     # underlying name -> setup() dict, plus the live tracking fields below
    filled = {}                                                    # pf -> the REAL net filled quantity, from orders_trade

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

    pf_side = {}                                                   # pf -> the side that OPENED that leg (2 the short PE, 1 the long PE), so closing fills SUBTRACT
    trade_listener = [None]                                        # [handle] for orders_trade; None until it is up
    for name in UNDERLYINGS:
        info = setup(name)
        if info is None:
            continue
        info.update(day=None, synth_open=None, v_open=None, v_lo=None, v_hi=None,
                    synth_lo=None, synth_hi=None, last_synth_range_pos=None, last_range_pos=None,
                    last_synth_pct=None, last_v_pct=None, last_vt=None, last_synth=None,
                    vt_hist=deque(maxlen=max(1, VT_RUN)), position=None)
        state[name] = info
        cfg = UNDERLYINGS[name]
        print(f"{name}: ready, nearest option expiry {info['key'][1]}, {info['qty']} lot(s); SELL PE ATM{cfg['SHORT_OFF']:+d} / "
              f"BUY PE ATM{cfg['LONG_OFF']:+d}, picked fresh at each entry and at each roll")
    if not state:
        raise ValueError("no underlying could be set up (see the messages above): nothing to trade")

    key_of = {s["key"]: name for name, s in state.items()}
    day_state = {"day": None, "entries": 0, "won": False}
    has_vt = [False]

    def day_now():
        """Today's counters, reset on the first look of a new day."""
        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
        if day_state["day"] != today:
            day_state.update(day=today, entries=0, won=False)
        return day_state

    def dte_of(name):
        """Calendar days to the nearest OPTION expiry -- only ONLY_DTE is traded."""
        try:
            exp = state[name]["key"][1]
            return (date.fromisoformat(str(exp)[:10]) - datetime.now(ZoneInfo("Asia/Kolkata")).date()).days
        except Exception:
            return None

    leg_tokens = {}                                                 # leg token -> underlying name: only the legs of a CURRENTLY open position
    next_slot = {}                                                  # leg token -> its next free portfolio slot
    last_px = {}                                                    # leg token -> its latest known price (fo_market_data only)
    last_fail = {}                                                  # underlying name -> when its last entry attempt failed (FAIL_COOLDOWN_S)
    counts = {}

    def count(key):
        counts[key] = counts.get(key, 0) + 1

    def in_window():
        now = datetime.now(ZoneInfo("Asia/Kolkata")).time()
        return WINDOW[0] <= now <= WINDOW[1] and now < EXIT_AT

    def past_exit():
        return datetime.now(ZoneInfo("Asia/Kolkata")).time() >= EXIT_AT

    # ---- the live tracking: Synthetic / V / VT from every new straddle_series point ----------------------------------------------------
    def update_tracking(name, synth, v, vt=None):
        """One straddle_series point for `name`: update its running range / open trackers and the VT history that filter 5 reads.
        Used both for the backfill (today's points published before this script was pasted) and for every new live point; the backfill
        does not call check_entry, so it never fires a stale signal from earlier in the day -- but it DOES fill the VT history, so
        filter 5 is right from the very first live point."""
        st = state[name]
        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
        if st["day"] != today:                                 # a new day: the running trackers restart from this first point
            st.update(day=today, synth_open=None, v_open=None, v_lo=None, v_hi=None,
                      synth_lo=None, synth_hi=None, last_synth_range_pos=None, last_range_pos=None,
                      last_vt=None, vt_hist=deque(maxlen=max(1, VT_RUN)))
        synth, v = float(synth), float(v)
        if not (synth == synth and synth > 0 and v == v):       # NaN or a non-positive Synthetic: cannot use this point
            return
        if st["synth_open"] is None:
            st["synth_open"] = synth
        if st["v_open"] is None:
            st["v_open"] = v
        st["last_synth_pct"] = (synth / st["synth_open"] - 1.0) * 100.0
        st["synth_lo"] = synth if st["synth_lo"] is None else min(st["synth_lo"], synth)
        st["synth_hi"] = synth if st["synth_hi"] is None else max(st["synth_hi"], synth)
        st["last_synth_range_pos"] = (((synth - st["synth_lo"]) / (st["synth_hi"] - st["synth_lo"]))
                                      if st["synth_hi"] > st["synth_lo"] else None)
        st["v_lo"] = v if st["v_lo"] is None else min(st["v_lo"], v)
        st["v_hi"] = v if st["v_hi"] is None else max(st["v_hi"], v)
        st["last_v_pct"] = (v / st["v_open"] - 1.0) * 100.0
        st["last_range_pos"] = ((v - st["v_lo"]) / (st["v_hi"] - st["v_lo"])) if st["v_hi"] > st["v_lo"] else None
        prev_vt = st["last_vt"]                                    # the PREVIOUS point's VT joins the run history before this one is stored
        if VT_RUN:
            st["vt_hist"].append(prev_vt)
        vt = None if vt is None or vt != vt else float(vt)         # the straddle series own VT column; NaN = not known yet
        st["last_vt"] = vt
        st["last_synth"] = synth

    def vt_run_ok(st):
        """Filter 5: VT was KNOWN and STRICTLY BELOW VT_MAX on each of the VT_RUN points BEFORE this one.  A short history (the first
        minutes of the day) cannot satisfy it, so nothing is entered then -- which is what the backtest did."""
        if not VT_RUN:
            return True
        hist = list(st["vt_hist"])
        if len(hist) < VT_RUN:
            return False
        return all(h is not None and h == h and h < VT_MAX for h in hist[-VT_RUN:])

    def backfill_straddle():
        """straddle_series' points published today BEFORE this script was pasted: without this, the open / running-range trackers and the
        VT history would wrongly start from paste time instead of the session's actual open, since `watch()` below only sees NEW points."""
        table = current().tables.get("straddle_series")
        if table is None:
            return
        has_vt[0] = "VT" in list(getattr(table, "column_names", []) or [])
        if not has_vt[0]:
            print(f"{STRATEGY}: straddle_series has no VT column, so the VT gate can never pass and NOTHING will be entered. Restart the "
                  f"straddle with straddle_start({STRADDLE_N}, vt=True) -- and vt_refresh() must have run, or VT is empty even then.")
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
        """Every new straddle_series point (about once a minute): update the tracking, then -- IN THIS ORDER -- manage an open position
        (the VT exit and the ROLL are both read off this point, not off ticks) and only then look for a new entry.  A roll closes and
        re-opens inside the same minute, so manage_bar() may itself open the next position."""
        cols = ["Time", "Symbol", "Expiry", "Synthetic", "V"] + (["VT"] if has_vt[0] else [])
        ch = update.added(cols)
        if ch is not None:
            vts = ch["VT"] if has_vt[0] else [None] * len(ch["Symbol"])
            for sym, exp, synth, v, vt in zip(ch["Symbol"], ch["Expiry"], ch["Synthetic"], ch["V"], vts):
                name = key_of.get((str(sym), str(exp)))
                if name is None:
                    continue
                update_tracking(name, synth, v, vt)
                manage_bar(name)                                   # VT_OUT and the ROLL
                check_entry(name)
        if past_exit() and not stopping:
            stopping.append(True)
            threading.Thread(target=time_stop, name=f"{STRATEGY}-time-exit", daemon=True).start()

    def manage_bar(name):
        """The two exits that are read off a straddle point, not off a tick.  VT first: if vol is being bid the position goes, and the
        roll is pointless.  Then the roll -- which closes and immediately RE-OPENS around the new money, filters or no filters."""
        st = state[name]
        pos = st["position"]
        if pos is None or pos["state"] != "open":
            return
        vt = st.get("last_vt")
        if vt is not None and vt >= VT_OUT:
            leave(name, f"VT {vt:.3f} >= {VT_OUT}")
            return
        synth = st.get("last_synth")
        if ROLL_DROP is not None and synth and synth <= pos["spot"] - ROLL_DROP:
            pos["roll"] = True                                     # settled() re-opens once BOTH legs are really closed
            leave(name, f"roll: the Synthetic is {pos['spot'] - synth:.0f} pts below the {pos['spot']:.0f} it was entered at")

    def check_entry(name):
        """The five filters.  Every live one is a column of the straddle series itself -- Synthetic, V and VT -- and the one historical
        filter ranks V against the SAVED straddle days.  Nothing here reads the candles."""
        st = state[name]
        day = day_now()
        if any(s2["position"] is not None for s2 in state.values()):       # one position at a time, across every underlying
            return
        if not in_window() or not algo_sending(STRATEGY):
            return
        if day["entries"] >= MAX_ENTRIES_PER_DAY:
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
            return                                                          # 1. the Synthetic is in the bottom of its own day
        if not (st.get("last_range_pos") is not None and st["last_range_pos"] <= V_RANGE_MAX):
            return                                                          # 2. ... and so is V
        vt = st.get("last_vt")
        if vt is None:
            count("refused by VT (not known)")                              # before 09:30, after the expiry cut-off, or vt=False
            return
        if vt > VT_MAX:
            count("refused by VT (vol being bid)")                          # 4. above 1 is the opposite of the calm this sells into
            return
        if not vt_run_ok(st):
            count(f"refused by the VT run (needs {VT_RUN} points below {VT_MAX} first)")
            return                                                          # 5. the calm has to have lasted
        count("looked at")
        try:
            with exec_ctx:                                                  # reads the saved straddle_<day>.parquet files
                r_v = absolute("v", V_LEVEL, name, V_CYCLES, ref="open")    # V is a straddle COST: same days to expiry, not calendar days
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
            print(f"{name}: entry {day['entries']} of {MAX_ENTRIES_PER_DAY} today (DTE {dte}, VT {vt:.3f} after {VT_RUN} points below "
                  f"{VT_MAX}, Synthetic {st['last_synth_range_pos']:.2f} and V {st['last_range_pos']:.2f} of today's range, V percentile "
                  f"{r_v.pctile:.0f} of {r_v.n_valid} sessions)")

    # ---- the orders ------------------------------------------------------------------------------------------------------------------
    def cross_order(token, side, qty):
        return {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty)}

    def send_leg(pf, token, side, qty):
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "subscribe", cross_order(token, side, qty), user=USER, client=STRATEGY)   # honours this strategy's own switch

    def send_exit(pf):
        svc = current().get("nats") or NO_SERVICE
        return svc.squareup(pf, user=USER, client=STRATEGY)                 # the plugin's SquareUpEvent closes the position

    live = set()                                                   # portfolios this script holds in the engine
    at_limit_said = []

    def release(pf, token):
        try:
            svc = current().get("nats") or NO_SERVICE
            fut = svc.unsubscribe(pf, token, user=USER, client=STRATEGY)
            fut.add_done_callback(lambda f: (live.discard(pf), at_limit_said.clear()))
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); it keeps its slot until the stop")

    def exit_reason(pos, move):
        """Why `move` -- the SPREAD's P&L as a % of the CREDIT TAKEN -- should exit now, or None.  A credit spread makes money as it gets
        CHEAPER, so move = (credit - what it is worth now) / credit.  These are the OPTIONAL tick exits: with TARGET_PCT and STOP_PCT both
        None (the measured book) this never fires and the position is carried by the VT exit, the roll and the close."""
        pos["peak"] = move if pos.get("peak") is None else max(pos["peak"], move)
        if TARGET_PCT is not None and move >= TARGET_PCT:
            return f"target {move:+.2f}%"
        if TRAIL_TRIGGER_PCT is not None and pos["peak"] >= TRAIL_TRIGGER_PCT:
            pos["trailing"] = True
        if pos["trailing"]:
            if move <= pos["peak"] - TRAIL_DROP_PCT:
                return f"trail {move:+.2f}% (peak {pos['peak']:+.2f}%)"
        elif STOP_PCT is not None and move <= -STOP_PCT:
            return f"stop-loss {move:+.2f}%"
        return None

    def divisor_of(token):
        """The contract's own divisor from the master (100 for NSE options), else the market's default."""
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    def feed_price(token):
        """A PE leg's current price straight from the live feed (fo_market_data), not candles: a one-off snapshot read, used only to get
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
        """The tick exits: the spread's move against the CREDIT taken, from the two legs' latest known fo_market_data prices."""
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open":
            return
        if TARGET_PCT is None and STOP_PCT is None:
            return                                                 # the measured book: the straddle-point exits carry it
        short_px, long_px = last_px.get(pos["short_token"]), last_px.get(pos["long_token"])
        if not short_px or not long_px or not pos["credit"]:
            return
        move = 100.0 * (pos["credit"] - (short_px - long_px)) / pos["credit"]
        why = exit_reason(pos, move)
        if why is not None:
            leave(name, why)

    def untrack_legs(pos):
        """Drop a closed position's leg tokens from tick routing (a later entry picks its own strikes again)."""
        for tok in (pos["short_token"], pos["long_token"]):
            leg_tokens.pop(tok, None)
            last_px.pop(tok, None)
        tick_track((pos["short_token"], pos["long_token"]), False)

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
                if leg == "long":                                   # the LONG is leg 1: nothing was sold against it, so nothing can be
                    st["position"] = None                           # naked and nothing is open. This is exactly why it goes first.
                    live.discard(pos["pf_short"]); live.discard(pos["pf_long"])
                    untrack_legs(pos)
                else:                                               # the SHORT was refused while the long is already filled and held:
                    pos["state"] = "open"                           # a lone long PE. Not naked, but not the trade -- close it.
                    leave(name, "the short leg's entry was refused; the long leg is held alone and is closed")
            elif pos.get("short_ok") and pos.get("long_ok"):
                pos["state"] = "open"
        elif ok:
            pos[f"{leg}_closed"] = True
            if pos.get("short_closed") and pos.get("long_closed"):
                roll = bool(pos.get("roll"))
                st["position"] = None
                untrack_legs(pos)
                if UNSUB_AFTER_S is not None:
                    for tok, pf in ((pos["short_token"], pos["pf_short"]), (pos["long_token"], pos["pf_long"])):
                        timer = threading.Timer(UNSUB_AFTER_S, release, (pf, tok))
                        timer.daemon = True
                        timer.start()
                if roll and in_window() and algo_sending(STRATEGY):
                    if enter(name):                                # the roll: straight back in around the NEW money, no filters
                        count("rolled")
                        print(f"{name}: rolled down into a fresh spread at the new money")
                    else:
                        print(f"{name}: the roll could not be re-entered; the book is flat and waits for the filters again")
        else:
            last_fail[name] = time.time()
            print(f"{name}: {leg} leg exit FAILED ({why}); the position is still open, it is tried again")

    def enter(name):
        """Pick the SHORT / LONG PE fresh off the current Synthetic (pick_legs), then send both legs: the short one SOLD, the long one
        BOUGHT, so the spread is opened for a CREDIT.  True when they were sent (not necessarily filled yet); False when they were not."""
        if len(live) + 2 > MAX_PORTFOLIOS:
            if not at_limit_said:
                at_limit_said.append(True)
                print(f"{STRATEGY}: {len(live)} portfolios held (MAX_PORTFOLIOS {MAX_PORTFOLIOS}); no new entry until an exit has been "
                      f"unsubscribed")
            return False
        legs = pick_legs(name)
        if legs is None:
            print(f"{name}: could not pick the PE strikes right now (no Synthetic, or not enough strikes either side of the money), no trade")
            return False
        s = state[name]
        short_token, long_token = legs["short_token"], legs["long_token"]
        if next_slot.get(short_token, 0) >= 100 or next_slot.get(long_token, 0) >= 100:
            print(f"{name}: all 100 portfolios of the day are used on one of the legs, no trade")
            return False
        a_short = pf_assign(STRATEGY, short_token, short_token, name=f"{name} short PE", slot=next_slot.get(short_token, 0))
        if not a_short:
            return False
        a_long = pf_assign(STRATEGY, long_token, long_token, name=f"{name} long PE", slot=next_slot.get(long_token, 0))
        if not a_long:
            return False
        next_slot[short_token] = next_slot.get(short_token, 0) + 1
        next_slot[long_token] = next_slot.get(long_token, 0) + 1
        live.add(a_short["pf"]); live.add(a_long["pf"])
        entry_short, entry_long = feed_price(short_token), feed_price(long_token)
        if not entry_short or not entry_long:
            print(f"{name}: no feed price yet for one of the legs, no trade")
            live.discard(a_short["pf"]); live.discard(a_long["pf"])
            return False
        credit = entry_short - entry_long
        if credit <= 0:
            print(f"{name}: the spread is quoted at a DEBIT ({credit:+.2f}): the short strike is not above the long one in price, no trade")
            live.discard(a_short["pf"]); live.discard(a_long["pf"])
            return False
        leg_tokens[short_token], leg_tokens[long_token] = name, name
        last_px[short_token], last_px[long_token] = entry_short, entry_long
        s["position"] = pos = {"pf_short": a_short["pf"], "pf_long": a_long["pf"], "qty": s["qty"],
                               "short_token": short_token, "long_token": long_token,
                               "short_strike": legs["short_strike"], "long_strike": legs["long_strike"],
                               "entry_short": entry_short, "entry_long": entry_long, "credit": credit,
                               "spot": float(s["last_synth"]), "width": legs["short_strike"] - legs["long_strike"],
                               "state": "entering", "trailing": False, "peak": None, "roll": False,
                               "short_ok": None, "long_ok": None, "short_sent": False}
        pf_side[a_short["pf"]], pf_side[a_long["pf"]] = 2, 1       # so on_trade can net each leg's fills: the short PE is sold, the long bought
        tick_track((short_token, long_token), True)
        print(f"{name}: leg 1 of 2 -- BUY {s['qty']} lot(s) {legs['long_strike']:g} PE at {entry_long:g} on PF {a_long['pf']}. The "
              f"{legs['short_strike']:g} PE is SOLD only once this has FILLED (PF {a_short['pf']} is reserved for it). Quoted net "
              f"CREDIT {credit:+.2f} on a {pos['width']:g} pt width, so the worst case is {pos['width'] - credit:.2f} pts; "
              f"Synthetic {pos['spot']:.0f}")
        send_leg(a_long["pf"], long_token, 1, s["qty"]).add_done_callback(lambda f: settled(name, "long", "enter", f))
        t = threading.Timer(LEG_FILL_WAIT_S, long_fill_timeout, (name, a_long["pf"]))
        t.daemon = True
        t.start()
        return True

    def send_short(name):
        """LEG 2: SELL the short PE, now that the long one is CONFIRMED FILLED. Called from on_trade, so it runs the moment the fills
        land. The spread is legged in on purpose: until the long PE is really held, selling the short would leave a NAKED SHORT PUT,
        which on expiry day is the one thing this structure exists to avoid.

        The cost is that the credit is not locked in at the signal -- the short goes out at whatever it is worth now. If the spread has
        inverted in the meantime, selling would open it for a DEBIT, so the long is closed instead and no short is sent."""
        pos = state[name]["position"]
        if pos is None or pos["short_sent"] or pos["state"] not in ("entering", "open"):
            return
        short_px = last_px.get(pos["short_token"]) or pos["entry_short"]
        long_px = last_px.get(pos["long_token"]) or pos["entry_long"]
        if short_px and long_px and short_px - long_px <= 0:
            pos["short_sent"] = True                               # nothing will be sent on it; mark it so the exit does not wait
            pos["short_ok"] = False
            pos["state"] = "open"
            print(f"{name}: the {pos['short_strike']:g} PE is now worth no more than the long one ({short_px:g} vs {long_px:g}): "
                  f"selling it would open the spread for a DEBIT. No short is sent; the long leg is closed instead.")
            leave(name, "the spread inverted before the short leg could be sold")
            return
        pos["short_sent"] = True
        pos["credit"] = short_px - pos["entry_long"]               # the credit really taken, against the long's own entry
        print(f"{name}: leg 2 of 2 -- the long {pos['long_strike']:g} PE has filled, SELL {pos['qty']} lot(s) "
              f"{pos['short_strike']:g} PE at {short_px:g} on PF {pos['pf_short']} (net CREDIT {pos['credit']:+.2f})")
        send_leg(pos["pf_short"], pos["short_token"], 2, pos["qty"]).add_done_callback(
            lambda f: settled(name, "short", "enter", f))

    def settle_entry(name):
        """Both legs are confirmed filled: replace the pre-trade ESTIMATES with the real execution prices, and with them the CREDIT
        that every %-of-credit exit is measured against. Printed once, so the real credit is in the log beside the quoted one."""
        pos = state[name]["position"]
        if pos is None or pos.get("settled"):
            return
        s_px = avg_fill(pos["pf_short"], pos["short_token"])
        l_px = avg_fill(pos["pf_long"], pos["long_token"])
        if not s_px or not l_px:
            return
        pos["settled"] = True
        was = pos["credit"]
        pos["entry_short"], pos["entry_long"] = s_px, l_px
        pos["credit"] = s_px - l_px
        print(f"{name}: both legs filled -- sold {pos['short_strike']:g} at {s_px:g}, bought {pos['long_strike']:g} at {l_px:g}, so "
              f"the REAL credit is {pos['credit']:+.2f} (quoted {was:+.2f}, {pos['credit'] - was:+.2f} of legging-in slip). Every "
              f"%-of-credit exit is measured against the real one from here.")
        if pos["credit"] <= 0:
            print(f"{name}: WARNING -- the spread actually opened for a DEBIT ({pos['credit']:+.2f}). It is defined-risk either way, "
                  f"but there is no credit to decay: consider closing it with dipput_exit_all().")

    def long_fill_timeout(name, pf):
        """The long leg never filled inside LEG_FILL_WAIT_S, so the short was never sent. Nothing is naked -- that is the whole point of
        buying first -- but a long PE sitting there alone is not the trade either, so it is closed and the filters are waited for again."""
        pos = state[name]["position"]
        if pos is None or pos["pf_long"] != pf or pos["short_sent"]:
            return
        got, raw = lots_filled(pf, pos["long_token"]), filled.get(pf, 0)
        pos["state"] = "open"
        pos["short_sent"], pos["short_ok"] = True, False
        if got >= pos["qty"] > 0:                                  # the market did its part: something on OUR side did not
            print(f"{name}: the long leg FILLED IN FULL ({got} of {pos['qty']} lot(s) = {raw} qty) but the short was never sold "
                  f"inside {LEG_FILL_WAIT_S}s. That is not a market problem -- the fill arrived and nothing acted on it. Look for "
                  f"a listener error in the log. Closing the long leg.")
        elif got > 0:
            print(f"{name}: the long leg filled only {got} of {pos['qty']} lot(s) ({raw} qty) after {LEG_FILL_WAIT_S}s and the "
                  f"short was never sold; closing the long leg rather than hold half a spread")
        else:
            print(f"{name}: the long leg did not fill at all inside {LEG_FILL_WAIT_S}s ({raw} qty); nothing was sold against it, "
                  f"so nothing is open. Squaring up the long leg's portfolio and waiting for the filters again.")
        leave(name, f"the long leg did not complete inside {LEG_FILL_WAIT_S}s")

    def leave(name, why):
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open":
            return
        pos["state"] = "exiting"
        if STOP_DAY_ON_PROFIT and not pos.get("roll") and not why.startswith("stop-loss"):
            short_px, long_px = last_px.get(pos["short_token"]), last_px.get(pos["long_token"])
            if short_px and long_px and pos["credit"]:
                if pos["credit"] - (short_px - long_px) > 0:
                    day_now()["won"] = True                        # closed green: no further entry today
                    print(f"{STRATEGY}: {name} closed in profit -- no more entries today (STOP_DAY_ON_PROFIT)")
        now_val = (last_px.get(pos["short_token"], float("nan")) - last_px.get(pos["long_token"], float("nan")))
        sold = bool(pos.get("short_ok"))                           # whether the short PE was ever actually sold (leg 2 may never have gone)
        print(f"{name}: {why}, closing ("
              + (f"credit {pos['credit']:+.2f}, worth {now_val:+.2f} now, so {pos['credit'] - now_val:+.2f} pts" if sold
                 else "the short leg was never sold, so only the long leg is held")
              + ")")
        if sold:                                                   # buy the SHORT back first: squaring the long first and then failing
            send_exit(pos["pf_short"]).add_done_callback(lambda f: settled(name, "short", "exit", f))      # on the short would leave a
        else:                                                      # naked short put, which is what this ordering exists to prevent
            pos["short_closed"] = True                             # nothing was ever sold on it: it needs no exit
        send_exit(pos["pf_long"]).add_done_callback(lambda f: settled(name, "long", "exit", f))

    # ---- tick exits: the spread's move, checked on every price tick of EITHER leg (the PE legs' only price source) ---------------------
    tick_state = []                                                # [the table of open legs' tokens, the tick listener]

    def on_tick(update, is_replay):
        """Every price tick of a leg token with an open position (the engine filters the feed).  fo_market_data is a last_by("PF") table:
        a token's first tick arrives as an added row, every one after that as a modified row -- both must be read."""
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

    tick_jobs = queue.Queue()                                      # (token, add?) jobs for the one worker thread: Deephaven refuses an input-table edit from inside a listener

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
        """The ticks keep last_px current (so status() and the exit prints are real) and drive the OPTIONAL target/stop.  The VT exit and
        the roll do not need them -- they are read off the straddle points -- so a failure here is a warning, not fatal, UNLESS a
        TARGET_PCT or STOP_PCT is set, which the validation above already refuses without TICK_EXITS."""
        feed = globals().get(FEED_TABLE)
        if feed is None:
            raise RuntimeError(f"no table {FEED_TABLE!r} in this session: start the feed before pasting this script")
        from deephaven import dtypes, input_table
        from deephaven.table_listener import listen
        keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
        ticks = feed.where_in(keys, "token").where("ltp > 0").view(["token", "ltp"])      # in the engine: only the open legs' ticks come through
        old = current().shared.setdefault("tick_handles", {}).pop(STRATEGY, None)
        if old is not None:
            old.stop()                                                                   # pasted again: the old listener goes
        handle = listen(ticks, on_tick)
        current().shared["tick_handles"][STRATEGY] = handle
        old_jobs = current().shared.setdefault("tick_workers", {}).pop(STRATEGY, None)
        if old_jobs is not None:
            old_jobs.put(None)                                                           # pasted again: the old worker goes too
        current().shared["tick_workers"][STRATEGY] = tick_jobs
        tick_state[:] = [keys, handle]
        threading.Thread(target=tick_worker, name=f"{STRATEGY}-tick-keys", daemon=True).start()
        print(f"{STRATEGY}: the legs' prices are followed on every tick of {FEED_TABLE}"
              + ("; target/stop are checked on them" if (TARGET_PCT is not None or STOP_PCT is not None)
                 else "; no target/stop is set, so the VT exit, the roll and EXIT_AT are the only exits (the measured book)"))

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
            pos = state[name]["position"]
            if pos is not None:
                pos["roll"] = False                                # a hand exit is not a roll: it does not re-open
            leave(name, "exit_all")

    def on_trade(update, is_replay):
        """orders_trade: its PF is wire-level (USER * PF_PER_USER + the book's pf), converted back before matching.

        No quantity decision depends on this -- both legs are closed with `squareup`, which closes whatever the engine really holds --
        but the TIMING does: a confirmed fill on the LONG leg is what releases leg 2 (send_short). That test is `filled >= qty`, which
        is right whichever unit the engine reports fill_quantity in SO LONG AS QTY IS 1 LOT: with QTY above 1 and a units-reporting
        engine (NIFTY's lot size is 75), a single lot's fill already exceeds the lot count and would release the short early, against a
        long leg that is only partly filled. The startup check below says so if QTY is above 1."""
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
                        settle_entry(nm)                           # both legs in: the REAL credit replaces the quoted one
            except Exception as e:
                print(f"{STRATEGY}: a fill row could not be handled ({e!r}); the listener is kept alive so later fills still "
                      f"arrive, but check this -- leg 2's release and the position's size both read these numbers")

    def start_trade_listener(attempt=1):
        """orders_trade is a plain console table, not a service's own, so it may not be in the session yet when this script starts."""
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
        """(short, long) really filled, or ('?', '?') while orders_trade is not being followed.  One leg short of the other is a NAKED
        short put, which on expiry day is the one thing this structure must never be, so it is shown per leg."""
        if trade_listener[0] is None:
            return "?", "?"
        return lots_filled(pos["pf_short"], pos["short_token"]), lots_filled(pos["pf_long"], pos["long_token"])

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
                short_px, long_px = last_px.get(pos["short_token"], float("nan")), last_px.get(pos["long_token"], float("nan"))
                now_val = short_px - long_px
                move = 100.0 * (pos["credit"] - now_val) / pos["credit"] if pos["credit"] else float("nan")
                got_short, got_long = legs_filled(pos)
                roll_at = pos["spot"] - ROLL_DROP if ROLL_DROP is not None else float("nan")
                print(f"   {name:12} {pos['qty']} lot(s) ordered, filled {got_short}/{got_long}  SELL {pos['short_strike']:g} PE / BUY "
                      f"{pos['long_strike']:g} PE  credit {pos['credit']:+.2f} now {now_val:+.2f} ({move:+.2f}%)  entered at Synthetic "
                      f"{pos['spot']:.0f}, rolls below {roll_at:.0f}, out on VT >= {VT_OUT}  PF {pos['pf_short']}/{pos['pf_long']} "
                      f"{pos['state']}")
            else:
                def _f(x):
                    return "-" if x is None else f"{x:.2f}"
                hist = [h for h in s.get("vt_hist", ()) if h is not None and h == h]
                print(f"   {name:12} flat   DTE {dte_of(name)}  synth-range {_f(s.get('last_synth_range_pos'))}  "
                      f"v-range {_f(s.get('last_range_pos'))}  VT {_f(s.get('last_vt'))}  run {sum(1 for h in hist if h < VT_MAX)}/{VT_RUN}"
                      f"  (need <= {SYNTH_RANGE_MAX}, <= {V_RANGE_MAX}, <= {VT_MAX}, DTE in {ONLY_DTE})")
        print("   signals: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none yet"))

    try:                                                           # read the earlier sessions NOW (one read per day file), not at the first signal
        absolute_warm("v", V_LEVEL, sorted(state), V_CYCLES, ref="open")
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
        algo_stop(STRATEGY, pause=False)                           # square up + unsubscribe every portfolio, wait for it, then stop

    shared = globals()
    shared["dipput_status"], shared["dipput_exit_all"], shared["dipput_stop"] = status, exit_all, stop
    nats_send(True, client=STRATEGY)                               # NOW it may send. Stop just this automation: nats_send(False, client=STRATEGY)


run_dipbounce_put()
