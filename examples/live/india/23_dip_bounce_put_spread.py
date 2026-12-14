# INDIA "OVERSOLD BOUNCE" PUT CREDIT SPREAD + MultiCross: a plain script (functions, no class). Paste in the India server's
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
#                       target    +TARGET_PCT of the credit, as the plugin's M2M_TARGET (rupees).  None = off.
#                       stop      -STOP_PCT of the credit, as the plugin's M2M_LIMIT; the trail (TRAIL_TRIGGER_PCT) RAISES that
#                                 limit by an apply from here, never lowers it.  None = off.
#                       time      EXIT_AT (15:10): every position squared up, every portfolio unsubscribed, then the script stops.
#                     The VT exit and the roll send a `squareup`; the plugin buys the short back first, then sells the long.
#   The order         ONE NEW portfolio per trade, ONE `subscribe` to MultiCross:
#                     {"strategyname": "MultiCross", "TOKEN1": <long PE>, "SIDE1": 1, "QTY1": 1, "TOKEN2": <short PE>,
#                      "SIDE2": 2, "QTY2": 1, "QTY": lots, "M2M_LIMIT": -Rs or 0, "M2M_TARGET": Rs or 0, "PRICE_DIV": 100, ...}
#                     Leg 1 (the LONG PE, the anchor) is worked passively at the bid; leg 2 (the SHORT PE, a hedge) is crossed
#                     only for what leg 1 has filled, so the short is never bigger than the long.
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
    import math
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
    TRAIL_MIN_STEP_RS = P.get("TRAIL_MIN_STEP_RS", 100)     # the trail re-applies M2M_LIMIT only when the floor rises by this many rupees
    TRAIL_MIN_GAP_S = P.get("TRAIL_MIN_GAP_S", 5.0)        # at least this many seconds between two trail applies
    CLOSE_WAIT_S = P.get("CLOSE_WAIT_S", 120.0)             # stop(): how long to wait for the squared-up positions to be seen flat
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
        if cfg.get("DTE_LEGS") is not None:                        # per DTE: (n-th put BELOW the Synthetic to SELL, n-th to BUY)
            legs = cfg["DTE_LEGS"]
            if not (cfg.get("QTY", 0) >= 1 and isinstance(legs, dict) and legs and all(
                    isinstance(d, int) and len(v) == 2 and 1 <= int(v[0]) < int(v[1]) for d, v in legs.items())):
                raise ValueError(f"{name!r}: QTY must be at least 1 lot, and DTE_LEGS must be {{dte: (sell_n, buy_n)}} with 1 <= sell_n < buy_n "
                                 f"-- the n-th put strictly BELOW the Synthetic; the SHORT is the nearer (higher) one, so it is a CREDIT spread")
            continue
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
        cfg = UNDERLYINGS[name]
        if cfg.get("DTE_LEGS") is not None:
            legs = cfg["DTE_LEGS"].get(dte_of(name))                   # DTE 0: (1, 3); 1-5: (2, 4) ...  a DTE not listed: no trade
            if legs is None:
                return None
            below = [i for i, k in enumerate(table["strike"].to_numpy(dtype=float)) if k < float(price)][::-1]  # STRICTLY below, nearest first
            n_sell, n_buy = int(legs[0]), int(legs[1])
            if len(below) < n_buy:
                return None
            ish, il = below[n_sell - 1], below[n_buy - 1]
        else:
            atm = int(np.argmin(np.abs(table["strike"].to_numpy(dtype=float) - float(price))))
            ish, il = atm + int(cfg["SHORT_OFF"]), atm + int(cfg["LONG_OFF"])
        if not (0 <= il < len(table) and 0 <= ish < len(table)):
            return None
        return {
            "short_token": int(table.iloc[ish]["token"]), "long_token": int(table.iloc[il]["token"]),
            "short_strike": float(table.iloc[ish]["strike"]), "long_strike": float(table.iloc[il]["strike"]),
        }

    state = {}                                                     # underlying name -> setup() dict, plus the live tracking fields below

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
        legs_txt = (", ".join(f"DTE {d}: SELL {v[0]}{'st' if v[0] == 1 else 'nd' if v[0] == 2 else 'rd' if v[0] == 3 else 'th'} / BUY "
                              f"{v[1]}{'st' if v[1] == 1 else 'nd' if v[1] == 2 else 'rd' if v[1] == 3 else 'th'} PE below the Synthetic"
                              for d, v in sorted(cfg["DTE_LEGS"].items()))
                    if cfg.get("DTE_LEGS") is not None else f"SELL PE ATM{cfg['SHORT_OFF']:+d} / BUY PE ATM{cfg['LONG_OFF']:+d}")
        print(f"{name}: ready, nearest option expiry {info['key'][1]}, {info['qty']} lot(s); {legs_txt}, picked fresh at each entry "
              f"and at each roll")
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
    chain_tokens = set()                                            # every PE of the nearest expiry: followed on every tick from the start,
    chain_px = {}                                                   # so the entry reads its legs' prices here (token -> rupees), never by snapshot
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

    # ---- the orders: ONE MultiCross portfolio per trade ------------------------------------------------------------------------------
    # leg 1 (the ANCHOR) is the LONG PE, BUY, worked passively by the plugin; leg 2 (a HEDGE) is the SHORT PE, SELL, which the plugin
    # only crosses for the share of the long that has really filled -- so the short is never bigger than the long, without this script
    # having to release it.  The plugin also holds the STOP (M2M_LIMIT, signed) and the TARGET (M2M_TARGET), both in rupees, and squares
    # up by itself: shorts bought back first, the long sold after.  What stays here: the entry, the TRAIL (an apply that RAISES
    # M2M_LIMIT, never lowers it), the VT exit, the ROLL, the time exit, and the unsubscribe.
    def svc():
        return current().get("nats") or NO_SERVICE

    live = set()                                                   # portfolios this script holds in the engine (open, closing, or waiting to be unsubscribed)
    at_limit_said = []
    pf_of = {}                                                     # pf -> underlying name, while its position is open or closing

    def divisor_of(token):
        """The contract's own divisor from the master (100 for NSE options), else the market's default."""
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    def feed_price(token):
        """A leg's latest price in rupees, from the tick listener's cache: chain_px (every PE of the nearest expiry) or last_px (an open
        leg). NO snapshot: the entry and the roll run inside the straddle_series listener, where Deephaven refuses a snapshot of
        fo_market_data whenever the feed ticked in the same cycle ("Previous values requested ... from update-processing thread").
        None = that strike has not ticked yet today."""
        return chain_px.get(int(token)) or last_px.get(int(token))

    def rupees(pos, pct):
        """`pct` % of the position's basis (the credit per unit), in rupees over the whole position."""
        return pct / 100.0 * pos["basis"] * pos["lot"] * pos["qty"]

    def limit_int(x):
        """A signed M2M_LIMIT in whole rupees.  The plugin reads 0 as OFF, so a floor that rounds to 0 is sent as -1 (break-even)."""
        v = int(math.floor(x))
        return -1 if v == 0 else v

    def set_limits(pos):
        """The plugin's stop and target, from STOP_PCT / TARGET_PCT of the basis.  None = 0 = off."""
        pos["limit"] = limit_int(-rupees(pos, STOP_PCT)) if STOP_PCT else 0
        pos["target"] = max(1, int(math.ceil(rupees(pos, TARGET_PCT)))) if TARGET_PCT else 0

    def sub_payload(pos):
        return {**ENGINE,
                "TOKEN1": int(pos["long_token"]), "SIDE1": 1, "QTY1": 1,     # the anchor: BUY, worked passively
                "TOKEN2": int(pos["short_token"]), "SIDE2": 2, "QTY2": 1,    # the hedge: SELL, only for what the long has filled
                "QTY": int(pos["qty"]),                                      # sets of (1, 1) = lots per leg
                "PRICE_DIV": int(divisor_of(pos["long_token"]) or 100),
                "M2M_LIMIT": int(pos["limit"]), "M2M_TARGET": int(pos["target"]),
                **{f"TOKEN{n}": 0 for n in range(3, 7)}}                      # legs 3-6 unused: token 0 = not subscribed

    def send_limits(name, pos, why):
        """Pause -> apply (M2M_LIMIT, M2M_TARGET) -> UnPause, back to back on the position's own portfolio lane."""
        payload = {"M2M_LIMIT": int(pos["limit"]), "M2M_TARGET": int(pos["target"])}

        async def job(call):
            r = None
            for cmd, pl in (("pause_unpause", {"Action": "Pause"}), ("apply", payload), ("pause_unpause", {"Action": "UnPause"})):
                r = await call(cmd, pl)
                if not bool(getattr(r, "ok", False)):
                    return r
            return r

        def done(f):
            try:
                r = f.result()
                ok, st = bool(getattr(r, "ok", False)), getattr(r, "status", r)
            except Exception as e:
                ok, st = False, repr(e)
            print(f"{name}: PF {pos['pf']} M2M_LIMIT {payload['M2M_LIMIT']} / M2M_TARGET {payload['M2M_TARGET']} "
                  + ("applied" if ok else f"NOT applied ({st}) -- the plugin keeps its previous limits") + f" ({why})")
        svc().submit(pos["pf"], job, user=USER, client=STRATEGY, label="m2m").add_done_callback(done)

    def release(pf, payload):
        try:
            fut = svc().send(pf, "unsubscribe", payload, user=USER, client=STRATEGY)
            fut.add_done_callback(lambda f: (live.discard(pf), at_limit_said.clear()))
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); it keeps its slot until the stop")

    def m2m_now(pos):
        """The position's M2M in rupees from its own fills and the legs' last ticks (LTP).  The plugin's own figure marks a long at the BID
        and a short at the ASK, so it is a little lower than this one; the plugin's is the one its limits act on."""
        total = 0.0
        for tok in (pos["long_token"], pos["short_token"]):
            div = divisor_of(tok) or 1
            px = last_px.get(tok)
            if pos["net"][tok] and not px:
                return None
            total += pos["cash"][tok] / div + pos["net"][tok] * (px or 0.0)
        return total

    def avg_open(pos, tok):
        v = pos["open_val"][tok]
        return (v[0] / v[1]) / (divisor_of(tok) or 1) if v[1] > 0 else None

    def untrack_legs(pos):
        for tok in (pos["long_token"], pos["short_token"]):
            leg_tokens.pop(tok, None)
            last_px.pop(tok, None)
        tick_track([t for t in (pos["long_token"], pos["short_token"]) if t not in chain_tokens], False)   # a chain strike stays followed

    def new_position(name, legs, entry_long, entry_short, lot, pf, extra):
        s = state[name]
        lt, st_ = legs["long_token"], legs["short_token"]
        pos = {"pf": pf, "qty": s["qty"], "lot": lot,
               "long_token": lt, "short_token": st_, "long_strike": legs["long_strike"], "short_strike": legs["short_strike"],
               "entry_long": entry_long, "entry_short": entry_short,
               "net": {lt: 0, st_: 0}, "cash": {lt: 0.0, st_: 0.0}, "open_val": {lt: [0.0, 0], st_: [0.0, 0]},
               "state": "entering", "opened": False, "settled": False, "trailing": False, "peak": None, **extra}
        pos["basis"] = basis_of(entry_long, entry_short)
        set_limits(pos)
        pos["payload"] = sub_payload(pos)
        return pos

    def subscribed(name, pos, future):
        try:
            r = future.result()
            ok, why = bool(r.ok), ("" if r.ok else r.status)
        except Exception as e:
            ok, why = False, repr(e)
        if ok:
            print(f"{name}: PF {pos['pf']} subscribed to MultiCross -- the plugin is working the long leg")
            return
        print(f"{name}: the MultiCross subscribe on PF {pos['pf']} FAILED ({why}); nothing was sent to the market")
        last_fail[name] = time.time()
        if state[name]["position"] is pos:
            state[name]["position"] = None
            pf_of.pop(pos["pf"], None)
            live.discard(pos["pf"])
            untrack_legs(pos)

    def entry_timeout(name, pos):
        """The plugin had LEG_FILL_WAIT_S to fill the whole spread.  If it has not, square up: the plugin cancels what is working and closes
        whatever filled (short first).  Nothing can be naked meanwhile -- the hedge is never sold beyond the long's fills."""
        if state[name]["position"] is not pos or pos["settled"] or pos["state"] != "entering":
            return
        full = pos["qty"] * pos["lot"]
        print(f"{name}: the spread did not fill inside {LEG_FILL_WAIT_S}s (long {pos['net'][pos['long_token']]}/{full}, "
              f"short {-pos['net'][pos['short_token']]}/{full} qty); squaring up whatever filled")
        leave(name, f"the entry did not complete inside {LEG_FILL_WAIT_S}s")

    def leave(name, why):
        pos = state[name]["position"]
        if pos is None or pos["state"] == "exiting":
            return
        pos["state"] = "exiting"
        pos["why"] = why
        m = m2m_now(pos)
        print(f"{name}: {why} -- squareup on PF {pos['pf']} (the plugin buys the short back first)"
              + (f", M2M about {m:+,.0f}" if m is not None else ""))
        svc().squareup(pos["pf"], user=USER, client=STRATEGY).add_done_callback(lambda f: squared(name, pos, f))

    def squared(name, pos, future):
        try:
            r = future.result()
            ok, why = bool(r.ok), ("" if r.ok else r.status)
        except Exception as e:
            ok, why = False, repr(e)
        if not ok:
            last_fail[name] = time.time()
            pos["state"] = "open" if pos["settled"] else "entering"
            print(f"{name}: the squareup of PF {pos['pf']} FAILED ({why}); the position is still open, it is tried again on the next exit")
            return
        pos["squared"] = True
        check_flat(name, pos)

    def check_flat(name, pos):
        """Both legs back to zero after something filled -- whoever closed it (this script, the plugin's M2M limit or target, an
        operator) -- or a squareup acknowledged on a portfolio that never filled at all: the trade is over."""
        if state[name]["position"] is not pos:
            return
        flat = all(v == 0 for v in pos["net"].values())
        if flat and (pos["opened"] or pos.get("squared")):
            finish(name, pos)

    def on_trade(update, is_replay):
        """orders_trade: its PF is wire-level (USER * PF_PER_USER + the book's pf).  The fills are what this script knows of the position:
        the plugin trades it, so every quantity here is the engine's real one (in exchange units -- one NIFTY lot is 65)."""
        ch = update.added(["PF", "token", "buy_sell", "fill_quantity", "fill_price"])
        if ch is None:
            return
        for wire_pf, tok, bs, qty, px in zip(ch["PF"], ch["token"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"]):
            try:                                                   # NEVER let one row kill this listener: Deephaven drops a listener that raises
                pf = int(wire_pf) - USER * PF_PER_USER
                name = pf_of.get(pf)
                if name is None:
                    continue
                pos = state[name]["position"]
                tok = int(tok)
                if pos is None or pos["pf"] != pf or tok not in pos["net"]:
                    continue
                q, p, buy = int(qty), float(px), int(bs) == 1
                if q <= 0:
                    continue
                pos["net"][tok] += q if buy else -q
                pos["cash"][tok] += (-q if buy else q) * p
                if buy == (tok == pos["long_token"]) and p > 0:     # an OPENING fill: the long bought, the short sold
                    v = pos["open_val"][tok]
                    v[0] += p * q
                    v[1] += q
                pos["opened"] = True
                full = pos["qty"] * pos["lot"]
                if (not pos["settled"] and pos["state"] == "entering" and pos["net"][pos["long_token"]] >= full
                        and pos["net"][pos["short_token"]] <= -full):
                    settle_entry(name, pos)
                check_flat(name, pos)
            except Exception as e:
                print(f"{STRATEGY}: a fill row could not be handled ({e!r}); the listener is kept alive")

    def start_trade_listener(attempt=1):
        """orders_trade may not be in the session yet when this script starts: keep looking in the background.  Without it this script
        cannot see a fill, so it cannot tell when the plugin has closed a position -- it says so."""
        table = globals().get("orders_trade")
        if table is None:
            if attempt <= 60:
                t = threading.Timer(10.0, start_trade_listener, (attempt + 1,))
                t.daemon = True
                t.start()
            else:
                print(f"{STRATEGY}: orders_trade never arrived -- fills cannot be seen, so a position the plugin closes is never "
                      f"noticed here. Square up from the console and restart the script.")
            return None
        try:
            from deephaven.table_listener import listen
            trade_listener[0] = listen(table, on_trade, do_replay=False)
            print(f"{STRATEGY}: following orders_trade -- the position is tracked from the engine's own fills")
        except Exception as e:
            print(f"{STRATEGY}: could not follow orders_trade ({e})")
        return trade_listener[0]

    def manage_exit(name):
        """On every tick of either leg: the TRAIL only (the stop and the target are the plugin's).  Once the move has reached
        TRAIL_TRIGGER_PCT, the floor is peak - TRAIL_DROP_PCT; whenever it rises by TRAIL_MIN_STEP_RS rupees or more (and TRAIL_MIN_GAP_S
        seconds have passed since the last one), the new floor is applied as the plugin's M2M_LIMIT.  It only ever goes UP."""
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open" or TRAIL_TRIGGER_PCT is None:
            return
        lp, sp = last_px.get(pos["long_token"]), last_px.get(pos["short_token"])
        if not lp or not sp or not pos["basis"]:
            return
        move = move_of(pos, lp, sp)
        pos["peak"] = move if pos["peak"] is None else max(pos["peak"], move)
        if pos["peak"] < TRAIL_TRIGGER_PCT:
            return
        pos["trailing"] = True
        floor = limit_int(rupees(pos, pos["peak"] - TRAIL_DROP_PCT))
        if pos["limit"] != 0 and floor < pos["limit"] + TRAIL_MIN_STEP_RS:
            return
        if time.time() - pos.get("last_trail", 0.0) < TRAIL_MIN_GAP_S:
            return                                                 # too soon after the last apply: a later tick sends the higher floor
        pos["last_trail"] = time.time()
        old, pos["limit"] = pos["limit"], floor
        send_limits(name, pos, f"trail: peak {pos['peak']:+.1f}%, floor {pos['peak'] - TRAIL_DROP_PCT:+.1f}% = Rs {floor:+,} (was {old:+,})")

    # ---- ticks: the legs' prices (status, the trail) ------------------------------------------------------------------------------------
    tick_state = []

    def on_tick(update, is_replay):
        """Every price tick of a leg with an open position.  fo_market_data is a last_by table: first tick = added row, later = modified."""
        touched = set()
        for ch in (update.added(["token", "ltp"]), update.modified(["token", "ltp"])):
            if ch is None:
                continue
            for tok, ltp in zip(ch["token"], ch["ltp"]):
                tok = int(tok)
                if tok in chain_tokens and ltp > 0:
                    div = divisor_of(tok)
                    if div:
                        chain_px[tok] = float(ltp) / float(div)
                name = leg_tokens.get(tok)
                if name is None or ltp <= 0:
                    continue
                div = divisor_of(tok)
                if div:
                    last_px[tok] = float(ltp) / float(div)
                    touched.add(name)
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
                print(f"{STRATEGY}: ticks: token {token} could not be {'added' if on else 'removed'} ({e})")

    def tick_track(tokens, on):
        if tick_state:
            for tok in tokens:
                tick_jobs.put((int(tok), bool(on)))

    def tick_start():
        feed = globals().get(FEED_TABLE)
        if feed is None:
            raise RuntimeError(f"no table {FEED_TABLE!r} in this session: start the feed before pasting this script")
        from deephaven import dtypes, input_table
        from deephaven.table_listener import listen
        keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
        ticks = feed.where_in(keys, "token").where("ltp > 0").view(["token", "ltp"])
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
        print(f"{STRATEGY}: the legs' prices are followed on every tick of {FEED_TABLE} (status and the trail); the stop and the "
              f"target are the plugin's own")

    stopping = []

    def time_stop():
        print(f"{STRATEGY}: time exit {EXIT_AT:%H:%M}: squaring up every position, unsubscribing every portfolio, then stopping")
        try:
            stop()
        except Exception as e:
            print(f"{STRATEGY}: the time exit could not stop the automation ({e}); run {STRATEGY}_stop() by hand")

    def basis_of(entry_long, entry_short):
        return entry_short - entry_long                            # the CREDIT per unit

    def move_of(pos, long_px, short_px):
        return 100.0 * (pos["basis"] - (short_px - long_px)) / pos["basis"]   # % of the credit kept

    sent_payloads = {}                                             # pf -> the subscribe payload (the unsubscribe sends it back)

    def enter(name):
        """Pick the SHORT / LONG PE fresh off the current Synthetic and send ONE MultiCross subscribe: leg 1 BUY the long (lower) PE, the
        anchor; leg 2 SELL the short (higher) PE, the hedge, only ever as much as the long has filled.  True when it was sent."""
        if len(live) + 1 > MAX_PORTFOLIOS:
            if not at_limit_said:
                at_limit_said.append(True)
                print(f"{STRATEGY}: {len(live)} portfolios held (MAX_PORTFOLIOS {MAX_PORTFOLIOS}); no new entry until one is unsubscribed")
            return False
        legs = pick_legs(name)
        if legs is None:
            print(f"{name}: could not pick the PE strikes right now (no Synthetic, no DTE_LEGS entry for today's DTE, or not "
                  f"enough strikes), no trade")
            return False
        long_token, short_token = legs["long_token"], legs["short_token"]
        if next_slot.get(long_token, 0) >= 100:
            print(f"{name}: all 100 portfolios of the day are used on the long leg, no trade")
            return False
        entry_long, entry_short = feed_price(long_token), feed_price(short_token)
        if not entry_long or not entry_short:
            print(f"{name}: no feed price yet for one of the legs, no trade")
            return False
        if entry_short - entry_long <= 0:
            print(f"{name}: the spread is quoted at a DEBIT ({entry_short - entry_long:+.2f}): no trade")
            return False
        lot = lot_of(long_token)
        if lot <= 0:
            print(f"{name}: the lot size of token {long_token} is not in the master, so the rupee limits cannot be worked out: no trade")
            return False
        a = pf_assign(STRATEGY, long_token, long_token, name=f"{name} PE spread", slot=next_slot.get(long_token, 0))
        if not a:
            return False
        next_slot[long_token] = next_slot.get(long_token, 0) + 1
        pos = new_position(name, legs, entry_long, entry_short, lot, a["pf"],
                           {"spot": float(state[name]["last_synth"]), "width": legs["short_strike"] - legs["long_strike"], "roll": False})
        state[name]["position"] = pos
        pf_of[pos["pf"]] = name
        live.add(pos["pf"])
        sent_payloads[pos["pf"]] = pos["payload"]
        leg_tokens[long_token], leg_tokens[short_token] = name, name
        last_px[long_token], last_px[short_token] = entry_long, entry_short
        tick_track((long_token, short_token), True)
        print(f"{name}: MultiCross PF {pos['pf']}: BUY {pos['qty']} lot(s) {legs['long_strike']:g} PE (~{entry_long:g}, anchor) / SELL "
              f"{pos['qty']} lot(s) {legs['short_strike']:g} PE (~{entry_short:g}, hedge); quoted CREDIT {pos['basis']:+.2f} on a "
              f"{pos['width']:g} pt width; Synthetic {pos['spot']:.0f}; plugin stop M2M_LIMIT {pos['limit']:+,} target "
              f"M2M_TARGET {pos['target']:,} rupees (0 = off)")
        svc().send(pos["pf"], "subscribe", pos["payload"], user=USER, client=STRATEGY).add_done_callback(
            lambda f: subscribed(name, pos, f))
        t = threading.Timer(LEG_FILL_WAIT_S, entry_timeout, (name, pos))
        t.daemon = True
        t.start()
        return True

    def settle_entry(name, pos):
        """Both legs are fully filled: the REAL credit replaces the quoted one, and the plugin's stop/target are re-sent on it."""
        pos["settled"] = True
        pos["state"] = "open"
        l_px, s_px = avg_open(pos, pos["long_token"]), avg_open(pos, pos["short_token"])
        if not l_px or not s_px:
            return
        was = pos["basis"]
        pos["entry_long"], pos["entry_short"] = l_px, s_px
        pos["basis"] = basis_of(l_px, s_px)
        print(f"{name}: both legs filled -- sold {pos['short_strike']:g} at {s_px:g}, bought {pos['long_strike']:g} at {l_px:g}: REAL "
              f"credit {pos['basis']:+.2f} (quoted {was:+.2f})")
        if pos["basis"] <= 0:
            print(f"{name}: WARNING -- the spread opened for a DEBIT ({pos['basis']:+.2f}); the %-of-credit limits mean nothing. The "
                  f"plugin keeps the quoted ones; consider dipput_exit_all().")
            return
        old = (pos["limit"], pos["target"])
        set_limits(pos)
        if (pos["limit"], pos["target"]) != old:
            send_limits(name, pos, "the real credit")

    def finish(name, pos):
        """The position is flat.  Realised P&L from the fills; STOP_DAY_ON_PROFIT (not on a roll); unsubscribe UNSUB_AFTER_S later; and a
        ROLL goes straight back in around the new money."""
        realised = sum(pos["cash"][t] / (divisor_of(t) or 1) for t in pos["cash"])
        why = pos.get("why") or "the plugin squared off (its M2M limit or target)"
        roll = bool(pos.get("roll"))
        state[name]["position"] = None
        pf_of.pop(pos["pf"], None)
        untrack_legs(pos)
        print(f"{name}: PF {pos['pf']} flat ({why}): realised {realised:+,.0f} rupees")
        if STOP_DAY_ON_PROFIT and not roll and realised > 0 and pos["opened"]:
            day_now()["won"] = True
            print(f"{STRATEGY}: {name} closed in profit -- no more entries today (STOP_DAY_ON_PROFIT)")
        if UNSUB_AFTER_S is not None:
            timer = threading.Timer(UNSUB_AFTER_S, release, (pos["pf"], pos["payload"]))
            timer.daemon = True
            timer.start()
        if roll and not stopping and in_window() and algo_sending(STRATEGY):
            if enter(name):                                        # the roll: straight back in around the NEW money, no filters
                count("rolled")
                print(f"{name}: rolled down into a fresh spread at the new money")
            else:
                print(f"{name}: the roll could not be re-entered; the book is flat and waits for the filters again")

    def exit_all():
        for name in list(state):
            pos = state[name]["position"]
            if pos is not None:
                pos["roll"] = False                                # a hand exit is not a roll: it does not re-open
            leave(name, "exit_all")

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
                lp, sp = last_px.get(pos["long_token"], float("nan")), last_px.get(pos["short_token"], float("nan"))
                move = move_of(pos, lp, sp) if pos["basis"] else float("nan")
                lot = pos["lot"] or 1
                m = m2m_now(pos)
                roll_at = pos["spot"] - ROLL_DROP if ROLL_DROP is not None else float("nan")
                print(f"   {name:12} PF {pos['pf']} {pos['state']}  {pos['qty']} lot(s): short {-pos['net'][pos['short_token']] / lot:g} / long "
                      f"{pos['net'][pos['long_token']] / lot:g} filled  SELL {pos['short_strike']:g} / BUY {pos['long_strike']:g} PE  credit "
                      f"{pos['basis']:+.2f} now {sp - lp:+.2f} ({move:+.1f}%)  M2M {format(m, '+,.0f') if m is not None else '?'}  plugin "
                      f"limit {pos['limit']:+,} target {pos['target']:,}  rolls below {roll_at:.0f}, out on VT >= {VT_OUT}"
                      + ("  TRAILING" if pos["trailing"] else ""))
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
    for name in state:                                             # the entry's price source: every PE of the nearest expiry, on every tick
        try:
            with exec_ctx:
                chain = strikes(name, expiry=0, type="PE", show=False)
            toks = [] if chain is None else [int(t) for t in chain["token"]]
        except Exception as e:
            toks = []
            print(f"{name}: the PE chain could not be listed ({e}); no entry can be priced")
        chain_tokens.update(toks)
        tick_track(toks, True)
        print(f"{name}: following {len(toks)} PE strikes of the nearest expiry on every tick (the entry's leg prices)")
    straddle_listener = watch("straddle_series", on_straddle, owner=STRATEGY)

    start_trade_listener()                                         # real fill tracking for status(), retried in the background if orders_trade is late

    def halt():
        """algo_stop: no new entries (and no roll) from here on."""
        if not stopping:
            stopping.append(True)
        straddle_listener.stop()

    def close_all(halted):
        """Square up every open position (the plugin closes short first), wait up to CLOSE_WAIT_S for the fills to bring them flat and
        unsubscribe every portfolio with the payload it was subscribed with. Wired by algo_closes_itself, so algo_stop(STRATEGY),
        dipput_stop() and the console's square-up-all all run THIS. When stopping (`halted`) the fill and tick listeners stop too."""
        for name in list(state):
            pos = state[name]["position"]
            if pos is not None:
                pos["roll"] = False
                leave(name, "stop")
        deadline = time.time() + CLOSE_WAIT_S
        while time.time() < deadline and any(s["position"] is not None for s in state.values()):
            time.sleep(1.0)
        still = [n for n, s in state.items() if s["position"] is not None]
        if still:
            print(f"{STRATEGY}: {', '.join(still)} not seen flat after {CLOSE_WAIT_S:g}s -- CHECK THE ENGINE; unsubscribing anyway")
        for name in still:
            pos = state[name]["position"]
            live.add(pos["pf"])
            state[name]["position"] = None
        payloads = dict(sent_payloads)
        for pf in sorted(live):
            if pf in payloads:
                release(pf, payloads[pf])
        time.sleep(2.0)
        if halted:
            if trade_listener[0] is not None:
                trade_listener[0].stop()
            tick_state[1].stop()
            tick_jobs.put(None)

    stop = algo_closes_itself(STRATEGY, close_all, halt)           # stop() == algo_stop(STRATEGY)

    shared = globals()
    shared["dipput_status"], shared["dipput_exit_all"], shared["dipput_stop"] = status, exit_all, stop
    nats_send(True, client=STRATEGY)                               # NOW it may send. Stop just this automation: nats_send(False, client=STRATEGY)


run_dipbounce_put()
