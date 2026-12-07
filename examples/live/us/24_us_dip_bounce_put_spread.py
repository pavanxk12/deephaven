# US "OVERSOLD BOUNCE" PUT CREDIT SPREAD on SPXW + LimitOrder: a plain script (functions, no class). Paste in the US server's
# terminal after the services are up (init.py). It is the US twin of india/23_dip_bounce_put_spread.py: the SAME five filters and
# the SAME two straddle-point exits (VT and the roll), on the US market's OWN execution -- every entry and every exit is a
# LimitOrder on its own portfolio, spread-gated and then chased, and NOTHING is ever squared up. See docs/US.md.
#
#   The idea          an index that has been sold off, with its straddle cheap and NOT being bid: SELL the bounce's premium with a
#                     PUT CREDIT SPREAD (defined risk -- the most it can lose is the strike width minus the credit taken).
#                     SHORT PE one strike ABOVE the strike nearest the Synthetic, LONG PE one strike BELOW it, same expiry, same
#                     lot count. The strikes STRADDLE the money, so the credit is about half the width and the payoff is 1:1.
#   Where it reads    EVERY live filter is a column of `straddle_series` itself -- Synthetic, V and VT -- and the one historical
#                     filter ranks V against the SAVED straddle_<day>.parquet files. The candles are not read for the signal at
#                     all, and nor are they for the strikes: the legs are anchored on the same Synthetic the filters fired on.
#   The signal        on EVERY new straddle_series point (about once a minute), all FIVE together -- identical to 23:
#                       1. the Synthetic sits in the bottom SYNTH_RANGE_MAX (25%) of its own range so far today
#                       2. V (the straddle's cost) sits in the bottom V_RANGE_MAX (25%) of ITS own range so far today
#                       3. V's % change from today's open ranks at or below PCTILE_MAX (50th) against the same minute of the
#                          previous V_CYCLES (22) SAME-DTE sessions, with at least V_MIN_SESSIONS (11) usable
#                       4. VT is KNOWN and <= VT_MAX (1.00) on the entry bar
#                       5. and VT was KNOWN and STRICTLY BELOW VT_MAX on each of the VT_RUN (5) points before it
#   The gates         the nearest OPTION expiry is ONLY_DTE days away; inside the WINDOW and before EXIT_AT; at most
#                     MAX_ENTRIES_PER_DAY entries in a day; ONE position at a time, across every underlying.
#   The exits         first to fire. The two that carry the book are VT and the ROLL:
#                       VT        closed the moment VT reaches VT_OUT (1.025): vol is being bid, the premium sold is no longer cheap
#                       ROLL      if the Synthetic has fallen ROLL_DROP points from where THIS position opened, the spread is closed
#                                 and a FRESH one is opened around the new money, filters or no filters. THE ROLL IS THE EDGE.
#                       target    +TARGET_PCT of the credit taken, on every TICK of either leg. None = off.
#                       stop      -STOP_PCT of the credit taken, with the usual trail. None = off.
#                       time      EXIT_AT (15:45 New York): every position is closed with a LIMIT ORDER, then the script stops.
#
# WHAT DIFFERS FROM 23, AND WHY -- all of it is the US execution design, not the strategy:
#   * ENGINE is "LimitOrder", not "CrossOrder". A trade is one `subscribe` carrying TOKEN, SIDE, QTY and PRICE (raw feed units --
#     the engine applies the contract's own Divisor itself, which is 10000 for US options).
#   * Both legs wait for the SPREAD GATE before they are sent: |best_price(side) - ltp| / divisor <= SPREAD_MAX on EACH leg. An
#     ENTRY that never sees both spreads tighten inside SPREAD_WAIT_S is DROPPED (no trade this signal) -- a credit spread sent on
#     one tight leg and one wide one gives the edge straight back. An EXIT waits the same and then fires ANYWAY (forced=True).
#   * A resting order is CHASED: re-priced in place ("apply", never a new subscribe) at most every CHASE_EVERY_S, up to
#     CHASE_TRIES, and only when the price actually moved. After that it is cancelled -- the plugin's only cancel path is `pause`.
#   * An EXIT is a BRAND-NEW portfolio on the opposite side, sized from CONFIRMED FILLS (filled[pf] - closed), never the entry
#     portfolio's `squareup`. The LimitOrder plugin's squareup order cannot be modified, so a squareup could not be chased.
#   * algo_on_close is registered, so the console's / the UI's "Square up all", algo_exit, algo_stop and the 15:45 time exit all
#     converge on the same close_out() -- limit orders, never a squareup. This is also what makes the console show the US button.
#
# THE VT CUT-OFF IS NOT A PROBLEM HERE, AND THAT IS DELIBERATE. VT stops being published after bar 380 of 390 on US (15:50 ET,
# algo/api.py), because past it the fair value heads to ~0 while a straddle cannot trade below its tick floor. EXIT_AT is 15:45,
# BEFORE that cut-off, so the VT exit is alive for every minute this script can hold a position. (India's 23 has EXIT_AT 15:10
# against a 14:15 cut-off, which leaves 55 minutes in which its VT exit silently cannot fire. Do not copy that here.)
#
# BEFORE THIS CAN TRADE, THE US BOX NEEDS THE STRADDLE HISTORY IT DOES NOT YET HAVE:
#   1. algo/core/config.py leaves straddle_at_close=None for US, so day_auto NEVER starts the straddle and never saves a
#      straddle_<day>.parquet. This script starts the series itself if nothing is running, but that only gives it TODAY.
#   2. vt_refresh() builds the variance clock FROM those saved files. With none, there are no strike steps, so the VT column is
#      EMPTY on every row -- filters 4 and 5 can never pass and NOTHING is entered. It says so when it starts.
#   3. absolute("v", "intradte", ...) ranks V against the saved straddle days too, so filter 3 needs V_CYCLES (22) same-DTE
#      sessions of them.
#   So: start saving the straddle on 131 every day (day_auto(straddle=0), or straddle_start(0, vt=True) by hand before the close),
#   run vt_refresh() before each open, and let it warm up for about 22 sessions. Until then this script runs, prints its warnings
#   and enters nothing -- which is the right behaviour, not a failure.
#
# SPXW, NOT SPX. The underlying name must match TckrSymb in the contract master: check with expiries("SPXW", "OPT"). SPXW is the
# daily/weekly PM-settled root, which is what gives DTE 0 every session; SPX is the monthly AM-settled one. SPX has no future in
# this master, so the straddle series uses the INDEX SPOT as its at-the-money reference (algo/series/straddle.py says so in its
# log line) -- the Synthetic is still the put-call-parity forward off the option prices, so every filter here is unaffected.
#
# MARGIN: a defined-risk vertical, so the worst case is (width - credit) x the multiplier. A 10-point SPXW spread taken for 5 is
# 500 dollars of risk per lot. One position at a time, so one lot of that margin funds the whole book.
#
# EVERYTHING is inside the function run_dipbounce_put_us(). The only names left in the terminal:
#   dipput_us_status()   dipput_us_exit_all()   dipput_us_stop()
# Positions are kept in the script only: if you stop it or Deephaven restarts while a position is open, it no longer knows about
# it (close it from the console).

def run_dipbounce_put_us():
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
    # Every value below is read from params.ini in this folder, section [dipput_us].
    # Change a number there, not here; this block only names what the script needs.
    PARAMS_SECTION = "dipput_us"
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
    MAX_ROLLS_PER_DAY = P["MAX_ROLLS_PER_DAY"]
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
    FILL_QTY_UNIT = str(P["FILL_QTY_UNIT"]).strip().lower()
    # ==========================================================================

    if FILL_QTY_UNIT not in ("auto", "lots", "units"):
        raise ValueError("FILL_QTY_UNIT must be 'auto', 'lots' or 'units': which unit orders_trade's fill_quantity is reported in. QTY "
                         "is sent in LOTS and every exit here is sized from the fills, so reading them in the wrong unit scales the "
                         "closing order by the contract's lot size. 'auto' settles it from the first fill (a fill can never exceed what "
                         "was ordered, so filled > ordered proves units) and says what it concluded.")

    if not (0 <= PCTILE_MAX <= 100) or not (0 <= V_RANGE_MAX <= 1) or not (0 <= SYNTH_RANGE_MAX <= 1):
        raise ValueError("PCTILE_MAX must be 0 to 100, and V_RANGE_MAX / SYNTH_RANGE_MAX 0 to 1")
    if not (isinstance(VT_RUN, int) and VT_RUN >= 0) or not (VT_OUT > VT_MAX):
        raise ValueError("VT_RUN must be a whole number from 0, and VT_OUT above VT_MAX (the exit is a RISE in VT, the entry needs it low)")
    if ROLL_DROP is not None and not ROLL_DROP > 0:
        raise ValueError("ROLL_DROP must be above 0 (points the Synthetic falls before the spread is rolled down), or None for no roll")
    if not (isinstance(MAX_ENTRIES_PER_DAY, int) and MAX_ENTRIES_PER_DAY >= 1) or not (isinstance(V_MIN_SESSIONS, int) and 1 <= V_MIN_SESSIONS <= V_CYCLES):
        raise ValueError("MAX_ENTRIES_PER_DAY must be a whole number from 1, and V_MIN_SESSIONS from 1 to V_CYCLES")
    if MAX_ROLLS_PER_DAY is not None and not (isinstance(MAX_ROLLS_PER_DAY, int) and MAX_ROLLS_PER_DAY >= 0):
        raise ValueError("MAX_ROLLS_PER_DAY must be a whole number from 0 (how many ROLLS a day may take, on top of the entries "
                         "MAX_ENTRIES_PER_DAY allows), or None for no limit on them")
    if V_LEVEL not in ("intraday", "intraweek", "intramonth", "intradte") or not (isinstance(V_CYCLES, int) and 1 <= V_CYCLES <= 400):
        raise ValueError("V_LEVEL must be 'intradte' (one day per expiry cycle, same days to expiry as today -- what V should be ranked "
                         "against) or one of 'intraday' / 'intraweek' / 'intramonth', and V_CYCLES a whole number from 1 to 400")
    if not ONLY_DTE:
        raise ValueError("ONLY_DTE must name at least one days-to-expiry value")
    if not (WINDOW[0] < EXIT_AT and isinstance(MAX_PORTFOLIOS, int) and MAX_PORTFOLIOS >= 0 and (UNSUB_AFTER_S is None or UNSUB_AFTER_S >= 0)
            and ((TRAIL_TRIGGER_PCT is None) == (TRAIL_DROP_PCT is None)) and (TRAIL_TRIGGER_PCT is None or (TRAIL_TRIGGER_PCT > 0 and TRAIL_DROP_PCT > 0))
            and (TARGET_PCT is None or TARGET_PCT > 0) and (STOP_PCT is None or STOP_PCT > 0)):
        raise ValueError("EXIT_AT must be after the window opens, TRAIL_TRIGGER_PCT and TRAIL_DROP_PCT must both be None or both set and "
                         "above 0, and TARGET_PCT / STOP_PCT (if set) above 0")
    if not (SPREAD_MAX > 0 and SPREAD_WAIT_S > 0 and isinstance(CHASE_TRIES, int) and CHASE_TRIES >= 0 and CHASE_EVERY_S > 0
            and isinstance(EXIT_SETTLE_TRIES, int) and EXIT_SETTLE_TRIES >= 1 and CLOSE_WAIT_S > 0):
        raise ValueError("SPREAD_MAX / SPREAD_WAIT_S / CHASE_EVERY_S / CLOSE_WAIT_S must be above 0, CHASE_TRIES a whole number from 0, "
                         "and EXIT_SETTLE_TRIES a whole number from 1")
    if str(ENGINE.get("strategyname")) != "LimitOrder":
        raise ValueError("this is the US script: ENGINE['strategyname'] must be 'LimitOrder'. It prices and chases every order and "
                         "closes with a new portfolio instead of a squareup, none of which CrossOrder supports (india/23 is the "
                         "CrossOrder twin of this strategy)")
    for name, cfg in UNDERLYINGS.items():
        if not (cfg.get("QTY", 0) >= 1 and cfg.get("SHORT_OFF") is not None and cfg.get("LONG_OFF") is not None
                and cfg["SHORT_OFF"] > cfg["LONG_OFF"]):
            raise ValueError(f"{name!r}: QTY must be at least 1 lot, and SHORT_OFF must be ABOVE LONG_OFF -- the SHORT PE is the HIGHER "
                             f"strike, which is what makes this a CREDIT spread (+1 / -1 straddles the money, the 1:1 pair)")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                                  # taken here, in the terminal: the listener threads have none, and absolute() reads tables
    except Exception:                                              # (not in Deephaven, such as in a test)
        exec_ctx = nullcontext()

    nats_connect(user=USER, client=STRATEGY)                       # only checks the NATS service is up and this user may send
    registry_connect()                                             # ... and the portfolio registry. Neither starts anything.
    algo_start(USER, STRATEGY)                                     # its book (portfolio numbers) and its own sending switch, which starts OFF
    my_app, my_run = current(), current().get(STRATEGY)            # THIS paste's session and automation. A release timer checks BOTH before it sends: current()
                                                                   # may by then be another session altogether (a restart), whose portfolios are not ours to touch

    if current().get("straddle") is None:                          # the Synthetic/V/VT filters come from the straddle series: start it here
        try:
            straddle_start(STRADDLE_N, vt=True)                    # vt=True: the VT gate and the VT exit both read the straddle's own VT column
            print(f"{STRATEGY}: the straddle was not running: straddle_start({STRADDLE_N}, vt=True) sent from here (it needs the candles WITH "
                  f"the options). NOTE: the US market does not start or SAVE it by itself (straddle_at_close is None for US), so unless "
                  f"something saves straddle_<day>.parquet daily, filter 3 and VT have no history to work from -- see the header.")
        except Exception as e:
            print(f"{STRATEGY}: the straddle could not be started ({e}); nothing can be entered until it runs: "
                  f"straddle_start({STRADDLE_N}, vt=True), with the options in the candles")
    else:
        print(f"{STRATEGY}: the straddle is already running, its Synthetic/V/VT are used as they are")

    # ---- the nearest option expiry (fixed for the day: what straddle_series and `strikes()` are both read against) --------------------
    def setup(name):
        exp = expiries(name, "OPT", show=False)
        if not exp:
            print(f"{name}: no option expiry found in the master, left out of the trading. The name must match TckrSymb in the "
                  f"contract file -- SPXW (daily/weekly, PM-settled) is the one with a DTE 0 every session, not SPX.")
            return None
        return {"key": (name.upper(), exp[0]), "qty": int(UNDERLYINGS[name]["QTY"])}

    def pick_legs(name):
        """The SHORT / LONG PE, picked FRESH off the CURRENT Synthetic and CURRENT strike chain: called only when an entry (or a ROLL)
        actually fires, never cached from startup, so the strikes match where the index really is at that moment. Called from the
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
    day_state = {"day": None, "entries": 0, "rolls": 0, "won": False}
    has_vt = [False]

    pf_track(STRATEGY, [], slots=100)                              # the portfolios it had before (a restart or a paste again); tokens are added as legs are picked
    next_slot = {}                                                 # leg token -> its next free portfolio slot

    def day_now():
        """Today's counters, reset on the first look of a new day."""
        today = datetime.now(NY).date()
        if day_state["day"] != today:
            day_state.update(day=today, entries=0, rolls=0, won=False)
        return day_state

    def dte_of(name):
        """Calendar days to the nearest OPTION expiry -- only ONLY_DTE is traded."""
        try:
            exp = state[name]["key"][1]
            return (date.fromisoformat(str(exp)[:10]) - datetime.now(NY).date()).days
        except Exception:
            return None

    leg_of = {}                                                    # leg token -> (underlying name, "short" | "long"): only the legs of a CURRENT position or pending entry
    last_tick = {}                                                 # leg token -> its latest ltp from the feed, RAW (what spread_ok compares bid/ask against)
    last_px = {}                                                   # leg token -> its latest price in CURRENCY units (ltp / divisor): what the credit and the %-moves use
    best = {}                                                      # leg token -> (bid, ask), raw, from the feed's b0p / a0p
    filled = {}                                                    # pf -> the REAL net filled quantity, from orders_trade
    pf_side = {}                                                   # pf -> the side that OPENS exposure on it (2 a short PE, 1 a long PE), so closing fills SUBTRACT
    pf_token = {}                                                  # pf -> the token it trades: release() needs both, and the chase entry is gone by then
    pf_ordered = {}                                                # pf -> the LOTS its order asked for: what note_fill() compares the fills against
    chase = {}                                                     # pf -> {token, side, qty, price, tries, kind, forced, last}: a resting LimitOrder being re-priced
    pending_entry = {}                                             # name -> {legs, deadline}: the filters passed, waiting for BOTH legs' spreads before anything is sent
    pending_exit = {}                                              # name -> {why, deadline}: an exit fired, waiting for both spreads (then forced)
    last_fail = {}                                                 # underlying name -> when its last entry attempt failed (FAIL_COOLDOWN_S)
    trade_listener = [None]                                        # [handle] for orders_trade; None until it is up
    counts = {}

    def count(key):
        counts[key] = counts.get(key, 0) + 1

    def in_window():
        now = datetime.now(NY).time()
        return WINDOW[0] <= now <= WINDOW[1] and now < EXIT_AT     # no entry once the time exit has come, whatever WINDOW says

    def past_exit():
        return datetime.now(NY).time() >= EXIT_AT

    # ---- the live tracking: Synthetic / V / VT from every new straddle_series point ----------------------------------------------------
    def update_tracking(name, synth, v, vt=None):
        """One straddle_series point for `name`: update its running range / open trackers and the VT history that filter 5 reads.
        Used both for the backfill (today's points published before this script was pasted) and for every new live point; the backfill
        does not call check_entry, so it never fires a stale signal from earlier in the day -- but it DOES fill the VT history, so
        filter 5 is right from the very first live point."""
        st = state[name]
        today = datetime.now(NY).date()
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
        """Filter 5: VT was KNOWN and STRICTLY BELOW VT_MAX on each of the VT_RUN points BEFORE this one. A short history (the first
        minutes of the day) cannot satisfy it, so nothing is entered then."""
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
                  f"straddle with straddle_start({STRADDLE_N}, vt=True) -- and vt_refresh() must have run against SAVED straddle days, "
                  f"or VT is empty even then. The US box has none unless something saves them: see the header.")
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
        (the VT exit and the ROLL are both read off this point, not off ticks) and only then look for a new entry."""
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
        """The two exits that are read off a straddle point, not off a tick. VT first: if vol is being bid the position goes, and the
        roll is pointless. Then the roll -- which closes and RE-OPENS around the new money, filters or no filters."""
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
            day = day_now()
            if MAX_ROLLS_PER_DAY is not None and day["rolls"] >= MAX_ROLLS_PER_DAY:
                count("roll refused (MAX_ROLLS_PER_DAY)")          # the spread is STILL CLOSED -- only the re-entry is held back, so the
                leave(name, f"roll wanted but {day['rolls']} rolls already taken today (MAX_ROLLS_PER_DAY {MAX_ROLLS_PER_DAY}): "
                            f"closing WITHOUT re-opening")         # short strike never goes deep in the money unwatched
                return
            pos["roll"] = True                                     # legs_closed() re-opens once BOTH legs are really closed
            leave(name, f"roll: the Synthetic is {pos['spot'] - synth:.0f} pts below the {pos['spot']:.0f} it was entered at")

    def check_entry(name):
        """The five filters. Every live one is a column of the straddle series itself -- Synthetic, V and VT -- and the one historical
        filter ranks V against the SAVED straddle days. Nothing here reads the candles."""
        st = state[name]
        day = day_now()
        if any(s2["position"] is not None for s2 in state.values()) or pending_entry:   # one position at a time, across every underlying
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
            count("refused by VT (not known)")                              # before the clock warms up, after bar 380, or vt=False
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
        if arm_entry(name):
            count("armed")
            print(f"{name}: signal (DTE {dte}, VT {vt:.3f} after {VT_RUN} points below {VT_MAX}, Synthetic "
                  f"{st['last_synth_range_pos']:.2f} and V {st['last_range_pos']:.2f} of today's range, V percentile "
                  f"{r_v.pctile:.0f} of {r_v.n_valid} sessions); waiting up to {SPREAD_WAIT_S}s for BOTH legs' spreads")

    # ---- the orders: LimitOrder, spread-gated, chased, closed on a new portfolio ------------------------------------------------------
    def limit_order(token, side, qty, price):
        return {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty), "PRICE": int(price)}

    def send_place(pf, token, side, qty, price):
        """The one subscribe that starts a LimitOrder plugin instance. A Future with the reply (an ACK that the order is working, not a fill)."""
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "subscribe", limit_order(token, side, qty, price), user=USER, client=STRATEGY)   # honours this strategy's own switch

    def send_modify(pf, qty, price):
        """Re-price the resting order in place: the plugin's onParamsUpdate MODIFYs it (no cancel/restart). qty is always the ORIGINAL
        target -- the plugin works out the remaining amount itself from its own fill count. Used only while chasing."""
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "apply", {"QTY": int(qty), "PRICE": int(price), "MAX_TRIES": ENGINE["MAX_TRIES"]}, user=USER, client=STRATEGY)

    def send_cancel(pf):
        """Cancel a resting order: the plugin's only cancel path (PauseUnPauseEvent). Used only once CHASE_TRIES is used up."""
        svc = current().get("nats") or NO_SERVICE
        return svc.pause(pf, user=USER, client=STRATEGY)

    def divisor_of(token):
        """The contract's own divisor from the master (10000 for US options), else the market's default."""
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    _lots = {}
    _lot_src = [""]

    def lot_of(token):
        """The contract's LOT SIZE (the multiplier: 100 for SPX options), from the master's own option rows -- the `lot` column, which
        both markets fill from the contract file's `LotSize` (algo/core/config.py CONTRACT_COLUMNS; US does not override it).

        0 when it is NOT KNOWN, which is a real possibility: a contract file without a LotSize column leaves `lot` NaN for every row.
        0 rather than 1 on purpose -- 1 would silently claim "lots and units are the same number", which is the dangerous direction,
        and note_fill() needs to be able to tell "no lot size" from "lot size 1"."""
        token = int(token)
        if not _lots:
            try:
                opt = current().master.opt                          # app.master IS the MasterData (app.py: self["master"].data)
                _lots.update(zip(opt["Token"].astype("int64").tolist(),
                                 [int(x) if x == x and x >= 1 else 0 for x in opt["lot"].tolist()]))
                known = sum(1 for v in _lots.values() if v > 0)
                _lot_src[0] = f"master ({known} of {len(_lots)} option rows have a LotSize)"
                if not known:
                    print(f"{STRATEGY}: the master has NO LotSize for any option (the contract file has no such column). The lot size "
                          f"is then taken from the fills themselves -- see the FILL_QTY_UNIT note at startup.")
            except Exception as e:
                _lots[0] = 0                                        # so this is not retried on every call
                _lot_src[0] = f"unavailable ({e})"
                print(f"{STRATEGY}: the lot sizes could not be read from the master ({e}); they are taken from the fills instead")
        return _lots.get(token, 0)

    _unit = [FILL_QTY_UNIT]                                        # "auto" until the first fill settles it, then "lots" or "units"
    _unit_lot = [0]                                                # the divisor to use when _unit[0] == "units"
    _unit_said = []
    _unsafe = []                                                   # non-empty once the fills are proven to be in units that cannot be
                                                                   # converted to lots: no exit may be sized from them at all

    def note_fill(pf, token):
        """Work out, ONCE and from the fills themselves, whether the engine reports fill_quantity in LOTS or in UNITS (lots x lot size).

        QTY is sent in lots and every exit is sized from the fills, so reading them in the wrong unit scales the closing order by the
        lot size. On a FULL fill the clamp in leg_open_qty() hides the mistake, but on a PARTIAL fill it does not: 1 of 2 lots filled
        and reported as 100 units reads as "100 lots", clamps to 2, and sends a 2-lot close against a 1-lot position -- the extra lot
        OPENS a short the other way. So this is inferred, and the inference does NOT rely on the master knowing the lot size:

            A fill can never exceed what was ORDERED, in whatever unit. So `filled > ordered` PROVES the engine means units.

        The divisor is then the master's lot size if it has one; if it does not, it can be taken from the ratio ONLY when exactly one
        lot was ordered, because a PARTIAL fill makes the ratio a lower bound rather than the lot size (1 of 2 lots filled as 100 units
        gives 100/2 = 50, not 100). When neither is available the sizing is left unresolved and said so, loudly: the clamp still stops
        an exit over-sending, but a partial fill cannot be sized correctly and is better left to the console.

        `filled <= ordered` is consistent with lots and is taken as lots. It could in principle be units with a partial fill, but only
        when the lots ordered are at least the lot size -- which QTY = 1 never is."""
        if _unit[0] != "auto":
            return
        raw, ordered = filled.get(pf, 0), pf_ordered.get(pf, 0)
        if raw <= 0 or ordered <= 0:
            return
        if raw <= ordered:
            _unit[0] = "lots"
            print(f"{STRATEGY}: orders_trade reports fill_quantity in LOTS -- PF {pf} shows {raw} against {ordered} lot(s) ordered. "
                  f"Set FILL_QTY_UNIT = \"lots\" in params.ini to declare it and skip this.")
            return
        lot = lot_of(token)                                        # certainly units: a fill cannot exceed what was ordered
        how = "the master's LotSize"
        if lot <= 1:
            if ordered == 1:
                lot, how = raw, "the ratio of this fill to the single lot ordered (the master has no LotSize)"
            else:
                _unsafe.append(True)                               # proven units, unknown lot size, more than one lot: NOT sizeable
                print(f"{STRATEGY}: orders_trade reports fill_quantity in UNITS (PF {pf} shows {raw} against {ordered} lot(s) ordered), "
                      f"but the lot size is NOT KNOWN -- the master has no LotSize and {ordered} lots were ordered, so the ratio is a "
                      f"lower bound, not the lot size. NO EXIT WILL BE SENT: a partial fill cannot be sized, and the clamp would close "
                      f"{ordered} lots against however many really filled, which OPENS the opposite position. Close from the console, "
                      f"then set FILL_QTY_UNIT = \"units\" and give the contract file a LotSize column.")
                return                                             # stays "auto"; leave() refuses while _unsafe
        _unit[0], _unit_lot[0] = "units", int(lot)
        print(f"{STRATEGY}: orders_trade reports fill_quantity in UNITS -- PF {pf} shows {raw} against {ordered} lot(s) ordered. "
              f"Dividing by a lot size of {lot}, from {how}. Every exit is sized in lots from now on. Set FILL_QTY_UNIT = \"units\" "
              f"in params.ini to declare it and skip this.")

    def lots_filled(pf, token):
        """orders_trade's fill count for a portfolio, AS LOTS -- the unit QTY is sent in, so the unit every exit must be sized in."""
        raw = filled.get(pf, 0)
        if _unit[0] != "units":
            return raw                                             # "lots", or "auto" not yet resolved (the clamp covers a full fill)
        lot = _unit_lot[0] or lot_of(token)
        if lot <= 1:
            if not _unit_said:                                     # declared "units" but nothing knows the lot size: say so once
                _unit_said.append(True)
                print(f"{STRATEGY}: FILL_QTY_UNIT is \"units\" but no lot size is known for token {token} ({_lot_src[0]}), so the fills "
                      f"cannot be converted to lots. Exits fall back to the raw count, which the clamp holds to the lots ordered -- "
                      f"correct for a full fill, WRONG for a partial one. Add a LotSize column to the contract file.")
            return raw
        return int(raw // lot)

    def best_price(token, order_side):
        b, a = best.get(token, (0, 0))
        return a if order_side == 1 else b

    def spread_ok(token, order_side):
        """True once the live spread is tight enough to fire THIS side of an order: best ask vs ltp for a BUY leg, ltp vs best bid for a
        SELL leg (the contract's own divisor applied). False (keep waiting) while there is no live quote yet."""
        ref = best_price(token, order_side)
        ltp = last_tick.get(token, 0)
        div = divisor_of(token)
        if ref <= 0 or ltp <= 0 or not div:
            return False
        return abs(ref - ltp) / float(div) <= SPREAD_MAX

    live = set()                                                   # portfolios this script holds in the engine
    at_limit_said = []                                             # the "at the limit" message is printed once until a slot frees
    timers = set()                                                 # the release timers that have not fired yet, so stop() can cancel them

    def pf_state(pf):
        """The portfolio as the NATS bridge last confirmed it: PfState with .squared / .paused / .by ("operator" for the console), or None.
        Used to defer to the operator -- a console Pause all / Square off all must not be undone or doubled up by this script."""
        try:
            return current().get("nats").states.get(USER, pf)
        except Exception:
            return None

    def later(fn, *args):
        """Run fn(*args) UNSUB_AFTER_S from now, on a timer THIS script can cancel. A stopped or re-pasted script must not leave release
        timers behind: they wake up a minute later and send (an unsubscribe, a cancel) on portfolios it no longer owns."""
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
        """Unsubscribe a portfolio whose leg is closed. It destroys the plugin instance, which frees one of the engine's slots."""
        try:
            svc = current().get("nats") or NO_SERVICE
            fut = svc.unsubscribe(pf, token, user=USER, client=STRATEGY)
            fut.add_done_callback(lambda f: (live.discard(pf), at_limit_said.clear()))
            return fut
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); it keeps its slot until the stop")

    def slot_of(token):
        """The next free portfolio slot of a leg token, registering the token with the book the first time it is used (the legs are not
        known at startup: they are picked fresh at each entry and at each roll)."""
        if token not in next_slot:
            try:
                pf_track(STRATEGY, [int(token)], slots=100)
            except Exception as e:
                print(f"{STRATEGY}: token {token} could not be added to the book ({e})")
            next_slot[token] = 0
        return next_slot[token]

    def legs(pos):
        return (("short", pos["short"]), ("long", pos["long"]))

    def exit_reason(pos, move):
        """Why `move` -- the SPREAD's P&L as a % of the CREDIT TAKEN -- should exit now, or None. A credit spread makes money as it gets
        CHEAPER, so move = (credit - what it is worth now) / credit. These are the OPTIONAL tick exits: with TARGET_PCT and STOP_PCT both
        None the position is carried by the VT exit, the roll and the close."""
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

    def spread_value(pos):
        """What the spread is worth NOW in currency units: short price - long price, from the legs' latest ticks. None while either leg
        has no price yet."""
        s, l = last_px.get(pos["short"]["token"]), last_px.get(pos["long"]["token"])
        return None if not s or not l else s - l

    def manage_exit(name):
        """The OPTIONAL tick exits: the spread's move against the CREDIT taken."""
        pos = state[name]["position"]
        if pos is None or pos["state"] != "open":
            return
        if TARGET_PCT is None and STOP_PCT is None:
            return
        now_val = spread_value(pos)
        if now_val is None or not pos["credit"]:
            return
        why = exit_reason(pos, 100.0 * (pos["credit"] - now_val) / pos["credit"])
        if why is not None:
            leave(name, why)

    def untrack_legs(pos):
        """Drop a closed position's leg tokens from tick routing (a later entry picks its own strikes again)."""
        untrack_tokens(*(leg["token"] for _, leg in legs(pos)))

    # ---- entry -----------------------------------------------------------------------------------------------------------------------
    def untrack_tokens(*tokens):
        """Stop following these leg tokens: an entry that was never sent, or a position that is gone."""
        for tok in tokens:
            leg_of.pop(tok, None)
            last_px.pop(tok, None)
            last_tick.pop(tok, None)
            best.pop(tok, None)
            tick_track(tok, False)

    def arm_entry(name, roll=False):
        """The filters passed (or a roll fired): pick the legs NOW (so their ticks can be followed and their spreads measured) and wait
        for BOTH to be tight enough. Nothing is sent yet. False when the legs could not be picked at all.
        `roll` is carried through to fire_entry so that a roll is NOT counted against MAX_ENTRIES_PER_DAY -- it is the same trade
        following the index down, and it has its own MAX_ROLLS_PER_DAY cap."""
        legs_ = pick_legs(name)
        if legs_ is None:
            print(f"{name}: could not pick the PE strikes right now (no Synthetic, or not enough strikes either side of the money), no trade")
            last_fail[name] = time.time()
            return False
        pending_entry[name] = {"legs": legs_, "deadline": time.time() + SPREAD_WAIT_S,
                               "spot": float(state[name]["last_synth"]), "roll": bool(roll)}
        for tok in (legs_["short_token"], legs_["long_token"]):
            leg_of[tok] = (name, "short" if tok == legs_["short_token"] else "long")
            tick_track(tok, True)
        return True

    def drop_entry(name, why):
        p = pending_entry.pop(name, None)
        if p is None:
            return
        untrack_tokens(p["legs"]["short_token"], p["legs"]["long_token"])
        count(why)
        print(f"{name}: {why}, no trade this signal")

    def entry_spreads_ok(p):
        """Both legs tight enough to send: the SHORT PE is sold (side 2, measured against the bid) and the LONG PE bought (side 1,
        against the ask). A credit spread sent on one tight leg and one wide one gives the edge straight back, so BOTH must pass."""
        return spread_ok(p["legs"]["short_token"], 2) and spread_ok(p["legs"]["long_token"], 1)

    def fire_entry(name):
        """Both legs' spreads tightened: send the real orders now -- the short PE SOLD, the long PE BOUGHT, so the spread is opened for
        a CREDIT. Each leg is its own portfolio and its own chase."""
        p = pending_entry.pop(name, None)
        if p is None:
            return
        legs_ = p["legs"]
        short_token, long_token = legs_["short_token"], legs_["long_token"]
        if len(live) + 2 > MAX_PORTFOLIOS:
            if not at_limit_said:
                at_limit_said.append(True)
                print(f"{STRATEGY}: {len(live)} portfolios held (MAX_PORTFOLIOS {MAX_PORTFOLIOS}); no new entry until an exit has been "
                      f"unsubscribed")
            count("at the portfolio limit")
            untrack_tokens(short_token, long_token)
            return
        if slot_of(short_token) >= 100 or slot_of(long_token) >= 100:
            print(f"{name}: all 100 portfolios of the day are used on one of the legs, no trade")
            untrack_tokens(short_token, long_token)
            return
        short_px, long_px = last_px.get(short_token), last_px.get(long_token)
        if not short_px or not long_px:
            print(f"{name}: no feed price yet for one of the legs, no trade")
            untrack_tokens(short_token, long_token)
            return
        credit = short_px - long_px
        if credit <= 0:
            print(f"{name}: the spread is quoted at a DEBIT ({credit:+.2f}): the short strike is not above the long one in price, no trade")
            untrack_tokens(short_token, long_token)
            return
        a_short = pf_assign(STRATEGY, short_token, short_token, name=f"{name} short PE", slot=slot_of(short_token))
        if not a_short:
            untrack_tokens(short_token, long_token)
            return
        a_long = pf_assign(STRATEGY, long_token, long_token, name=f"{name} long PE", slot=slot_of(long_token))
        if not a_long:
            live.discard(a_short["pf"])
            untrack_tokens(short_token, long_token)
            return
        next_slot[short_token] += 1
        next_slot[long_token] += 1
        st = state[name]
        qty = st["qty"]
        pos = {"state": "entering", "credit": credit, "spot": p["spot"],
               "short_strike": legs_["short_strike"], "long_strike": legs_["long_strike"],
               "width": legs_["short_strike"] - legs_["long_strike"],
               "trailing": False, "peak": None, "roll": False,
               "short": {"token": short_token, "pf": a_short["pf"], "side": 2, "qty": qty, "ordered": qty, "entry": short_px,
                         "closed": 0, "ok": None, "done": False, "exit_pf": None, "exit_qty": 0},
               "long": {"token": long_token, "pf": a_long["pf"], "side": 1, "qty": qty, "ordered": qty, "entry": long_px,
                        "closed": 0, "ok": None, "done": False, "exit_pf": None, "exit_qty": 0}}
        st["position"] = pos
        is_roll = bool(p.get("roll"))
        if not is_roll:
            day_now()["entries"] += 1                              # a ROLL is the same trade following the index down: it is capped by
                                                                   # MAX_ROLLS_PER_DAY, not by MAX_ENTRIES_PER_DAY, and must not consume
                                                                   # an entry (reenter() has already counted it as a roll)
        for which, leg in legs(pos):
            pf, tok, side = leg["pf"], leg["token"], leg["side"]
            live.add(pf)
            pf_side[pf], pf_token[pf], pf_ordered[pf] = side, tok, qty
            price = best_price(tok, side)
            chase[pf] = {"token": tok, "side": side, "qty": qty, "price": price, "tries": 0, "kind": "entry",
                         "last": time.time(), "forced": False}
            send_place(pf, tok, side, qty, price).add_done_callback(
                lambda f, n=name, w=which: settled_entry(n, w, f))
        d = day_now()
        which_one = (f"roll {d['rolls']}{'' if MAX_ROLLS_PER_DAY is None else ' of ' + str(MAX_ROLLS_PER_DAY)}"
                     if is_roll else f"entry {d['entries']} of {MAX_ENTRIES_PER_DAY}")
        lot = lot_of(short_token)                                  # the multiplier: points x lot size x lots is the real cash
        print(f"{name}: SELL {qty} lot(s) {legs_['short_strike']:g} PE at {short_px:g} (PF {a_short['pf']}), BUY {qty} lot(s) "
              f"{legs_['long_strike']:g} PE at {long_px:g} (PF {a_long['pf']}) -- net CREDIT {credit:+.2f} on a {pos['width']:g} pt "
              f"width, so the worst case is {pos['width'] - credit:.2f} pts "
              f"= {(pos['width'] - credit) * lot * qty:,.0f} at a lot size of {lot}; "
              f"Synthetic {pos['spot']:.0f}, {which_one} today")

    def settled_entry(name, which, future):
        """One entry leg's own pf answered (called from the NATS thread). An ack only says the order is WORKING."""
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
            if pos["short"]["ok"] and pos["long"]["ok"]:
                pos["state"] = "open"
            return
        print(f"{name}: {which} leg entry FAILED ({why})")
        live.discard(leg["pf"])
        chase.pop(leg["pf"], None)
        last_fail[name] = time.time()
        other = pos["long" if which == "short" else "short"]
        if other["ok"]:
            pos["state"] = "open"                                  # so leave() will act on it
            leave(name, f"the {which} leg's entry failed -- the remaining leg is NAKED and is closed at once", urgent=True)
        elif other["ok"] is False:
            state[name]["position"] = None                         # both legs refused: nothing is open
            untrack_legs(pos)
        # other["ok"] is None: its own callback has not come yet, and will take this same branch

    def release_entry(name, which, pf, token, qty, attempt=1):
        """An ENTRY portfolio, UNSUB_AFTER_S after its ack. An unsubscribe destroys the plugin instance and any order still working with
        it, so this only lets go once the entry has actually filled; while the fills are short it waits again (up to EXIT_SETTLE_TRIES),
        and after that it cancels whatever is still resting and keeps only what really filled. Letting the entry PF go frees its
        MAX_PORTFOLIOS slot: the leg is then held with no plugin of its own, and its exit is a NEW portfolio either way."""
        got = lots_filled(pf, token)                               # LOTS, so it is comparable with qty (which is what was ordered)
        pos = state[name]["position"]
        if pos is None or pos[which]["pf"] != pf:                  # the position is already gone: just let the slot go
            chase.pop(pf, None)
            release(pf, token)
            return
        if got >= qty:
            chase.pop(pf, None)
            release(pf, token)
            return
        if attempt < EXIT_SETTLE_TRIES:
            print(f"{name}: {which} entry PF {pf} has filled {got} of {qty}; waiting before its unsubscribe ({attempt} of {EXIT_SETTLE_TRIES})")
            later(release_entry, name, which, pf, token, qty, attempt + 1)
            return
        chase.pop(pf, None)
        send_cancel(pf)
        release(pf, token)
        other = pos["long" if which == "short" else "short"]
        if got <= 0:
            print(f"{name}: {which} entry PF {pf} never filled after {EXIT_SETTLE_TRIES} waits; cancelled")
            if lots_filled(other["pf"], other["token"]) > 0:
                leave(name, f"the {which} leg never filled -- the {('long' if which == 'short' else 'short')} leg is NAKED and is "
                            f"closed at once", urgent=True)
            else:
                state[name]["position"] = None
                untrack_legs(pos)
                last_fail[name] = time.time()
            return
        pos[which]["qty"] = got                                    # a part fill IS the leg: its exit closes exactly this
        print(f"{name}: {which} entry PF {pf} filled {got} of {qty} lot(s) after {EXIT_SETTLE_TRIES} waits; the rest is cancelled")
        if got != lots_filled(other["pf"], other["token"]):
            print(f"{name}: WARNING -- the legs are NOT the same size (short {lots_filled(pos['short']['pf'], pos['short']['token'])}, "
                  f"long {lots_filled(pos['long']['pf'], pos['long']['token'])} lot(s)). An unmatched short PE is a NAKED short put: "
                  f"closing the whole spread now.")
            leave(name, "the legs did not fill to the same size", urgent=True)

    # ---- exit: a NEW portfolio per leg, opposite side, spread-gated then forced -------------------------------------------------------
    def leg_open_qty(leg):
        """What of this leg is really open, IN LOTS: its entry's own confirmed fills, less whatever an earlier exit of it already closed.
        CLAMPED to the lots that were actually ordered. The clamp is the safety net under FILL_QTY_UNIT: if that setting is wrong in the
        dangerous direction the closing order would otherwise be the lot size times too big, and on a short put spread an over-sized
        close does not flatten the position, it OPENS the opposite one. It can never ask for more than was sent."""
        got = lots_filled(leg["pf"], leg["token"]) - leg.get("closed", 0)
        return max(0, min(got, leg["ordered"] - leg.get("closed", 0)))

    def leave(name, why, urgent=False):
        """Arm the spread-gated exit of BOTH legs. `urgent` fires them immediately, without waiting for the spread: that is for a leg
        left naked, where waiting is the bigger risk."""
        pos = state[name]["position"]
        if pos is None or pos["state"] not in ("open", "entering"):
            return
        if name in pending_exit:
            return
        if _unsafe:                                                # the fills cannot be converted to lots: sending a close sized from
            count("exit refused (fill quantities not sizeable)")   # them could OPEN the opposite position. Leave it to the operator.
            print(f"{name}: {why} -- but NO EXIT IS SENT: the fill quantities cannot be converted to lots (see the FILL_QTY_UNIT "
                  f"message above), so a close sized from them is not safe. The position is STILL OPEN: close it from the console.")
            return
        bad = False
        for which, leg in legs(pos):
            st_pf = pf_state(leg["pf"])
            if st_pf is not None and st_pf.squared:                # the operator closed it from the console: the engine is already flat
                print(f"{name}: {why}, but {which} PF {leg['pf']} was squared up by {st_pf.by}; that leg is dropped, no exit sent for it")
                leg["done"] = True
            elif st_pf is not None and st_pf.paused:               # PAUSED is NOT squared up: the pause cancels what is RESTING and
                print(f"{name}: {why}: {which} PF {leg['pf']} is paused by {st_pf.by}, but its fills are still open; "   # leaves the fills
                      f"the exit goes out on a new portfolio")     # alone. The exit is a NEW portfolio either way.
            if not leg["done"] and leg_open_qty(leg) <= 0:
                print(f"{name}: {why}, but {which} PF {leg['pf']} shows no confirmed fill yet; nothing to close on that leg")
                leg["done"] = True
            if not leg["done"]:
                bad = True
        if not bad:                                                # nothing confirmed open on either leg
            roll = bool(pos.get("roll"))
            state[name]["position"] = None
            untrack_legs(pos)
            if roll:
                reenter(name)
            return
        pos["state"] = "exiting"
        if STOP_DAY_ON_PROFIT and not pos.get("roll") and not why.startswith("stop-loss"):
            now_val = spread_value(pos)
            if now_val is not None and pos["credit"] and pos["credit"] - now_val > 0:
                day_now()["won"] = True                            # closed green: no further entry today
                print(f"{STRATEGY}: {name} closed in profit -- no more entries today (STOP_DAY_ON_PROFIT)")
        now_val = spread_value(pos)
        shown = "unknown" if now_val is None else f"{now_val:+.2f}"
        pnl = "unknown" if now_val is None else f"{pos['credit'] - now_val:+.2f}"
        print(f"{name}: {why}, closing (credit {pos['credit']:+.2f}, worth {shown} now, so {pnl} pts)")
        deadline = time.time() + (0.0 if urgent else SPREAD_WAIT_S)
        pending_exit[name] = {"why": why, "deadline": deadline, "urgent": bool(urgent)}
        if urgent:
            pump_pending()                                         # do not wait for the next tick: a naked leg goes now

    def exit_spreads_ok(pos):
        """Both legs' CLOSING sides tight enough: the short PE is bought back (side 1, against the ask) and the long PE sold (side 2,
        against the bid). Only the legs that are not already done count."""
        return all(spread_ok(leg["token"], 1 if leg["side"] == 2 else 2)
                   for _, leg in legs(pos) if not leg["done"] and leg["exit_pf"] is None)

    def fire_exit(name, forced=False):
        """Send the closing LimitOrder of every leg that still needs one: a BRAND-NEW portfolio on the opposite side, sized from
        CONFIRMED FILLS, never the entry portfolio's squareup."""
        pos = state[name]["position"]
        if pos is None:
            pending_exit.pop(name, None)
            return
        for which, leg in legs(pos):
            if leg["done"] or leg["exit_pf"] is not None:
                continue
            qty = leg_open_qty(leg)
            if qty <= 0:
                leg["done"] = True
                continue
            closing_side = 1 if leg["side"] == 2 else 2
            price = best_price(leg["token"], closing_side)
            if price <= 0:                                         # cannot even force it without a quote: try again shortly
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
            print(f"{name}: closing {qty} of the {which} PE on NEW PF {pf} at {price}"
                  f"{' (forced, spread never tightened)' if forced else ''}")
            send_place(pf, leg["token"], closing_side, qty, price).add_done_callback(
                lambda f, n=name, w=which, p=pf, q=qty: settled_exit(n, w, p, f, q))
        pending_exit.pop(name, None)

    def settled_exit(name, which, pf, future, qty=0):
        """One exit leg's own pf answered (called from the NATS thread)."""
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        pos = state[name]["position"]
        if ok:
            if pos is not None:                                    # an ack only says the order is WORKING: the leg stays open until its
                pos["state"] = "exiting"                           # fills are in, so a half-filled or unfilled exit cannot be forgotten
            later(release_exit, name, which, pf, qty, 1)
            return
        live.discard(pf)
        chase.pop(pf, None)
        if pos is not None:
            pos[which]["exit_pf"], pos[which]["exit_qty"] = None, 0
            pos["state"] = "open"
        print(f"{name}: {which} leg exit FAILED ({why}); still open, it is armed again")

    def release_exit(name, which, pf, qty, attempt=1):
        """An EXIT portfolio, UNSUB_AFTER_S after its ack. Only lets go once the exit has actually filled; while the fills are short it
        waits again (up to EXIT_SETTLE_TRIES). If they never come it cancels what is left, gives the slot back, and puts the leg back to
        open with the amount still uncovered, so the next trigger sends a fresh exit rather than leaving it unwatched."""
        token = pf_token.get(pf)
        got = lots_filled(pf, token) if token is not None else filled.get(pf, 0)      # LOTS: comparable with qty, which was ordered in lots
        pos = state[name]["position"]
        if pos is None:                                            # already gone
            if UNSUB_AFTER_S is None:
                live.discard(pf)
            elif token is not None:
                release(pf, token)
            return
        leg = pos[which]
        if leg["done"] and leg["exit_pf"] is None:                 # on_trade already saw this exit fill in full and did the accounting:
            if UNSUB_AFTER_S is None:                              # adding `got` to leg["closed"] a second time would double-count it
                live.discard(pf)
            elif token is not None:
                release(pf, token)
            return
        if qty <= 0 or got >= qty:
            leg["closed"] = leg.get("closed", 0) + got
            leg["done"] = True
            leg["exit_pf"] = None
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
        left = qty - got
        pos["state"] = "open"                                      # STILL OPEN: armed again by the next straddle point or tick
        print(f"{name}: {which} exit PF {pf} filled only {got} of {qty} after {EXIT_SETTLE_TRIES} waits; {left} is STILL OPEN and will "
              f"be exited again")

    def legs_closed(name):
        """Called when a leg finishes closing: once BOTH are done the position is gone -- and a ROLL goes straight back in."""
        pos = state[name]["position"]
        if pos is None or not (pos["short"]["done"] and pos["long"]["done"]):
            return
        roll = bool(pos.get("roll"))
        state[name]["position"] = None
        untrack_legs(pos)
        pending_exit.pop(name, None)
        if roll:
            reenter(name)

    def reenter(name):
        """The roll: straight back in around the NEW money, no filters. It still goes through the spread gate, because an order that is
        not priced is not an order -- but it does NOT count against MAX_ENTRIES_PER_DAY (it is the same trade following the index down).
        MAX_ROLLS_PER_DAY caps it; manage_bar() checks that BEFORE closing, so a refused roll closes without re-opening."""
        if not (in_window() and algo_sending(STRATEGY)):
            print(f"{name}: the roll is not re-entered (outside the window, or sending is OFF); the book is flat")
            return
        day_now()["rolls"] += 1
        if arm_entry(name, roll=True):
            count("rolled")
            print(f"{name}: rolled -- waiting for both legs' spreads to open a fresh spread at the new money "
                  f"(roll {day_now()['rolls']}{'' if MAX_ROLLS_PER_DAY is None else ' of ' + str(MAX_ROLLS_PER_DAY)} today)")
        else:
            print(f"{name}: the roll could not be re-entered; the book is flat and waits for the filters again")

    # ---- the chase --------------------------------------------------------------------------------------------------------------------
    def chase_check(pf):
        """One check of a resting order, at most one re-price ("apply") every CHASE_EVERY_S: re-price it if the spread is still ok AND
        the price moved since the last one sent; cancel once CHASE_TRIES is used up. An EXIT is chased for real: it is a fresh
        `subscribe` on its own portfolio, so that plugin instance is in its ENTRY state and onParamsUpdate MODIFYs its order exactly
        like an entry's. A FORCED exit does not wait for the spread -- it was forced because the spread never tightened."""
        c = chase.get(pf)
        if c is None:
            return
        if time.time() - c["last"] < CHASE_EVERY_S:
            return                                                  # on_tick calls this on EVERY tick, so without this gate all
                                                                    # CHASE_TRIES re-prices could be spent in a fraction of a second
        st_pf = pf_state(pf)
        if st_pf is not None and (st_pf.paused or st_pf.squared):    # PauseUnPauseEvent(False) is a NO-OP for this plugin, so an "apply"
            chase.pop(pf, None)                                     # from the chase would UN-PAUSE it and re-arm what the operator
            print(f"{STRATEGY}: PF {pf} {'squared up' if st_pf.squared else 'paused'} by {st_pf.by}; chase stopped")
            return                                                  # just cancelled. Stop chasing instead.
        if lots_filled(pf, c["token"]) >= c["qty"]:
            chase.pop(pf, None)                                     # fully filled: nothing left to re-price or cancel
            return
        if c["tries"] >= CHASE_TRIES:
            chase.pop(pf, None)
            send_cancel(pf)
            got = lots_filled(pf, c["token"])
            print(f"{STRATEGY}: PF {pf} {c['kind']} chase used up {CHASE_TRIES} tries, cancelled (filled {got} of {c['qty']} lot(s))")
            return                                                  # release_entry / release_exit own what happens next
        if not spread_ok(c["token"], c["side"]) and not c["forced"]:
            return                                                  # spread went bad again: wait, this does not count as a try
        price = best_price(c["token"], c["side"])
        if price == c["price"] or price <= 0:
            return                                                  # unchanged: wait, doesn't count as a try either
        send_modify(pf, c["qty"], price)
        c["price"] = price
        c["tries"] += 1
        c["last"] = time.time()

    def pump_pending():
        """One pass of what the tick listener does: fire a pending entry once BOTH spreads are good (drop it at its deadline), fire a
        pending exit the same way but FORCE it at its deadline, and re-price whatever is already chasing. close_out() calls this itself
        so that a close-out never waits on the next tick to arrive."""
        for name, p in list(pending_entry.items()):
            if not (in_window() and algo_sending(STRATEGY)):
                drop_entry(name, "the window closed or sending went OFF while waiting for the spread")
            elif entry_spreads_ok(p):
                fire_entry(name)
            elif time.time() >= p["deadline"]:
                drop_entry(name, "entry spreads never both tightened")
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

    # ---- the ticks: the spread gate, the chase and the optional target/stop all run on them -------------------------------------------
    tick_state = []                                                # [the table of followed tokens, the tick listener]

    def on_tick(update, is_replay):
        """Every price tick of a followed leg token (the engine filters the feed). fo_market_data is a last_by("PF") table: a token's
        first tick arrives as an added row, every one after that as a modified row -- both must be read."""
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

    tick_jobs = queue.Queue()                                      # (token, add?) jobs for the one worker thread: Deephaven refuses an input-table edit from inside a listener

    def tick_worker():
        """Adds / removes the followed leg tokens, one at a time and in order, outside any listener."""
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
        """Add / remove one leg token to the set whose ticks are followed. Only queued here: the worker does it."""
        if tick_state:
            tick_jobs.put((int(token), bool(on)))

    def tick_start():
        """Ticks are NOT optional in this script: every entry and every exit waits for the spread and then chases its order on them, so
        without this the whole spread-gate / chase machinery has nothing driving it and nothing can be sent."""
        feed = globals().get(FEED_TABLE)
        if feed is None:
            raise RuntimeError(f"no table {FEED_TABLE!r} in this session: start the feed before pasting this script")
        from deephaven import dtypes, input_table
        from deephaven.table_listener import listen
        keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
        ticks = feed.where_in(keys, "token").where("ltp > 0").view(["token", "ltp", "b0p", "a0p"])    # only the followed legs' ticks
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
        print(f"{STRATEGY}: spread gate (SPREAD_MAX {SPREAD_MAX}) / chase ({CHASE_TRIES} tries every {CHASE_EVERY_S}s)"
              + (" / target-stop" if (TARGET_PCT is not None or STOP_PCT is not None) else "")
              + f" live on {FEED_TABLE}")

    def on_trade(update, is_replay):
        """orders_trade: its PF is wire-level (USER * PF_PER_USER + the book's pf), converted back before matching. Unlike india/23 this
        is NOT display only: every exit is sized from `filled`, so these numbers decide what is sent."""
        ch = update.added(["PF", "buy_sell", "fill_quantity"])
        if ch is None:
            return
        for wire_pf, bs, qty in zip(ch["PF"], ch["buy_sell"], ch["fill_quantity"]):
            pf = int(wire_pf) - USER * PF_PER_USER
            if pf not in pf_side:
                continue
            q = int(qty)
            opens = pf_side[pf]                                     # fills are NETTED, not summed: a fill on the opening side adds, one
            filled[pf] = filled.get(pf, 0) + (q if int(bs) == opens else -q)             # on the other side (a squareup) takes away
            tok = pf_token.get(pf)
            if tok is not None:
                note_fill(pf, tok)                                  # settles lots-vs-units on the first fill, before anything is sized
            got = lots_filled(pf, tok) if tok is not None else filled[pf]                # LOTS: every qty below was ordered in lots
            c = chase.get(pf)                                       # the fills say this order is done, so stop chasing it HERE: chase_check
            if c is not None and got >= c["qty"] > 0:               # makes the same check, but only when the next tick reaches it -- and
                chase.pop(pf, None)                                 # until then a cancel could hit an order that is already complete
            for name, s in list(state.items()):                     # an exit that has now filled in full closes its leg AT ONCE, rather
                pos = s["position"]                                 # than waiting out UNSUB_AFTER_S with the position still shown open
                if pos is None:
                    continue
                for which, leg in legs(pos):
                    if leg["exit_pf"] == pf and got >= leg.get("exit_qty", 0) > 0:
                        leg["closed"] = leg.get("closed", 0) + leg["exit_qty"]
                        leg["done"], leg["exit_pf"] = True, None
                        legs_closed(name)

    def start_trade_listener():
        """orders_trade is a plain console table, not a service's own, so watch() may never see it: it is read directly, the same way
        tick_start() reads FEED_TABLE."""
        from deephaven.table_listener import listen
        table = globals().get("orders_trade")
        if table is None:
            return None
        old = current().shared.setdefault("trade_handles", {}).pop(STRATEGY, None)
        if old is not None:
            old.stop()
        handle = listen(table, on_trade, do_replay=False)
        current().shared["trade_handles"][STRATEGY] = handle
        print(f"{STRATEGY}: following orders_trade -- every exit is sized from its confirmed fills")
        return handle

    def trade_listener_retry(attempt=1):
        """orders_trade may not be in the session yet when this script starts. It is NOT optional here: without it `filled` stays empty,
        so leave() finds nothing confirmed open and no exit is ever sized. Kept being looked for, loudly."""
        if trade_listener[0] is not None:
            return
        try:
            trade_listener[0] = start_trade_listener()
        except Exception as e:
            print(f"{STRATEGY}: could not follow orders_trade ({e})")
        if trade_listener[0] is None:
            if attempt <= 60:                                      # about ten minutes of looking
                t = threading.Timer(10.0, trade_listener_retry, (attempt + 1,))
                t.daemon = True
                t.start()
                if attempt == 1:
                    print(f"{STRATEGY}: orders_trade is not in the session yet -- NOTHING CAN BE EXITED until it is (every exit is "
                          f"sized from its confirmed fills), so it is looked for every 10s")
            else:
                print(f"{STRATEGY}: orders_trade never arrived. No exit can be sized from fills: close any position from the console.")

    stopping = []

    def time_stop():
        """The time exit: what stop() does by hand -- the SAME limit-order exit as a target or a stop, never a squareup."""
        print(f"{STRATEGY}: time exit {EXIT_AT:%H:%M}: closing every open position with limit orders (never a squareup), then stopping")
        try:
            stop()
        except Exception as e:
            print(f"{STRATEGY}: the time exit could not stop the automation ({e}); run dipput_us_stop() by hand")

    # ---- by hand ---------------------------------------------------------------------------------------------------------------------
    def exit_all():
        """Close every open position now (arms the spread-gated exit of each leg, same as a normal exit -- it is not instant)."""
        for name in list(state):
            pos = state[name]["position"]
            if pos is not None:
                pos["roll"] = False                                # a hand exit is not a roll: it does not re-open
            leave(name, "exit_all")

    def release_remaining():
        """At the stop: let go of every portfolio this script still holds. A portfolio whose leg is STILL OPEN is deliberately left
        alone -- its order is the only thing working to close it, and an unsubscribe would destroy that order with the plugin."""
        busy = set()
        for s in state.values():
            pos = s["position"]
            if pos is None:
                continue
            for _, leg in legs(pos):
                busy.add(leg["pf"])
                if leg.get("exit_pf"):
                    busy.add(leg["exit_pf"])
        futures = []
        for pf in sorted(live - busy):
            if pf in chase:                                        # something may still be resting on it: the plugin's only cancel path
                chase.pop(pf, None)
                send_cancel(pf)
            token = pf_token.get(pf)
            if token is None:
                print(f"{STRATEGY}: PF {pf} has no token recorded, so it cannot be unsubscribed from here; do it from the console")
                continue
            fut = release(pf, token)
            if fut is not None:
                futures.append(fut)
        if futures:
            from concurrent.futures import wait as _wait           # the unsubscribes are queued on the NATS lanes: wait for them HERE,
            _, pend = _wait(futures, timeout=15.0)                 # because the very next thing the stop does is switch sending OFF
            if pend:
                print(f"{STRATEGY}: {len(pend)} of {len(futures)} unsubscribe(s) had not gone out after 15s; check the log and the console")
        if busy:
            print(f"{STRATEGY}: {len(busy)} portfolio(s) left subscribed because their leg is still open: "
                  + ", ".join(str(p) for p in sorted(busy)))

    def close_out(why):
        """Close every open position with THIS script's own exit -- a limit order on a new portfolio per leg, spread-gated and then
        forced, exactly as a target or a stop would -- and never the engine's squareup. Called by stop() (and so by the time exit)
        BEFORE the listeners go, because it is the tick listener that fires a pending exit and then chases it."""
        def open_names():
            return [n for n, s in state.items() if s["position"] is not None]

        for name in list(pending_entry):
            drop_entry(name, f"{why}: the pending entry is dropped")
        if not open_names():
            return []
        print(f"{STRATEGY}: {why}: closing {len(open_names())} position(s) with limit orders (waiting up to {CLOSE_WAIT_S:g}s for the fills)")
        for name in open_names():
            pos = state[name]["position"]
            if pos is not None:
                pos["roll"] = False                                # a close-out never re-opens
            leave(name, why)
        wait_spread = min(SPREAD_WAIT_S, CLOSE_WAIT_S / 2.0)       # the spread still gets its chance, but a close-out cannot spend the
        for px in pending_exit.values():                           # whole CLOSE_WAIT_S waiting for it
            px["deadline"] = min(px["deadline"], time.time() + wait_spread)
        deadline = time.time() + CLOSE_WAIT_S
        while time.time() < deadline and (open_names() or pending_exit) and current() is my_app and my_app.get(STRATEGY) is my_run:
            pump_pending()                                         # the same spread gate and chase the tick listener runs, driven from
            time.sleep(1.0)                                        # here: a close-out must not depend on a tick arriving
        left = open_names()
        if left:
            print(f"{STRATEGY}: STILL OPEN after {CLOSE_WAIT_S:g}s: {', '.join(left)}. Nothing was squared up (this script only ever "
                  f"exits with limit orders): close them from the console, or run dipput_us_exit_all() again")
        return left

    def status():
        open_n = sum(1 for s in state.values() if s["position"] is not None)
        d = day_now()
        print(f"{STRATEGY}: sending {'ON' if algo_sending(STRATEGY) else 'OFF'}, {open_n} open position(s), {len(state)} underlying(s); "
              f"{d['entries']}/{MAX_ENTRIES_PER_DAY} entries and {d['rolls']}"
              f"{'' if MAX_ROLLS_PER_DAY is None else '/' + str(MAX_ROLLS_PER_DAY)} roll(s) today"
              + (", a trade closed green so the day is over" if d["won"] else "")
              + ("" if has_vt[0] else ", straddle_series has NO VT column so nothing can be entered")
              + ("" if trade_listener[0] is not None else ", orders_trade is NOT being followed so no exit can be sized"))
        for name, s in state.items():
            pos = s["position"]
            if pos is not None:
                now_val = spread_value(pos)
                shown = float("nan") if now_val is None else now_val
                move = (100.0 * (pos["credit"] - shown) / pos["credit"]) if pos["credit"] else float("nan")
                got_s = lots_filled(pos["short"]["pf"], pos["short"]["token"])
                got_l = lots_filled(pos["long"]["pf"], pos["long"]["token"])
                roll_at = pos["spot"] - ROLL_DROP if ROLL_DROP is not None else float("nan")
                print(f"   {name:10} {pos['short']['qty']} lot(s), filled {got_s}/{got_l}  SELL {pos['short_strike']:g} PE / BUY "
                      f"{pos['long_strike']:g} PE  credit {pos['credit']:+.2f} now {shown:+.2f} ({move:+.2f}%)  entered at Synthetic "
                      f"{pos['spot']:.0f}, rolls below {roll_at:.0f}, out on VT >= {VT_OUT}  PF {pos['short']['pf']}/"
                      f"{pos['long']['pf']}  {pos['state']}")
            else:
                def _f(x):
                    return "-" if x is None else f"{x:.2f}"
                hist = [h for h in s.get("vt_hist", ()) if h is not None and h == h]
                print(f"   {name:10} flat   DTE {dte_of(name)}  synth-range {_f(s.get('last_synth_range_pos'))}  "
                      f"v-range {_f(s.get('last_range_pos'))}  VT {_f(s.get('last_vt'))}  run {sum(1 for h in hist if h < VT_MAX)}/{VT_RUN}"
                      f"  (need <= {SYNTH_RANGE_MAX}, <= {V_RANGE_MAX}, <= {VT_MAX}, DTE in {ONLY_DTE})")
        print(f"   waiting on spread: {len(pending_entry)} entry, {len(pending_exit)} exit(s); chasing: {len(chase)} order(s)")
        print("   signals: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none yet"))

    try:                                                           # read the earlier sessions NOW (one read per day file), not at the first signal
        absolute_warm("v", V_LEVEL, sorted(state), V_CYCLES, ref="open")
    except Exception as e:
        print(f"absolute(): the earlier sessions could not be preloaded ({e}); they are read at the first signal instead")
    try:
        backfill_straddle()
    except Exception as e:
        print(f"{STRATEGY}: the straddle_series backfill failed ({e}); today's open/range tracking starts from the first live point instead")

    for name in state:                                             # say the lot size out loud: it is what FILL_QTY_UNIT turns on, and
        try:                                                       # the one number that makes a mis-sized close expensive
            tbl = strikes(name, expiry=0, type="PE", show=False)
            lot = lot_of(int(tbl.iloc[len(tbl) // 2]["token"])) if tbl is not None and len(tbl) else 0
        except Exception:
            lot = 0
        if lot > 1:
            print(f"{name}: lot size {lot}, from {_lot_src[0]}. QTY is sent in LOTS and every exit is sized from orders_trade's "
                  f"fill_quantity, so the two must be in the same unit: FILL_QTY_UNIT is {FILL_QTY_UNIT!r}"
                  + (", which is settled from the first fill and printed when it is" if FILL_QTY_UNIT == "auto" else ""))
        elif lot == 1:
            print(f"{name}: lot size 1, so lots and units are the same number and FILL_QTY_UNIT cannot matter here")
        else:
            print(f"{name}: the LOT SIZE IS NOT KNOWN ({_lot_src[0]}). Every exit is sized from orders_trade's fill_quantity while QTY "
                  f"is sent in lots, so if this contract's lot size is not 1 the two are in different units. With QTY = 1 lot the first "
                  f"fill settles it on its own (filled > ordered proves units, and the ratio is then the lot size); with more than one "
                  f"lot it cannot, and exits will not be sized from fills. Add a LotSize column to the contract file.")

    tick_start()
    straddle_listener = watch("straddle_series", on_straddle, owner=STRATEGY)
    trade_listener_retry()

    def stop():
        close_out("stop")                                          # FIRST, with the listeners still running: the exits are limit orders
        for timer in list(timers):                                 # and need the ticks to chase them
            timer.cancel()
        timers.clear()
        release_remaining()                                        # the stop unsubscribes its own portfolios: no timer is left to do it
        straddle_listener.stop()
        if trade_listener[0] is not None:
            trade_listener[0].stop()
        if tick_state:
            tick_state[1].stop()
            tick_jobs.put(None)
        algo_stop(STRATEGY, unsubscribe=False)                     # NO squareup and no unsubscribe-all: every position was closed above
                                                                   # with a limit order, and each portfolio is unsubscribed UNSUB_AFTER_S
                                                                   # after it is done with, by its own release_entry / release_exit timer

    algo_on_close(STRATEGY, lambda: close_out("square up all"))     # the console's / the UI's square-up-all (and algo_stop) close with
                                                                   # THIS exit, not with a squareup -- and this is also what makes the
                                                                   # console show the US "Square up all" button for this strategy
    shared = globals()
    shared["dipput_us_status"], shared["dipput_us_exit_all"], shared["dipput_us_stop"] = status, exit_all, stop
    nats_send(True, client=STRATEGY)                               # NOW it may send. Stop just this automation: nats_send(False, client=STRATEGY)


run_dipbounce_put_us()
