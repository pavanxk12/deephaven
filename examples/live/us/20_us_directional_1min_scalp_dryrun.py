# US BASKET + EXTREME FILTERS + CrossOrder, 1-minute scalp, DRY RUN: the same strategy as 14 (USER's "directional_1min_scalp" version, SIGNAL_BAR "1min"), with one
# addition: DRY_RUN. A plain script (functions, no class). Paste in the US server's terminal after the services are up (init.py).
#
#   DRY_RUN = True    no order is EVER sent: enter()/leave()/release() never call send_entry/send_exit/unsubscribe, no portfolio number is ever asked of the book
#                     (pf_assign needs sending ON to give one; this never asks it), and nats_send(True, ...) at the end is skipped so the real sending switch stays OFF.
#                     Every entry/exit instead PRINTS what it would have sent, using a fake pf id ("DRY-1", "DRY-2", ...). Prices, candles, the live feed and every
#                     filter (TODAY / basket avg / relative / absolute / rvol) are the real, live ones -- only the order-sending is mocked, so this is a way to watch
#                     the signal and exit logic fire for real without risking an order. DRY_RUN = False makes it behave exactly like 14 (real orders, once sending is ON).
#
#   The basket        BASKETS = {"tech": [...], "chips": [...], "other": [...]}: named sector baskets. A symbol is ranked against the OTHERS of its own basket only (each saved in baskets.txt too).
#   The signal        at the end of every SIGNAL_BAR bar ("1min" here, so every 1-minute close), for each stock that has no position, four filters in this order:
#                     0. TODAY      the latest SIGNAL_BAR close must be the HIGHEST of today's SIGNAL_BAR closes so far (a BUY) or the LOWEST (a SELL) (DAY_EXTREME); a stock that is neither is
#                                   dropped here, before anything else is asked.
#                     1. BASKET AVG the basket's own AVERAGE % change from the open (across every member, from the same relative() read filter 2 uses): BUY needs it at least BASKAVG_LONG,
#                                   SELL needs it at or below BASKAVG_SHORT. A basket-wide momentum gate, not a per-stock ranking.
#                     2. RELATIVE   the stock must be EXTREME against its basket (relative()), for the % change from the OPEN and the % change from the VWAP. BUY needs it the BEST of the basket
#                                   (percentile 100) on both; SELL needs it WEAK (below EXTREME[0]) on both. DIRECTION_MATCH = True: BUY needs the best, SELL the weak side. False: either passes.
#                     3. ABSOLUTE   the stock must also be EXTREME against its own earlier days at the same minute (absolute(), ABS_DAYS = 22 saved days). BUY needs it above 90 on both refs;
#                                   SELL needs it below EXTREME[0] on both, on the same side as filter 2.
#                     4. RVOL       today's cumulative volume so far (absolute("volume", ...)) must be at least RVOL_MIN_MULT times the AVERAGE of the same point in the session over the
#                                   previous ABS_DAYS days. Not directional (no side of its own): a gate on both BUY and SELL alike. Off when RVOL_MIN_MULT is None, or ABS_DAYS is 0.
#                     5. TURNOVER   today's cumulative traded VALUE (price x volume, dollars) so far must be at least TURNOVER_MIN. A flat floor, not a ranking: it screens out stocks too
#                                   thin to trade in size, regardless of what the other filters say. Not directional. Off when TURNOVER_MIN is None.
#                     Each filter runs only for the stocks that passed the one before it. With fewer than half of the days in the files absolute() cannot tell and there is no trade.
#                     A trade needs the sides of 0 and 1 (and 2, and 3 when ABS_DAYS > 0) to agree on exactly one side.
#                     USE_IV = False: no IV filter (the US has no straddle series; True would make every entry say "cannot tell").
#   The exit          the script's own target and stop-loss on the price: +TARGET_PCT in its favour, or -STOP_PCT against it, on every price tick of the live feed for the open positions (TICK_EXITS)
#                     and on each 1-minute close. In DRY_RUN this is still checked for real (from the live feed), it just prints instead of sending a squareup.
#                     TRAIL_TRIGGER_PCT / PROFIT_LOCK_PCT (both None, or both set): once the move reaches TRAIL_TRIGGER_PCT the stop shifts, for the rest of that position's life, from -STOP_PCT
#                     to PROFIT_LOCK_PCT.
#   One entry         ONE_ENTRY_PER_STOCK = True: a stock is entered ONCE. After its take-profit, stop-loss or any other exit it is not entered again (until the script is pasted again).
#   The time exit     EXIT_AT (15:45 New York time): the automation is stopped the way algo_stop does it -- in DRY_RUN this just stops the listeners and prints, there is nothing live to square up.
#   The order         DRY_RUN = False: ENGINE["strategyname"] = "LimitOrder" (rests a limit order and MODIFYs it in place, never CrossOrder's immediate fill):
#                     {"strategyname": "LimitOrder", "TOKEN": <contract>, "SIDE": 1|2, "QTY": n lots, "PRICE": <int>, "SERVERCODE": ..., "ACCOUNT": "PRO", "ALGOID": "1", "MAX_TRIES": 5}
#   The spread gate   DRY_RUN = False only (DRY_RUN's mock positions open/close instantly, there is nothing to gate): ENTRY and EXIT both wait for the live spread (SPREAD_MAX, from
#                     fo_market_data's b0p/a0p/ltp) to tighten before sending anything. An ENTRY that never tightens within SPREAD_WAIT_S is dropped; an EXIT fires anyway once it times
#                     out. Once resting, an order is "chased": every CHASE_EVERY_S, if the spread is still OK and the best price has moved, an "apply" re-prices it in place, up to
#                     CHASE_TRIES times; after that it is paused (cancelled) and, for an entry, unsubscribed. An EXIT is a brand-new portfolio (opposite side, NOT `squareup`); its QTY
#                     is the REAL filled amount read from `orders_trade`, never the original target. CHECK on the US server before real money: SERVERCODE and ACCOUNT are India's values.
#
# EVERYTHING is inside the function run_directional(): the only names left in the terminal start with directional:
#   directional_status()   directional_exit_all()   directional_stop()   (stop pauses, squares up and unsubscribes every portfolio, then stops; in DRY_RUN there is nothing to square up)
# Positions are kept in the script only: if you stop it or Deephaven restarts while a position is open, it no longer knows about it (DRY_RUN: nothing was ever really open).


def run_directional():
    import contextlib
    import io
    import queue
    import threading
    import time
    from contextlib import nullcontext
    from datetime import datetime, time as dtime
    from zoneinfo import ZoneInfo

    import numpy as np
    import pandas as pd

    from algo import current
    from algo.comms.nats_service import NO_SERVICE
    from algo.core.timeframe import parse_timeframe
    from algo.ui.filters import PF_PER_USER             # orders_trade's own PF column is wire-level: USER * PF_PER_USER + the book's pf (31002 = user 3, book pf 1002)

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
    # Every value below is read from params.ini in this folder, section [directional_1min_scalp].
    # Change a number there, not here; this block only names what the script needs.
    PARAMS_SECTION = "directional_1min_scalp"
    P = _params(PARAMS_SECTION)
    
    USER = P["USER"]
    STRATEGY = P["STRATEGY"]
    DRY_RUN = P["DRY_RUN"]
    BASKETS = P["BASKETS"]
    TRADE_AS = P["TRADE_AS"]
    LEVEL = P["LEVEL"]
    BASKAVG_LONG = P["BASKAVG_LONG"]
    BASKAVG_SHORT = P["BASKAVG_SHORT"]
    REL_BUY = P["REL_BUY"]
    REL_SELL = P["REL_SELL"]
    ABS_BUY = P["ABS_BUY"]
    ABS_SELL = P["ABS_SELL"]
    DIRECTION_MATCH = P["DIRECTION_MATCH"]
    USE_IV = P["USE_IV"]
    DAY_EXTREME = P["DAY_EXTREME"]
    ABS_DAYS = P["ABS_DAYS"]
    RVOL_MIN_MULT = P["RVOL_MIN_MULT"]
    TURNOVER_MIN = P["TURNOVER_MIN"]
    SIGNAL_BAR = P["SIGNAL_BAR"]
    ACT_ON_BAR_END = P["ACT_ON_BAR_END"]
    TARGET_PCT = P["TARGET_PCT"]
    STOP_PCT = P["STOP_PCT"]
    TRAIL_TRIGGER_PCT = P["TRAIL_TRIGGER_PCT"]
    PROFIT_LOCK_PCT = P["PROFIT_LOCK_PCT"]
    TRAIL_STEP_PCT = P["TRAIL_STEP_PCT"]
    ONE_ENTRY_PER_STOCK = P["ONE_ENTRY_PER_STOCK"]
    QTY = P["QTY"]
    ENTRY_VALUE = P["ENTRY_VALUE"]
    ENGINE = P["ENGINE"]
    WINDOW = (_ptime(P, "WINDOW_START"), _ptime(P, "WINDOW_END"))
    EXIT_AT = _ptime(P, "EXIT_AT")
    MAX_PORTFOLIOS = P["MAX_PORTFOLIOS"]
    UNSUB_AFTER_S = P["UNSUB_AFTER_S"]
    EXIT_SETTLE_TRIES = P["EXIT_SETTLE_TRIES"]
    CLOSE_WAIT_S = P["CLOSE_WAIT_S"]
    TICK_EXITS = P["TICK_EXITS"]
    FEED_TABLE = P["FEED_TABLE"]
    SPREAD_MAX = P["SPREAD_MAX"]
    SPREAD_WAIT_S = P["SPREAD_WAIT_S"]
    CHASE_TRIES = P["CHASE_TRIES"]
    CHASE_EVERY_S = P["CHASE_EVERY_S"]
    FAIL_COOLDOWN_S = P["FAIL_COOLDOWN_S"]
    RETRY_RANKING_S = P["RETRY_RANKING_S"]
    # ==========================================================================
    REFS = ("pct_open", "pct_vwap", "iv")
    if not (BASKAVG_SHORT < BASKAVG_LONG and all(0 <= SELL[ref] < BUY[ref] <= 100 for SELL, BUY in ((REL_SELL, REL_BUY), (ABS_SELL, ABS_BUY)) for ref in REFS)
            and (TARGET_PCT is None or TARGET_PCT > 0) and (STOP_PCT is None or STOP_PCT > 0) and QTY >= 1 and (ENTRY_VALUE is None or ENTRY_VALUE > 0) and BASKETS and all(len(v) >= 3 for v in BASKETS.values())
            and ((TRAIL_TRIGGER_PCT is None) == (PROFIT_LOCK_PCT is None)) and (TRAIL_TRIGGER_PCT is None or TRAIL_TRIGGER_PCT > 0)
            and (TRAIL_STEP_PCT is None or (TRAIL_TRIGGER_PCT is not None and TRAIL_STEP_PCT > 0))
            and isinstance(ABS_DAYS, int) and 0 <= ABS_DAYS <= 400 and (RVOL_MIN_MULT is None or RVOL_MIN_MULT > 0)
            and (TURNOVER_MIN is None or TURNOVER_MIN > 0)
            and WINDOW[0] < EXIT_AT and isinstance(MAX_PORTFOLIOS, int) and MAX_PORTFOLIOS >= 0 and (UNSUB_AFTER_S is None or UNSUB_AFTER_S >= 0)
            and SPREAD_MAX > 0 and SPREAD_WAIT_S >= 0 and isinstance(CHASE_TRIES, int) and CHASE_TRIES >= 0 and CHASE_EVERY_S > 0):
        raise ValueError("BASKAVG_SHORT below BASKAVG_LONG; every SELL threshold must be below its BUY threshold, both inside 0 to 100, for pct_open, pct_vwap and iv in REL_BUY/REL_SELL/ABS_BUY/ABS_SELL, "
                         "TARGET_PCT and STOP_PCT (if set) above 0, TRAIL_TRIGGER_PCT and PROFIT_LOCK_PCT must both be None or both set (and TRAIL_TRIGGER_PCT above 0), "
                         "QTY at least 1, ABS_DAYS 0 to 400, RVOL_MIN_MULT None or above 0, TURNOVER_MIN None or above 0, EXIT_AT after the window opens, every basket needs at least 3 symbols, "
                         "SPREAD_MAX above 0, SPREAD_WAIT_S 0 or more, CHASE_TRIES a whole number 0 or more, CHASE_EVERY_S above 0, "
                         "and TRAIL_STEP_PCT (if set) needs TRAIL_TRIGGER_PCT set too and must be above 0")
    BAR_S = parse_timeframe(SIGNAL_BAR)                               # 60; refuses a size that does not line up with the clock
    basket_of = {}                                                 # symbol -> the name of its basket
    for name, members in BASKETS.items():
        for symbol in members:
            if symbol in basket_of:
                raise ValueError(f"{symbol!r} is in two baskets ({basket_of[symbol]!r} and {name!r}): a symbol belongs to one basket only")
            basket_of[symbol] = name

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                                  # taken here, in the terminal: the candle listener thread has none, and the ranking reads tables
    except Exception:                                              # (not in Deephaven, such as in a test)
        exec_ctx = nullcontext()

    nats_connect(user=USER, client=STRATEGY)                       # only checks the NATS service is up and this user may send (not used to send anything in DRY_RUN)
    registry_connect()                                             # ... and the portfolio registry. Neither starts anything.
    algo_start(USER, STRATEGY)                                     # its book (portfolio numbers) and its own sending switch, which starts OFF (stays OFF in DRY_RUN)
    my_app, my_run = current(), current().get(STRATEGY)            # THIS paste's session and automation. A release timer checks BOTH before it sends: current()
                                                                   # may by then be another session altogether (a restart), whose portfolios are not ours to touch
    for name, members in BASKETS.items():
        try:
            basket(name, members)                                  # saved in baskets.txt; the ranking below uses the list itself, so a read-only folder does not matter
        except Exception as e:
            print(f"basket {name!r} was not saved ({e}); the ranking still works from BASKETS")

    symbol_of = {}                                                 # token -> the basket entry it trades for
    for name in basket_of:
        info = contract(TRADE_AS.get(name, name), show=False)
        if info is None:
            print(f"{name}: no such contract, left out of the trading (it still counts in the basket)")
            continue
        symbol_of[int(info["token"])] = name
    if not DRY_RUN:
        pf_track(STRATEGY, list(symbol_of), slots=100)             # the portfolios it had before (a restart or a paste again): skipped in DRY_RUN, nothing real is ever assigned
    with contextlib.redirect_stdout(io.StringIO()):                # (algo_portfolios prints a table; only the numbers are needed)
        had = algo_portfolios(STRATEGY) if not DRY_RUN else None
    next_slot = {t: (int(had[had["instrument"] == t]["slot"].max()) + 1 if had is not None and (had["instrument"] == t).any() else 0) for t in symbol_of}
    dry_pf_counter = [0]                                           # DRY_RUN only: a fake, strictly-increasing pf id ("DRY-1", "DRY-2", ...), never a real portfolio number

    bars = {t: {} for t in symbol_of}                              # token -> {bar number: the last 1-minute close inside it}: what the TODAY filter checks
    last_px = {}                                                   # token -> the latest 1-minute close (candle)
    last_tick = {}                                                 # token -> the latest ltp from fo_market_data (tick, not candle): what spread_ok() compares bid/ask against (real mode only)
    best = {}                                                      # token -> (bid, ask), the latest best quotes from fo_market_data's b0p/a0p (real mode only)
    filled = {}                                                    # pf -> cumulative fill_quantity from orders_trade, for every pf this script holds (real mode only): the REAL filled size
    position = {}                                                  # token -> {side, entry, qty, pf, state}   state: entering | open | exiting (qty is the TARGET; filled[pf] is the real size)
    pending_entry = {}                                             # token -> {side, deadline}: a signal passed, waiting for SPREAD_MAX before the LimitOrder is actually sent (real mode only)
    pending_exit = {}                                              # token -> {why, qty, deadline}: an exit was triggered, waiting for SPREAD_MAX (real mode only; qty is the real filled amount)
    chase = {}                                                     # pf -> {token, side, qty, price, tries, kind}: a resting LimitOrder being re-priced (real mode only)
    last_cross = {}                                                # token -> the bar it was last entered on: not twice on one bar
    entered = set()                                                # tokens already entered by this script: with ONE_ENTRY_PER_STOCK they are not entered again
    last_fail = {}
    counts = {}                                                    # where the signals went (shown by status()): looked at, refused at which filter, ranking errors, entered
    retry = {}                                                     # token -> when its ranking first failed; looked at again on the next candle batches for RETRY_RANKING_S seconds

    def count(key):
        counts[key] = counts.get(key, 0) + 1

    def ranking_failed(token, first, e):
        """A ranking read raised: count it and, for RETRY_RANKING_S seconds from the first failure, look at this stock again on the next candle batch."""
        count("ranking errors")
        now = time.time()
        first = first or now
        said = (str(e).splitlines() or [""])[0][:150]
        if now - first < RETRY_RANKING_S:
            retry[token] = first
            print(f"{symbol_of[token]}: the ranking is not available ({said}); trying again on the next candle batch")
        else:
            print(f"{symbol_of[token]}: the ranking is still not available ({said}); no trade this time")

    def epoch_s(minute):
        """A candle's Minute (a numpy / pandas / Java time) as UTC epoch seconds."""
        return int(pd.Timestamp(minute).timestamp())

    def add_close(token, minute, close):
        b = bars[token]
        b[epoch_s(minute) // BAR_S] = float(close)
        for old in sorted(b)[:-600]:
            del b[old]

    if ABS_DAYS > 0:                                               # read the earlier days of every stock NOW (one read per day file for all of them), not in the candle thread at the first signal
        try:
            for warm_ref in ("open", "vwap"):
                absolute_warm("pct", LEVEL, sorted(set(symbol_of.values())), ABS_DAYS, ref=warm_ref)
            if USE_IV:
                absolute_warm("iv", LEVEL, sorted(set(symbol_of.values())), ABS_DAYS)
            if RVOL_MIN_MULT is not None:
                absolute_warm("volume", LEVEL, sorted(set(symbol_of.values())), ABS_DAYS)
        except Exception as e:
            print(f"absolute(): the earlier days could not be preloaded ({e}); they are read at the first signal instead")
    for t in symbol_of:                                            # today's candles already built
        h = last_candles(t, 400, show=False)
        if h is not None:
            for m, c in zip(h["Minute"], h["Close"]):
                add_close(t, m, c)
            if len(h):
                last_px[t] = float(h["Close"].iloc[-1])

    def day_sides(token):
        """Filter 0: the sides today's SIGNAL_BAR closes allow. {1} (BUY) when the latest bar close is the highest of today so far, {2} (SELL) when it is the lowest, empty when it is neither or when
        there are fewer than 2 bars today (the first one is both). Only today's bars count. Everything is allowed when DAY_EXTREME is False."""
        if not DAY_EXTREME:
            return {1, 2}
        b = bars[token]
        if not b:
            return set()
        keys = sorted(b, reverse=True)
        day = datetime.fromtimestamp(keys[0] * BAR_S, ZoneInfo("America/New_York")).date()
        today = []
        for k in keys:                                             # newest first, until an earlier day begins
            if datetime.fromtimestamp(k * BAR_S, ZoneInfo("America/New_York")).date() != day:
                break
            today.append(b[k])
        if len(today) < 2:
            return set()
        return ({1} if today[0] >= max(today) else set()) | ({2} if today[0] <= min(today) else set())

    # ---- the filters: EXTREME against the basket (relative), EXTREME against the stock's own days (absolute) ------------------------
    def sides_of(strong, weak):
        """{1} (BUY) when `strong` holds, {2} (SELL) when `weak` holds. With DIRECTION_MATCH False, {1, 2} when either one holds. Empty when neither."""
        if DIRECTION_MATCH:
            return ({1} if strong else set()) | ({2} if weak else set())
        return {1, 2} if (strong or weak) else set()

    def ranked_sides(call, buy, sell):
        """Collects pct_open, pct_vwap (and iv, when USE_IV) via `call(series, ref)`, a no-basket-no-level relative()/absolute() wrapper. BUY needs every ref at least `buy[ref]`;
        SELL needs every ref below `sell[ref]`. Empty when one of them cannot be told, or is unknown."""
        pctiles = {}
        for ref in ("pct_open", "pct_vwap"):
            with exec_ctx:                                         # the call reads the candles table; a listener thread needs the terminal's query context for that
                result = call("pct", ref[len("pct_"):])
            if result[1] < 0:                                      # (the second item is -1 when it cannot be told)
                return set()
            pctiles[ref] = result.pctile
        if USE_IV:
            with exec_ctx:
                result = call("iv", None)
            if result[1] < 0:
                return set()
            pctiles["iv"] = result.pctile
        if any(p != p for p in pctiles.values()):
            return set()
        return sides_of(all(p >= buy[ref] for ref, p in pctiles.items()), all(p < sell[ref] for ref, p in pctiles.items()))

    def basket_avg_sides(symbol):
        """Filter 1: the basket's own AVERAGE % change from the open (across every member). BUY needs it at least BASKAVG_LONG; SELL needs it at or below BASKAVG_SHORT.
        A basket-wide momentum gate, not a per-stock ranking."""
        members = BASKETS[basket_of[symbol]]
        with exec_ctx:                                             # the call reads the candles table; a listener thread needs the terminal's query context for that
            result = relative("pct", LEVEL, symbol, members, ref="open")
        if result[1] < 0:                                          # (the second item is -1 when it cannot be told)
            return set()
        avg = float(np.mean(result[0]))                            # result[0]: every basket member's own % change from the open, right now
        return sides_of(avg >= BASKAVG_LONG, avg <= BASKAVG_SHORT)

    def relative_sides(symbol):
        """Filter 2, relative(): the ranking among the OTHER symbols of ITS basket, for pct_open, pct_vwap and iv (if USE_IV), each against its own REL_BUY / REL_SELL threshold."""
        members = BASKETS[basket_of[symbol]]
        return ranked_sides(lambda series, ref: relative(series, LEVEL, symbol, members, **({"ref": ref} if ref else {})), REL_BUY, REL_SELL)

    def absolute_sides(symbol):
        """Filter 3, absolute(): the ranking among the same minute of its previous ABS_DAYS trading days, for pct_open, pct_vwap and iv (if USE_IV), each against its own
        ABS_BUY / ABS_SELL threshold."""
        return ranked_sides(lambda series, ref: absolute(series, LEVEL, symbol, ABS_DAYS, **({"ref": ref} if ref else {})), ABS_BUY, ABS_SELL)

    def rvol_ok(symbol):
        """Filter 4: today's cumulative volume so far must be at least RVOL_MIN_MULT times the AVERAGE of the same point in the session over the previous ABS_DAYS days.
        Not a ranking: True/False only (no side), so it never decides BUY vs SELL, only whether there is enough volume behind the move to trade it at all."""
        with exec_ctx:                                             # the call reads the candles table; a listener thread needs the terminal's query context for that
            result = absolute("volume", LEVEL, symbol, ABS_DAYS)
        if result[1] < 0:                                          # (the second item is -1 when it cannot be told)
            return False
        avg = float(np.mean(result[0][np.isfinite(result[0])]))
        return avg > 0 and result.now >= RVOL_MIN_MULT * avg

    def turnover_ok(symbol):
        """Filter 5: today's cumulative traded VALUE (price x volume, dollars) so far must be at least TURNOVER_MIN. A flat floor, not a ranking: `now` is set regardless of
        whether absolute() could rank it against earlier days, so this works even on a stock with no (or too few) saved days."""
        with exec_ctx:                                             # the call reads the candles table; a listener thread needs the terminal's query context for that
            result = absolute("turnover", LEVEL, symbol, max(ABS_DAYS, 1))
        return result.now >= TURNOVER_MIN

    # ---- the orders (mocked when DRY_RUN) ------------------------------------------------------------------------------------------------------------------
    def in_window():
        now = datetime.now(ZoneInfo("America/New_York")).time()
        return WINDOW[0] <= now <= WINDOW[1] and now < EXIT_AT         # no entry once the time exit has come, whatever WINDOW says

    def past_exit():
        return datetime.now(ZoneInfo("America/New_York")).time() >= EXIT_AT

    def limit_order(token, side, qty, price):
        return {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty), "PRICE": int(price)}

    def send_place(pf, token, side, qty, price):
        """The one subscribe that starts a LimitOrder plugin instance. A Future with the reply. Only called when DRY_RUN is False."""
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "subscribe", limit_order(token, side, qty, price), user=USER, client=STRATEGY)

    def send_modify(pf, qty, price):
        """Re-price the resting order in place ("apply"). qty is always the ORIGINAL target. Only called when DRY_RUN is False."""
        svc = current().get("nats") or NO_SERVICE
        return svc.send(pf, "apply", {"QTY": int(qty), "PRICE": int(price), "MAX_TRIES": ENGINE["MAX_TRIES"]}, user=USER, client=STRATEGY)

    def send_cancel(pf):
        """Cancel a resting order (pause). Only called when DRY_RUN is False, once CHASE_TRIES is used up."""
        svc = current().get("nats") or NO_SERVICE
        return svc.pause(pf, user=USER, client=STRATEGY)

    def best_price(token, order_side):
        b, a = best.get(token, (0, 0))
        return a if order_side == 1 else b

    def spread_ok(token, order_side):
        """True once the live spread is tight enough to fire THIS side of an order: best ask vs ltp for a BUY leg, ltp vs best bid for a SELL leg (today's divisor applied).
        DRY_RUN = False only."""
        ref = best_price(token, order_side)
        ltp = last_tick.get(token, 0)
        div = divisor_of(token)
        if ref <= 0 or ltp <= 0 or not div:
            return False
        return abs(ref - ltp) / float(div) <= SPREAD_MAX

    live = set()                                                   # portfolios this script holds in the engine: open positions, and closed ones waiting for their unsubscribe (always empty in DRY_RUN)
    pf_token = {}                                                  # pf -> the token it trades: release() needs both, and the chase entry is gone by then
    pf_side = {}                                                   # pf -> the side that OPENS exposure on it (1 BUY, 2 SELL). on_trade nets every fill against it, so a
                                                                   # closing fill (a console "Square off all", or the LimitOrder plugin's own SquareUpEvent order) SUBTRACTS.

    def pf_state(pf):
        """The portfolio as the NATS bridge last confirmed it: PfState with .squared / .paused / .by ("operator" for the console), or None if nothing is known yet.
        Used to defer to the operator -- a console Pause all / Square off all must not be undone or doubled up by this script."""
        try:
            return current().get("nats").states.get(USER, pf)
        except Exception:
            return None
    at_limit_said = []                                             # the "at the limit" message is printed once until a slot frees

    timers = set()                                                 # the release timers that have not fired yet, so stop() can cancel them

    def later(fn, *args):
        """Run fn(*args) UNSUB_AFTER_S from now, on a timer THIS script can cancel. A stopped or re-pasted script must not leave release
        timers behind: they wake up a minute later and send (an unsubscribe, a cancel) on portfolios it no longer owns."""
        delay = UNSUB_AFTER_S if UNSUB_AFTER_S is not None else 60.0

        def fire():
            timers.discard(timer)
            if current() is not my_app or my_app.get(STRATEGY) is not my_run:   # replaced (pasted again), stopped, or a whole new session: this timer's
                return                                             # portfolios are not ours to touch any more, and sending now would surprise whoever owns them
            fn(*args)

        timer = threading.Timer(delay, fire)
        timer.daemon = True
        timers.add(timer)
        timer.start()
        return timer

    def release_entry(pf, token, qty, attempt=1):
        """The ENTRY portfolio, UNSUB_AFTER_S after its ack -- the same discipline release_exit() uses for the exit's. An unsubscribe destroys the plugin
        instance and any order still working with it, so this only lets go once the entry has actually filled; while the fills are short it waits again (up
        to EXIT_SETTLE_TRIES waits in all), and after that it cancels whatever is still resting and keeps only what really filled. Letting the entry PF go
        is what frees its MAX_PORTFOLIOS slot: the position is then held with no plugin of its own, and its exit is a NEW portfolio either way."""
        got = filled.get(pf, 0)
        pos = position.get(token)
        if pos is None or pos.get("pf") != pf:                     # the position is already gone (its exit filled, or the entry failed): just let the slot go
            chase.pop(pf, None)
            release(pf, token)
            return
        if got >= qty:                                             # filled in full: the position is open and this portfolio has nothing left to do
            chase.pop(pf, None)
            release(pf, token)
            return
        if attempt < EXIT_SETTLE_TRIES:
            print(f"{symbol_of[token]}: entry PF {pf} has filled {got} of {qty}; waiting before its unsubscribe ({attempt} of {EXIT_SETTLE_TRIES})")
            later(release_entry, pf, token, qty, attempt + 1)
            return
        chase.pop(pf, None)
        send_cancel(pf)                                            # whatever is still resting goes, then the slot
        release(pf, token)
        if got <= 0:                                               # nothing filled at all: there is no position to exit later
            position.pop(token, None)
            entered.discard(token)
            last_fail[token] = time.time()
            maybe_untrack(token)
            print(f"{symbol_of[token]}: entry PF {pf} never filled after {EXIT_SETTLE_TRIES} waits; cancelled, nothing is open")
        else:
            pos["qty"] = got                                       # a part fill IS the position: the exit closes exactly this
            print(f"{symbol_of[token]}: entry PF {pf} filled {got} of {qty} after {EXIT_SETTLE_TRIES} waits; the rest is cancelled, {got} is open")

    def release_exit(pf, token, qty, attempt=1):
        """The exit portfolio, UNSUB_AFTER_S after its ack. An unsubscribe destroys the plugin instance and any order still working with it, so this only lets go once
        the exit has actually filled. While the fills are short it waits again (up to EXIT_SETTLE_TRIES waits in all); if they never come it cancels what is left,
        gives the slot back, and puts the position back to "open" with the amount still uncovered, so the next signal or tick exit sends a fresh exit. Before this, a
        forced exit that never filled was unsubscribed anyway and the entry's shares were left open with nothing watching them until the time exit."""
        got = filled.get(pf, 0)
        if qty <= 0 or got >= qty:                                 # done: the position really is closed
            position.pop(token, None)
            maybe_untrack(token)
            if UNSUB_AFTER_S is None:
                live.discard(pf)                                   # the owner asked for the slot to be held until the stop
            else:
                release(pf, token)
            return
        if attempt < EXIT_SETTLE_TRIES:
            print(f"{symbol_of[token]}: exit PF {pf} has filled {got} of {qty}; waiting before its unsubscribe ({attempt} of {EXIT_SETTLE_TRIES})")
            later(release_exit, pf, token, qty, attempt + 1)
            return
        chase.pop(pf, None)
        send_cancel(pf)                                            # whatever is still resting goes, then the slot
        if UNSUB_AFTER_S is None:
            live.discard(pf)
        else:
            release(pf, token)
        left = qty - got
        pos = position.get(token)
        if pos is not None:
            pos["qty"], pos["state"] = left, "open"                # STILL OPEN: armed again on the next signal or tick exit
            pos["closed"] = pos.get("closed", 0) + got             # so the next exit asks for what is left, not for the whole entry again
            pos.pop("exit_pf", None)
            pos.pop("exit_qty", None)
            print(f"{symbol_of[token]}: exit PF {pf} filled only {got} of {qty} after {EXIT_SETTLE_TRIES} waits; {left} is STILL OPEN and will be exited again")
        else:
            print(f"{STRATEGY}: exit PF {pf} filled {got} of {qty} and the position is already gone; {left} may still be open -- check the book")

    def release(pf, token):
        """Unsubscribe a portfolio whose position is closed, so the engine frees its slot. In DRY_RUN there is nothing real to unsubscribe: just print it."""
        if DRY_RUN:
            print(f"{symbol_of[token]}: (dry run) PF {pf} would be unsubscribed now")
            return
        try:
            svc = current().get("nats") or NO_SERVICE
            fut = svc.unsubscribe(pf, token, user=USER, client=STRATEGY)
            fut.add_done_callback(lambda f: (live.discard(pf), at_limit_said.clear()))
            return fut
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); it keeps its slot until the stop")

    tick_state = []                                                # [the table of open tokens, the tick listener] once the tick exits are on

    def divisor_of(token):
        """The contract's own divisor from the master (100 for NSE futures and US stocks), else the market's default."""
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    def exit_reason(pos, move):
        """Why `move` (the % in the position's favour) should exit now, or None. TRAIL_TRIGGER_PCT off: plain TARGET_PCT / STOP_PCT. On: once `move` reaches TRAIL_TRIGGER_PCT the
        position's own "trailing" flag turns on (sticky) and its lock starts at PROFIT_LOCK_PCT instead of -STOP_PCT, for the rest of its life. TRAIL_STEP_PCT set: from then on, for every
        TRAIL_STEP_PCT set, the lock then continuously follows the move, held at move - TRAIL_STEP_PCT (pos["lock"] only ever goes up, never down)."""
        if TRAIL_TRIGGER_PCT is not None and move >= TRAIL_TRIGGER_PCT:
            if not pos["trailing"]:
                pos["trailing"] = True
                pos["lock"] = PROFIT_LOCK_PCT
            if TRAIL_STEP_PCT is not None:
                pos["lock"] = max(pos["lock"], move - TRAIL_STEP_PCT)
        if TARGET_PCT is not None and move >= TARGET_PCT:
            return f"target {move:+.2f}%"
        if pos["trailing"]:
            if move <= pos["lock"]:
                return f"profit-lock {move:+.2f}% (lock {pos['lock']:+.2f}%)"
        elif STOP_PCT is not None and move <= -STOP_PCT:
            return f"stop-loss {move:+.2f}%"
        return None

    def tick_exit(token, pos, px):
        """Target / stop-loss (or trailing profit-lock) of an open position on the price `px` (the same rule as on the candle close). Runs on the real live feed even in DRY_RUN."""
        move = 100.0 * (1 if pos["side"] == 1 else -1) * (px / pos["entry"] - 1.0)                 # % in the position's favour (negative = against it)
        why = exit_reason(pos, move)
        if why is not None:
            last_px[token] = px
            why = f"{why} (tick)"
            leave(token, why) if DRY_RUN else arm_exit(token, why)

    def chase_check(pf):
        """DRY_RUN = False only. One check of a resting order, at most one re-price ("apply") every CHASE_EVERY_S: re-price it if the spread is still ok AND the price moved since the
        last one sent; cancel (and, for an entry, unsubscribe) once CHASE_TRIES is used up. An EXIT is chased for real: it is a fresh `subscribe` on its own portfolio, so
        that plugin instance is in its ENTRY state and onParamsUpdate MODIFYs its order exactly like an entry's. (Only a `squareup` order cannot be modified, and these
        scripts never send one.) A FORCED exit does not wait for the spread -- it was forced because the spread never tightened."""
        c = chase.get(pf)
        if c is None:
            return
        if time.time() - c["last"] < CHASE_EVERY_S:
            return                                                  # on_tick calls this on EVERY tick of the token, so without this gate all CHASE_TRIES re-prices
                                                                    # could be spent inside a fraction of a second on a fast-moving stock
        st = pf_state(pf)
        if st is not None and (st.paused or st.squared):            # the LimitOrder plugin's PauseUnPauseEvent(False) is a NO-OP ("staying paused until params are
            chase.pop(pf, None)                                     # sent again"), so an "apply" from the chase would UN-PAUSE it and re-arm the entry the
            print(f"{STRATEGY}: PF {pf} {'squared up' if st.squared else 'paused'} by {st.by}; chase stopped")
            maybe_untrack(c["token"])                               # operator just cancelled. Stop chasing instead.
            return
        if filled.get(pf, 0) >= c["qty"]:
            chase.pop(pf, None)                                     # fully filled: nothing left to re-price or cancel
            maybe_untrack(c["token"])
            return
        if c["tries"] >= CHASE_TRIES:
            chase.pop(pf, None)
            send_cancel(pf)
            got = filled.get(pf, 0)
            print(f"{symbol_of[c['token']]}: {c['kind']} chase used up {CHASE_TRIES} tries, PF {pf} cancelled (filled {got} of {c['qty']})")
            if c["kind"] == "entry":
                if got > 0:                                        # partially filled before the cancel: keep tracking it as an open position of that size, don't orphan it
                    pos = position.get(c["token"])
                    if pos is not None:
                        pos["qty"] = got
                        pos["state"] = "open"
                else:
                    release(pf, c["token"])
                    entered.discard(c["token"])
                    last_fail[c["token"]] = time.time()
                    position.pop(c["token"], None)
                    maybe_untrack(c["token"])
            return
        if not spread_ok(c["token"], c["side"]) and not c["forced"]:
            return                                                # spread went bad again: wait, this check doesn't count as a try. A forced exit is exempt: its
                                                                  # spread is bad by definition, so waiting for it would stall the chase of the one order that
                                                                  # most needs to be re-priced -- a stop-loss already past its level
        if not spread_ok(c["token"], c["side"]) and c["tries"] == 0 and c["kind"] == "exit":
            print(f"{symbol_of[c['token']]}: chasing the forced exit on PF {pf} with the spread still wide")
        price = best_price(c["token"], c["side"])
        if price == c["price"]:
            return                                                # unchanged: wait, doesn't count as a try either
        send_modify(pf, c["qty"], price)
        c["price"] = price
        c["tries"] += 1
        c["last"] = time.time()

    def maybe_untrack(token):
        """Stop following a token's ticks once nothing still needs them: no pending entry/exit, no open position, no live chase."""
        if token in pending_entry or token in pending_exit or token in position:
            return
        if any(c["token"] == token for c in chase.values()):
            return
        tick_track(token, False)

    def fire_entry(token):
        """DRY_RUN = False only. The signal's spread finally tightened (or was already tight): send the real entry now."""
        side = pending_entry.pop(token, {}).get("side")
        if side is None:
            return
        if len(live) >= MAX_PORTFOLIOS:
            if not at_limit_said:
                at_limit_said.append(True)
                print(f"{STRATEGY}: {len(live)} portfolios held (MAX_PORTFOLIOS {MAX_PORTFOLIOS}); no new entry until an exit has been unsubscribed")
            maybe_untrack(token)
            return
        if next_slot[token] >= 100:
            print(f"{symbol_of[token]}: all 100 portfolios of the day are used, no trade")
            maybe_untrack(token)
            return
        qty = QTY if ENTRY_VALUE is None else int(ENTRY_VALUE / last_px[token])         # by value: whole units for ENTRY_VALUE at the last close
        if qty < 1:
            print(f"{symbol_of[token]}: ENTRY_VALUE {ENTRY_VALUE:g} buys less than one unit at {last_px[token]:g}, no trade")
            maybe_untrack(token)
            return
        a = pf_assign(STRATEGY, token, token, name=symbol_of[token], slot=next_slot[token])       # the BOOK gives a NEW portfolio number (None while OFF or unticked)
        if not a:
            maybe_untrack(token)
            return
        next_slot[token] += 1
        pf = a["pf"]
        price = best_price(token, side)
        live.add(pf)
        pf_side[pf] = side
        pf_token[pf] = token
        entered.add(token)
        position[token] = {"side": side, "entry": last_px[token], "qty": qty, "pf": pf, "state": "entering", "trailing": False, "lock": None}
        chase[pf] = {"token": token, "side": side, "qty": qty, "price": price, "tries": 0, "kind": "entry",
                     "last": time.time(), "forced": False}      # `last`: CHASE_EVERY_S is measured from the last re-price, not from every tick
        print(f"{symbol_of[token]}: {'BUY' if side == 1 else 'SELL'} {qty} unit(s) at {price} (LimitOrder) on PF {pf}")
        send_place(pf, token, side, qty, price).add_done_callback(lambda f: settled(token, f))

    def arm_entry(token, side):
        if token in pending_entry or token in position:
            return
        pending_entry[token] = {"side": side, "deadline": time.time() + SPREAD_WAIT_S}
        tick_track(token, True)

    def fire_exit(token, qty, forced=False):
        """DRY_RUN = False only. The exit's spread tightened, or it timed out and must fire anyway: open a NEW portfolio (opposite side), never the original entry's squareup."""
        pos = position.get(token)
        if pos is None:
            return
        closing_side = 2 if pos["side"] == 1 else 1
        price = best_price(token, closing_side)
        if price <= 0:
            pending_exit[token] = {"why": "no quote yet", "qty": qty, "deadline": time.time() + SPREAD_WAIT_S}      # can't even force it without a quote: try again shortly
            return
        a = pf_assign(STRATEGY, token, token, name=symbol_of[token], slot=next_slot[token])
        if not a:
            pending_exit[token] = {"why": "no portfolio yet", "qty": qty, "deadline": time.time() + SPREAD_WAIT_S}
            return
        next_slot[token] += 1
        pf = a["pf"]
        live.add(pf)
        pf_side[pf] = closing_side
        pf_token[pf] = token
        pos["state"] = "exiting"
        chase[pf] = {"token": token, "side": closing_side, "qty": qty, "price": price, "tries": 0, "kind": "exit",
                     "last": time.time(), "forced": bool(forced)}   # a forced exit chases even while the spread is bad: that is why it was forced
        print(f"{symbol_of[token]}: closing {qty} on NEW PF {pf} at {price}{' (forced, spread never tightened)' if forced else ''}")
        send_place(pf, token, closing_side, qty, price).add_done_callback(lambda f: settled_exit(token, pf, f, qty))

    def arm_exit(token, why):
        if token in pending_exit:
            return
        pos = position.get(token)
        if pos is None or pos["state"] != "open":
            return
        st = pf_state(pos["pf"])
        if st is not None and st.squared:                           # the operator closed this portfolio from the console, so the engine has already closed those
            print(f"{symbol_of[token]}: {why}, but PF {pos['pf']} was squared up by {st.by}; "    # shares: an exit of ours would open a brand-new opposite
                  f"dropping it, no exit sent")                     # position against a book that is already flat
            position.pop(token, None)
            maybe_untrack(token)
            return
        if st is not None and st.paused:                            # PAUSED is NOT squared up: the pause cancels whatever is still RESTING on the entry portfolio
            print(f"{symbol_of[token]}: {why}: PF {pos['pf']} is paused by {st.by}, but its fills are still open; "     # and leaves the fills alone. The exit is a
                  f"the exit goes out on a new portfolio")          # NEW portfolio either way, so the entry's pause does not stand in its way -- dropping the
                                                                    # position here left the shares on the book with nothing watching them (Pause all, then Square up all)
        qty_open = filled.get(pos["pf"], 0) - pos.get("closed", 0)      # the entry's own fills, less whatever an earlier exit of this position already closed
        if qty_open <= 0:
            print(f"{symbol_of[token]}: {why}, but PF {pos['pf']} shows no confirmed fill yet; nothing to close")
            position.pop(token, None)
            maybe_untrack(token)
            return
        pending_exit[token] = {"why": why, "qty": qty_open, "deadline": time.time() + SPREAD_WAIT_S}
        print(f"{symbol_of[token]}: {why}, waiting up to {SPREAD_WAIT_S}s for the spread before closing {qty_open}")

    def on_trade(update, is_replay):
        """orders_trade: token, buy_sell, fill_quantity, fill_price, response_order_number, PF, activity_time. Its PF is wire-level (USER * PF_PER_USER + the book's pf,
        e.g. 31002 for user 3's book pf 1002) -- converted back to the book's own pf before matching, since `live`/`chase`/`filled` are all keyed by the book's pf everywhere
        else. Only this strategy's own live pfs are kept. DRY_RUN: always empty, harmless."""
        ch = update.added(["PF", "buy_sell", "fill_quantity"])
        if ch is None:
            return
        for wire_pf, bs, qty in zip(ch["PF"], ch["buy_sell"], ch["fill_quantity"]):
            pf = int(wire_pf) - USER * PF_PER_USER
            if pf in live:
                q = int(qty)
                opens = pf_side.get(pf)                             # fills are NETTED, not summed: a fill on the opening side adds, one on the other side
                filled[pf] = filled.get(pf, 0) + (q if opens is None or int(bs) == opens else -q)   # (a squareup) takes away, so `filled` is the real live size
                c = chase.get(pf)                                   # the fills say this order is done, so stop chasing it HERE, entry or exit alike: chase_check
                if c is not None and filled[pf] >= c["qty"] > 0:    # makes the same check, but only when the next tick of that token reaches it -- and until then
                    chase.pop(pf, None)                             # release_remaining() would cancel (pause) a portfolio whose order is already complete and idle
                for tok, pos in list(position.items()):             # an exit that has now filled in full closes its position AT ONCE, rather than waiting out
                    if pos.get("exit_pf") == pf and filled[pf] >= pos.get("exit_qty", 0) > 0:       # UNSUB_AFTER_S: the portfolio still goes at the timer, but the
                        position.pop(tok, None)                     # stock is free to be entered again as soon as it is really flat
                        maybe_untrack(tok)

    def start_trade_listener():
        """watch() checks app.tables/app.ns, which orders_trade may never be registered in even once it exists as a bare console
        global (the same gap tick_start() already works around for FEED_TABLE via globals().get(...)) -- so this reads it the same
        direct way instead of going through watch(). DRY_RUN never calls this."""
        from deephaven.table_listener import listen
        table = globals().get("orders_trade")
        if table is None:
            return None
        old = current().shared.setdefault("trade_handles", {}).pop(STRATEGY, None)
        if old is not None:
            old.stop()
        handle = listen(table, on_trade, do_replay=False)
        current().shared["trade_handles"][STRATEGY] = handle
        return handle

    def on_tick(update, is_replay):
        """Every price tick of a token being followed (an open/mock position, a pending entry, or a chasing order; the engine filters the feed, other ticks never reach Python).
        fo_market_data is a last_by("PF") table: a token's first tick arrives as an added row, every one after that as a modified row (same row, updated in place)."""
        for ch in (update.added(["token", "ltp", "b0p", "a0p"]), update.modified(["token", "ltp", "b0p", "a0p"])):
            if ch is None:
                continue
            for tok, ltp, b, a in zip(ch["token"], ch["ltp"], ch["b0p"], ch["a0p"]):
                tok = int(tok)
                if ltp > 0:
                    last_tick[tok] = float(ltp)
                if b > 0 and a > 0:
                    best[tok] = (float(b), float(a))
                pe = pending_entry.get(tok)
                if pe is not None:
                    if spread_ok(tok, pe["side"]):
                        fire_entry(tok)
                    elif time.time() >= pe["deadline"]:
                        pending_entry.pop(tok, None)
                        count("entry spread never tightened")
                        maybe_untrack(tok)
                pos = position.get(tok)
                if pos is not None and pos["state"] == "open" and ltp > 0:
                    div = divisor_of(tok)
                    if div:
                        tick_exit(tok, pos, float(ltp) / float(div))
                px = pending_exit.get(tok)
                if px is not None:
                    closing_side = 2 if pos["side"] == 1 else 1 if pos is not None else None
                    if closing_side is not None and spread_ok(tok, closing_side):
                        pending_exit.pop(tok, None)
                        fire_exit(tok, px["qty"])
                    elif time.time() >= px["deadline"]:
                        pending_exit.pop(tok, None)
                        fire_exit(tok, px["qty"], forced=True)
        for pf in list(chase):
            chase_check(pf)

    tick_jobs = queue.Queue()                                      # (token, add?) jobs for the one worker thread: Deephaven refuses an input-table edit made from inside a listener or a callback

    def tick_worker():
        """Adds / removes the tokens of open positions, one at a time and in order, outside any listener."""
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

    def tick_track(token, on):
        """Add / remove a token to the set whose ticks are followed (a position opened / closed). Only queued here: it is done by the worker.
        This still runs in DRY_RUN: the whole point is to watch the real feed drive a mock position's exit."""
        if tick_state:
            tick_jobs.put((int(token), bool(on)))

    def tick_start():
        """Ticks are needed in both modes: DRY_RUN watches the real feed to drive mock exits; real mode additionally needs them for the spread gate / chase."""
        try:
            feed = globals().get(FEED_TABLE)
            if feed is None:
                raise RuntimeError(f"no table {FEED_TABLE!r} in this session")
            from deephaven import dtypes, input_table
            from deephaven.table_listener import listen
            keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
            ticks = feed.where_in(keys, "token").where("ltp > 0").view(["token", "ltp", "b0p", "a0p"])    # only the followed tokens' ticks come through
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
            print(f"{STRATEGY}: {'tick exits, ' if TICK_EXITS else ''}live on {FEED_TABLE} (candle close is the backup)"
                  f"{' -- DRY RUN: nothing is ever sent' if DRY_RUN else ' (spread gate / chase)'}")
        except Exception as e:
            tick_state.clear()
            print(f"{STRATEGY}: live ticks not available ({e}); only the candle-close checks will run")

    def settled(token, future):
        """The entry's own pf answered (called from the NATS thread). Never called in DRY_RUN: enter() settles a mock position immediately instead."""
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        pos = position.get(token)
        if ok and pos is not None:
            pos["state"] = "open"
            later(release_entry, pos["pf"], token, pos["qty"], 1)     # checks the fills before it lets the entry portfolio go
        else:
            if pos is not None:
                live.discard(pos["pf"])
                chase.pop(pos["pf"], None)
            position.pop(token, None)
            maybe_untrack(token)
            last_fail[token] = time.time()
            entered.discard(token)                                 # nothing was opened: this stock may still be entered
            print(f"{symbol_of[token]}: entry FAILED ({why}); nothing is open")

    def settled_exit(token, pf, future, qty=0):
        """The exit's own pf answered (called from the NATS thread). Never called in DRY_RUN."""
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        if ok:
            pos = position.get(token)
            if pos is not None:                                    # an ack only says the order is WORKING. The position is NOT dropped here any more: it stays in
                pos["state"] = "exiting"                           # "exiting" until the fills are in, so an exit that half-fills or never fills cannot be forgotten
                pos["exit_pf"], pos["exit_qty"] = pf, qty          # while the entry portfolio still holds the shares
            later(release_exit, pf, token, qty, 1)              # checks the fills before it lets the portfolio go
        else:
            live.discard(pf)
            chase.pop(pf, None)
            pos = position.get(token)
            if pos is not None:
                pos["state"] = "open"
            print(f"{symbol_of[token]}: exit FAILED ({why}); still open, will retry on the next signal")

    def enter(token, side):
        """DRY_RUN only: print the entry and open a mock position straight away -- there is no book, no limit and no real pf to wait on. (Real mode goes through
        arm_entry()/fire_entry() instead, with the spread gate and chase.)"""
        qty = QTY if ENTRY_VALUE is None else int(ENTRY_VALUE / last_px[token])         # by value: whole units for ENTRY_VALUE at the last close
        if qty < 1:
            print(f"{symbol_of[token]}: ENTRY_VALUE {ENTRY_VALUE:g} buys less than one unit at {last_px[token]:g}, no trade")
            return False
        dry_pf_counter[0] += 1
        pf = f"DRY-{dry_pf_counter[0]}"
        entered.add(token)
        position[token] = {"side": side, "entry": last_px[token], "qty": qty, "pf": pf, "state": "open", "trailing": False, "lock": None}
        tick_track(token, True)
        print(f"{symbol_of[token]}: (dry run) {'BUY' if side == 1 else 'SELL'} {qty} unit(s) at {last_px[token]:g} -- would be PF {pf}, nothing sent")
        return True

    def leave(token, why):
        """DRY_RUN only: print the exit and close the mock position straight away. (Real mode goes through arm_exit()/fire_exit() instead.)"""
        pos = position.get(token)
        if pos is None or pos["state"] != "open":
            return
        print(f"{symbol_of[token]}: (dry run) {why}, would close at {last_px[token]:g} -- PF {pos['pf']}, nothing sent")
        position.pop(token, None)
        tick_track(token, False)

    def step(token, entry_ok=True, ends_bar=True):
        """One new 1-minute close of a traded stock: manage its position, or look for an entry (only when `entry_ok`: with ACT_ON_BAR_END that is the candle that ends a bar).
        `ends_bar` says if this candle completes a bar, so the newest bar counts for the TODAY filter."""
        px = last_px[token]
        pos = position.get(token)
        if pos is not None:
            if pos["state"] == "open":
                move = 100.0 * (1 if pos["side"] == 1 else -1) * (px / pos["entry"] - 1.0)         # % in the position's favour (negative = against it)
                why = exit_reason(pos, move)
                if why is not None:
                    leave(token, why) if DRY_RUN else arm_exit(token, why)
            return
        if token in pending_entry or not entry_ok or (ONE_ENTRY_PER_STOCK and token in entered):
            return
        keys = sorted(bars[token])
        bar = keys[-1] if ends_bar else (keys[-2] if len(keys) > 1 else None)       # the bar this look is at
        if last_cross.get(token) == bar or not in_window() or (not DRY_RUN and (not algo_sending(STRATEGY) or not pf_allowed(STRATEGY, token))):
            return
        if time.time() - last_fail.get(token, 0.0) < FAIL_COOLDOWN_S:
            return
        first = retry.pop(token, None)
        if first is None:
            count("looked at")
        try:
            today = day_sides(token)                               # 0. today's bar closes: the latest is the day's highest (buy) or lowest (sell)
            if not today:
                count("not the high/low of the day")
                return
            sides = today & basket_avg_sides(symbol_of[token])     # 1. basket avg: the basket's own average % move from the open
            if not sides:
                count("refused by basket avg")
                return
            sides &= relative_sides(symbol_of[token])              # 2. relative: extreme in its basket (and on which side)
            if not sides:
                count("refused by basket")
                return
            if ABS_DAYS > 0:
                sides &= absolute_sides(symbol_of[token])          # 3. absolute: extreme against its own days, on the same side
            if len(sides) != 1:
                count("refused by own days" if ABS_DAYS > 0 and not sides else "no single side agreed")
                return
            if RVOL_MIN_MULT is not None and ABS_DAYS > 0 and not rvol_ok(symbol_of[token]):      # 4. rvol: enough volume behind the move (not directional)
                count("refused by rvol")
                return
            if TURNOVER_MIN is not None and not turnover_ok(symbol_of[token]):                    # 5. turnover: a flat dollar floor on today's traded value (not directional)
                count("refused by turnover")
                return
            side = next(iter(sides))
        except Exception as e:
            ranking_failed(token, first, e)
            return
        last_cross[token] = bar
        if DRY_RUN:
            if enter(token, side):
                count("entered")
        else:
            arm_entry(token, side)
            count("armed")

    stopping = []                                                  # set once the time exit has started the stop

    def time_stop():
        """The time exit: what stop() does by hand. In DRY_RUN there is nothing real to square up or unsubscribe -- this just prints the mock positions and stops the listeners."""
        print(f"{STRATEGY}: time exit {EXIT_AT:%H:%M}: {'(dry run) closing mock positions and stopping' if DRY_RUN else 'pausing, squaring up and unsubscribing every portfolio, then stopping'}")
        try:
            stop()
        except Exception as e:
            print(f"{STRATEGY}: the time exit could not stop the automation ({e}); run {STRATEGY}_stop() by hand")

    def on_candle(update, is_replay):
        """Every batch of newly closed 1-minute candles: keep the closes of the traded stocks and run the rules on each."""
        ch = update.added(["token", "Close", "Minute"])
        if ch is None:
            return
        due = list(retry.items())                                  # stocks whose ranking failed in an earlier batch: looked at again below, once this batch has been taken in
        for tok, close, minute in zip(ch["token"], ch["Close"], ch["Minute"]):
            tok = int(tok)
            if tok in bars and close > 0:
                add_close(tok, minute, close)
                last_px[tok] = float(close)
                ends_bar = (epoch_s(minute) + 60) % BAR_S == 0                              # this candle completes a bar of SIGNAL_BAR
                step(tok, not ACT_ON_BAR_END or ends_bar, ends_bar)
        for tok, t0 in due:
            if time.time() - t0 >= RETRY_RANKING_S:
                retry.pop(tok, None)                               # waited long enough: given up on this bar
            elif tok in retry:
                step(tok, True, True)
        if not DRY_RUN and trade_listener[0] is None:               # orders_trade was not there yet when this script started: keep trying every candle batch, not just once
            trade_listener[0] = start_trade_listener()
            if trade_listener[0] is not None:
                print(f"{STRATEGY}: orders_trade is up now -- real fill tracking is live")
        if past_exit() and not stopping:                           # the time exit: stop the whole automation, once (in its own thread: the stop waits for its commands)
            stopping.append(True)
            threading.Thread(target=time_stop, name=f"{STRATEGY}-time-exit", daemon=True).start()

    # ---- by hand ---------------------------------------------------------------------------------------------------------------------
    def exit_all():
        """Close every open position now (instantly in DRY_RUN; a normal spread-gated exit otherwise, not instant)."""
        for token in list(position):
            leave(token, "exit_all") if DRY_RUN else arm_exit(token, "exit_all")

    def pump_pending():
        """One pass of what the tick listener does for a pending EXIT: fire it as soon as the spread is good, force it once its deadline has passed, and
        re-price whatever is already chasing. close_out() calls this itself so that a close-out never waits on the next tick to arrive."""
        for tok, px in list(pending_exit.items()):
            pos = position.get(tok)
            closing_side = 2 if pos["side"] == 1 else 1 if pos is not None else None
            if closing_side is None:
                pending_exit.pop(tok, None)
                continue
            if spread_ok(tok, closing_side):
                pending_exit.pop(tok, None)
                fire_exit(tok, px["qty"])
            elif time.time() >= px["deadline"]:
                pending_exit.pop(tok, None)
                fire_exit(tok, px["qty"], forced=True)
        for pf in list(chase):
            chase_check(pf)

    def release_remaining():
        """At the stop: let go of every portfolio this script still holds. The release timers are cancelled around here and the stop no longer
        unsubscribes anything by itself, so nothing else would ever do it. A portfolio whose position is STILL OPEN is deliberately left alone --
        its order is the only thing working to close it, and an unsubscribe would destroy that order along with the plugin instance."""
        busy = {p["pf"] for p in position.values()} | {p["exit_pf"] for p in position.values() if p.get("exit_pf")}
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
            from concurrent.futures import wait as _wait                 # the unsubscribes are queued on the NATS lanes: wait for them HERE, because the
            _, pending = _wait(futures, timeout=15.0)                    # very next thing the stop does is switch sending OFF, which would refuse them
            if pending:
                print(f"{STRATEGY}: {len(pending)} of {len(futures)} unsubscribe(s) had not gone out after 15s; check the log and the console")
        if busy:
            print(f"{STRATEGY}: {len(busy)} portfolio(s) left subscribed because their position is still open: " + ", ".join(str(p) for p in sorted(busy)))

    def close_out(why):
        """Close every open position with THIS script's own exit -- a limit order on a new portfolio, spread-gated and then forced, exactly as a stop-loss or a
        target would -- and never the engine's squareup. Called by stop() (and so by the time exit) BEFORE the listeners go, because it is the candle and tick
        listeners that fire a pending exit and then chase it. Returns the names of whatever is still open when the wait runs out."""
        if not position:
            return []
        print(f"{STRATEGY}: {why}: closing {len(position)} position(s) with limit orders (waiting up to {CLOSE_WAIT_S:g}s for the fills)")
        for token in list(position):
            arm_exit(token, why)
        wait_spread = min(SPREAD_WAIT_S, CLOSE_WAIT_S / 2.0)        # the spread still gets its chance, but a close-out cannot spend the whole CLOSE_WAIT_S waiting for it
        for px in pending_exit.values():
            px["deadline"] = min(px["deadline"], time.time() + wait_spread)
        deadline = time.time() + CLOSE_WAIT_S
        while time.time() < deadline and (position or pending_exit) and current() is my_app and my_app.get(STRATEGY) is my_run:   # a close-out of a script
                                                                                                             # replaced must stop, not go on sending
            pump_pending()                                         # the same spread gate and chase the tick listener runs, driven from here: a close-out must not
            time.sleep(1.0)                                        # depend on a tick arriving (a quiet book at 15:55 would otherwise leave the position open)
        left = [symbol_of[t] for t in position]
        if left:
            print(f"{STRATEGY}: STILL OPEN after {CLOSE_WAIT_S:g}s: {', '.join(left)}. Nothing was squared up (this script only ever exits with limit orders): "
                  f"close them from the console, or run {STRATEGY}_exit_all() again")
        return left

    def status():
        print(f"{STRATEGY}: {'DRY RUN (no order is ever sent)' if DRY_RUN else ('sending ' + ('ON' if algo_sending(STRATEGY) else 'OFF'))}, "
              f"{len(position)} open position(s), baskets {', '.join(f'{n} ({len(m)})' for n, m in BASKETS.items())}")
        for token, p in position.items():
            filled_note = "" if DRY_RUN else f" filled {filled.get(p['pf'], 0)}"
            print(f"   {symbol_of[token]:8} {'LONG' if p['side'] == 1 else 'SHORT'} {p['qty']} unit(s) entry {p['entry']:g} now {last_px.get(token, float('nan')):g} "
                  f"PF {p['pf']}{filled_note} {p['state']}")
        if not DRY_RUN:
            print(f"   waiting on spread: {len(pending_entry)} entr{'y' if len(pending_entry) == 1 else 'ies'}, {len(pending_exit)} exit(s); chasing: {len(chase)} order(s)")
        print("   signals: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none yet"))

    tick_start()
    listener = watch("candles", on_candle, owner=STRATEGY)         # follows the table if candles are restarted; pasting again replaces this listener
    trade_listener = [None if DRY_RUN else start_trade_listener()]    # [handle], mutable so on_candle can retry it later if it was not there yet when this started

    def stop():
        if not DRY_RUN:
            close_out("stop")                                      # FIRST, with the listeners still running: the exits are limit orders and need the ticks to chase them
        for timer in list(timers):                                 # then the timers: they are superseded by the release below, and none may outlive this script
            timer.cancel()
        timers.clear()
        if not DRY_RUN:
            release_remaining()                                    # the stop unsubscribes its own portfolios: no timer is left to do it, and algo_stop below will not
        listener.stop()
        if trade_listener[0] is not None:
            trade_listener[0].stop()
        if tick_state:
            tick_state[1].stop()
            tick_jobs.put(None)
        if DRY_RUN:
            for token in list(position):
                leave(token, "stop (dry run)")
            print(f"{STRATEGY}: stopped (dry run: nothing was ever sent)")
        else:
            algo_stop(STRATEGY, unsubscribe=False)                     # NO squareup and no unsubscribe-all: every position was closed above with a limit
                                                                   # order, and each portfolio is unsubscribed UNSUB_AFTER_S after it is
                                                                   # done with, by its own release_entry / release_exit timer

    algo_on_close(STRATEGY, lambda: close_out("square up all"))     # the console's / the UI's square-up-all (and algo_stop) close with THIS exit, not with a squareup

    shared = globals()
    shared["directional_status"], shared["directional_exit_all"], shared["directional_stop"] = status, exit_all, stop
    if DRY_RUN:
        print(f"{STRATEGY}: DRY RUN -- signals and exits print only, no order is sent, sending stays OFF")
    else:
        nats_send(True, client=STRATEGY)                           # NOW it may send. Stop just this automation: nats_send(False, client=STRATEGY)


run_directional()
