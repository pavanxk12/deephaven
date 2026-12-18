# US / SPXW SPREAD ORDER TEST -- a by-hand tool for testing ORDER SHOOTING on a two-leg option spread. Paste in the US
# server's terminal after the services are up (init.py). It takes NO params.ini: everything is an argument, so one paste
# lets you fire as many different spreads as you like.
#
# This is the US twin of india/25_spread_order_test.py, and almost nothing about the ORDERS is the same -- which is the
# whole reason it exists as its own file. India fires CrossOrder and closes with `squareup`. The US engine runs the
# LimitOrder plugin, which means:
#
#   * every order carries a PRICE, in RAW feed units (the engine applies the contract's own Divisor itself -- 10000 for
#     US options, so a $1.25 option is sent as 12500);
#   * an order RESTS, so it has to be CHASED: re-priced in place with `apply` (never a new subscribe) when the market
#     moves away from it, up to CHASE_TRIES times, then cancelled with `pause` -- the plugin's only cancel path;
#   * there is NO squareup. A close is a BRAND-NEW portfolio on the opposite side, sized from CONFIRMED FILLS. (The
#     plugin's own squareup order cannot be modified, so it could not be chased even if we sent one.)
#   * so a leg needs FOUR portfolios over its life in the worst case, not one.
#
# WHAT IT IS FOR. 24 legs its spread in a particular order, and that sequencing is the part worth testing against the
# real engine before trusting it in a strategy:
#
#       leg 1   the BUY leg goes out ALONE.
#       leg 2   the SELL leg goes out ONLY once leg 1's fills are CONFIRMED by orders_trade -- never before.
#
# So there is never a moment when you are short an option without already holding the one that caps the loss. If leg 1
# never fills, nothing is sold and nothing is open. If leg 2 never fills, you hold a long option -- a small defined
# debit. Every step prints, so you can line it up against the engine's own log (infra/logs/<pf>_<time>.log).
#
# IT ALSO SETTLES THE ONE QUESTION 24 CANNOT SETTLE BY ITSELF, and the answer turned out not to be a constant. 24 sizes
# every exit from orders_trade's fill_quantity while sending QTY in LOTS, so whether the engine counts in lots or in
# exchange quantity (lots x lot size) decides every close. SPXW's lot size is 100, so being wrong is a 100x order.
#
#   MEASURED on 192.168.1.150 on 2026-12-08, off the hft.orders.trade topic. SAME TOOL, SAME qty=1, ADJACENT STRIKES:
#       token 11656, 1 lot ordered  ->  original_volume 100, fill_quantity 100     counting in QUANTITY
#       token 11655, 1 lot ordered  ->  original_volume   1, fill_quantity   1     counting in LOTS
#
#   So there is NO safe constant, and the master's lot size is not the answer either -- it is 100 for both tokens. Assuming
#   lots sent a close for 100 lots against a 1-lot position (it escaped only because the chase expired unfilled); assuming
#   quantity would send 1 // 100 = 0 and silently leave the position OPEN.
#
# SO THE UNIT IS MEASURED, PER PORTFOLIO, FROM THE ENGINE'S OWN ECHO: we ordered N lots, original_volume says what the
# exchange received, and the ratio is the quantity-per-lot factor that fill_quantity is also in. learn_unit() records it on
# each portfolio's first fill and prints what it found -- that print IS the test result, and it is the first thing to read
# after a fire. Every close is additionally CLAMPED to the lots ordered, so a wrong unit can never multiply an order.
#
# IT IS NOT A STRATEGY. No filters, no straddle series, no VT, no automatic exit, no time exit. It fires when you tell
# it to and sits there until you close it. One spread at a time.
#
# HOW TO USE IT
#
#   spread("SPXW", "PE", buy_off=-1, sell_off=+1)       a PUT CREDIT spread  (what 24 trades: sell the higher strike)
#   spread("SPXW", "PE", buy_off=+1, sell_off=-1)       a PUT DEBIT spread   (the other way round)
#   spread("SPXW", "CE", buy_off=+1, sell_off=+3)       a BULL CALL DEBIT spread
#   spread("SPXW", "CE", buy_off=+3, sell_off=+1)       a CALL CREDIT spread
#
#   Offsets are in STRIKE STEPS from the strike nearest the reference price: 0 is the money, +1 one strike up, -1 one
#   strike down. SPXW strikes are 5 points apart, so +1/-1 is a 10-point spread. Whether it comes out a credit or a
#   debit is worked out from the live prices and printed -- you do not declare it.
#
#   The name must match TckrSymb in the contract master: SPXW is the daily/weekly PM-settled root, SPX the monthly
#   AM-settled one. Check with expiries("SPXW", "OPT"). "PE"/"CE" is right for US too -- the master normalises
#   P/PUT/PE and C/CALL/CE to PE/CE for both markets.
#
#   Other arguments:  qty=1 (LOTS)   user=3   expiry=0 (0 = nearest)   price=None (None = the straddle's Synthetic if
#   it is running, else the index's last candle close)   dry=False (dry=True prices it all and sends NOTHING)
#
#   spread_status()      where it stands: each leg's portfolio, resting price, chase count and real filled quantity
#   spread_close()       close it: the SOLD leg is bought back FIRST, each on a NEW portfolio, spread-gated then forced
#   spread_stop()        close it, unsubscribe the portfolios, drop the listeners and switch sending off
#
# ALWAYS START WITH dry=True.
#
# WHAT IT LEAVES IN THE TERMINAL:  spread()  spread_status()  spread_close()  spread_stop()

def run_spxw_spread_order_test():
    import queue
    import threading
    import time
    from contextlib import nullcontext
    from datetime import datetime
    from zoneinfo import ZoneInfo

    import numpy as np

    from algo import current
    from algo.comms.nats_service import NO_SERVICE
    from algo.core.config import PF_PER_USER         # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf

    # ---- the only fixed settings. Everything else is an argument to spread(). -------------------------------------------
    STRATEGY = "spreadtest_us"
    ENGINE = {"strategyname": "LimitOrder", "SERVERCODE": 15046, "ACCOUNT": "PRO", "ALGOID": "1", "MAX_TRIES": 5}
    FEED_TABLE = "fo_market_data"
    SPREAD_MAX = 0.30                               # |best price - ltp| / divisor, in dollars, before a leg is sent
    SPREAD_WAIT_S = 30.0                            # how long a leg waits for that. Leg 1 is DROPPED after it; leg 2 is FORCED.
    CHASE_TRIES = 3                                 # how many times a resting order is re-priced before it is cancelled
    CHASE_EVERY_S = 2.0
    LEG_FILL_WAIT_S = 30.0                          # leg 1 has this long to fill; after that leg 2 is NOT sent and leg 1 is closed
    NY = ZoneInfo("America/New_York")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                   # taken here, in the terminal: the listener threads have none and they read tables
    except Exception:
        exec_ctx = nullcontext()

    state = {"pos": None, "user": None}             # one spread at a time
    filled = {}                                     # pf -> the REAL net filled quantity, from orders_trade, AS REPORTED (raw)
    ordered = {}                                    # pf -> the LOTS its order asked for: what the unit inference compares against
    pf_unit = {}                                    # pf -> the QUANTITY PER LOT the engine actually used on it, learned from
                                                    # original_volume on its first fill. See lots_filled.
    pf_side = {}                                    # pf -> the side that OPENS exposure on it (1 bought, 2 sold), so closing fills SUBTRACT
    pf_token = {}                                   # pf -> its token (an unsubscribe needs both)
    chase = {}                                      # pf -> {token, side, qty, price, tries, last, forced, kind}
    pending = {}                                    # "leg1" | "leg2" | "close" -> {deadline}: waiting for the spread gate
    live = set()                                    # portfolios this tool holds in the engine
    best = {}                                       # token -> (bid, ask), raw
    last_tick = {}                                  # token -> latest ltp, raw
    last_px = {}                                    # token -> latest price in DOLLARS (ltp / divisor)
    listeners = {"trade": None}
    tick_state = []                                 # [the input table of followed tokens, the tick listener]
    started = set()
    def svc():
        return current().get("nats") or NO_SERVICE

    def divisor_of(token):
        """The contract's own divisor from the master (10000 for US options), else the market's default. Prices on the wire and in
        orders_trade are both raw, so everything shown in dollars goes through this."""
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    _lots = {}
    _lot_src = [""]

    def lot_of(token):
        """The contract's LOT SIZE (the multiplier) from the master's `lot` column, i.e. the contract file's LotSize. 0 when it is not
        known. SPXW is 100. Needed for TWO things: to turn point figures into cash, and to convert orders_trade's RAW QUANTITY back
        into lots -- see lots_filled. Never hardcoded: it is read per token, because it is a property of the contract."""
        token = int(token)
        if not _lots:
            try:
                opt = current().master.opt                  # app.master IS the MasterData (app.py: self["master"].data)
                _lots.update(zip(opt["Token"].astype("int64").tolist(),
                                 [int(x) if x == x and x >= 1 else 0 for x in opt["lot"].tolist()]))
                known = sum(1 for v in _lots.values() if v > 0)
                _lot_src[0] = f"master ({known} of {len(_lots)} option rows have a LotSize)"
            except Exception as e:
                _lots[0] = 0
                _lot_src[0] = f"unavailable ({e})"
                print(f"{STRATEGY}: the lot sizes could not be read from the master ({e}); cash figures are not shown")
        return _lots.get(token, 0)


    def lots_filled(pf, token):
        """A portfolio's confirmed fills AS LOTS -- the unit every order is sent in, and the only unit any caller here means.

        THE UNIT IS MEASURED PER PORTFOLIO, NOT ASSUMED. Both assumptions have now been wrong on this engine, on the same box,
        in the same tool, on adjacent strikes:

            2026-12-08, token 11656, 1 lot ordered -> original_volume 100, fill_quantity 100     (quantity)
            2026-12-08, token 11655, 1 lot ordered -> original_volume   1, fill_quantity   1     (lots)

        Treating it as lots sent a close at 100 lots for a 1-lot position; treating it as quantity would send a close at 0 lots
        (1 // 100) and leave the position open. So neither constant is safe, and `lot_of()` is not the answer either -- it is 100
        for both of those tokens.

        What IS reliable is the engine's own echo: we ordered N lots and `original_volume` says what the exchange received. Their
        ratio is the quantity-per-lot factor THIS portfolio is using, and fill_quantity is in those same units. learn_unit() records
        it from the first fill of each portfolio, which arrives in the same row as the original_volume it is derived from. Until it
        is known the factor is 1 (fills are taken at face value) -- the direction that can only ever UNDER-state what is open, never
        send a multiplied order."""
        raw = filled.get(pf, 0)
        unit = pf_unit.get(pf) or 1
        return int(raw // unit) if unit > 1 else raw

    _said_lots = set()

    def learn_unit(pf, ovol):
        """Work out, from the engine's own echo, how many quantity units it is counting per lot ON THIS PORTFOLIO.

        `original_volume` is the order AS THE EXCHANGE RECEIVED IT and `ordered[pf]` is the lots we asked for, so their ratio is the
        factor. 1 means the engine is counting in lots; the contract's lot size means it is counting in exchange quantity. This is a
        test tool, so it prints what it found either way -- that print IS the test result."""
        o, want = int(ovol or 0), ordered.get(pf, 0)
        if pf in _said_lots or o <= 0 or want <= 0:
            return
        _said_lots.add(pf)
        lot = lot_of(pf_token.get(pf, 0))
        unit, rem = divmod(o, want)
        if rem or unit < 1:
            print(f"{STRATEGY}: *** PF {pf} original_volume {o} is not a whole multiple of the {want} lot(s) ordered. The unit "
                  f"cannot be worked out, so fills are taken at face value and a close may be the wrong size. CHECK IT BY HAND "
                  f"before closing. ***")
            return
        pf_unit[pf] = unit
        if unit == 1:
            print(f"{STRATEGY}: PF {pf} original_volume {o} = the {want} lot(s) ordered -- this portfolio is counting in LOTS "
                  f"(lot size {lot or 'unknown'} is NOT applied), so fills are used as they come.")
        else:
            print(f"{STRATEGY}: PF {pf} original_volume {o} = {want} lot(s) x {unit} -- this portfolio is counting in EXCHANGE "
                  f"QUANTITY" + (f" ({unit} matches the master's lot size)" if unit == lot else
                                 f" (NOTE: {unit} does NOT match the master's lot size of {lot or 'unknown'})")
                  + ", so every fill is divided by it before a close is sized.")

    fill_val = {}                                   # pf -> [sum(qty * raw fill_price), sum(qty)] over its OPENING fills only

    def avg_fill(pf, token):
        """The quantity-weighted average price a leg's OPENING fills REALLY went through at, from orders_trade's own `fill_price`.

        A LimitOrder rests and is CHASED, so a leg can fill several times at several re-priced levels: the price we sent is only
        where the order started, and the net has to be built from where it actually traded. Raw in the table, so the divisor is
        applied. None until something has filled."""
        v = fill_val.get(pf)
        if not v or v[1] <= 0:
            return None
        div = divisor_of(token)
        return (v[0] / v[1]) / div if div else None

    # ---- prices ---------------------------------------------------------------------------------------------------------
    def best_price(token, side):
        """The price THIS side of an order should be sent at: the ask for a BUY, the bid for a SELL. Raw feed units."""
        b, a = best.get(token, (0, 0))
        return a if side == 1 else b

    def spread_ok(token, side):
        """True once the live spread is tight enough to fire this side. False while there is no quote yet."""
        ref, ltp, div = best_price(token, side), last_tick.get(token, 0), divisor_of(token)
        if ref <= 0 or ltp <= 0 or not div:
            return False
        return abs(ref - ltp) / float(div) <= SPREAD_MAX

    def reference_price(symbol):
        """What the strike offsets are measured from: the straddle series' Synthetic if it is running (what 24 anchors on), else
        the index's last candle close. SPX has no FUTURE in this master, so there is no future to fall back to."""
        table = current().tables.get("straddle_series")
        if table is not None:
            try:
                from deephaven.pandas import to_pandas
                from deephaven.liveness_scope import liveness_scope
                with exec_ctx, liveness_scope():
                    df = to_pandas(table.where(f"Symbol = `{symbol.upper()}`").view(["Synthetic"]))
                if not df.empty:
                    v = float(df["Synthetic"].iloc[-1])
                    if v == v and v > 0:
                        return v, "the straddle series' Synthetic"
            except Exception:
                pass
        for nm in (symbol, symbol.replace("SPXW", "SPX")):
            try:
                p = last_price(nm)
                if p:
                    return float(p), f"{nm}'s last candle close"
            except Exception:
                pass
        return None, "nothing"

    def pick(symbol, opt, buy_off, sell_off, expiry, price):
        """Resolve the two legs. Returns a dict, or None with a printed reason."""
        if str(opt).upper() not in ("PE", "CE"):
            print(f"opt must be \"PE\" or \"CE\", not {opt!r}")
            return None
        exps = expiries(symbol, "OPT", show=False)
        if not exps:
            print(f"{symbol}: no option expiry in the master. The name must match TckrSymb in the contract file -- SPXW is the "
                  f"daily/weekly root, SPX the monthly one. Try expiries(\"SPX\", \"OPT\").")
            return None
        with exec_ctx:
            table = strikes(symbol, expiry=expiry, type=str(opt).upper(), show=False)
        if table is None or not len(table):
            print(f"{symbol}: no {opt} strikes for expiry {expiry!r}")
            return None
        table = table.sort_values("strike").reset_index(drop=True)
        if price is None:
            price, where = reference_price(symbol)
            if not price:
                print(f"{symbol}: no reference price (no straddle series and no candles yet); pass price=<number>")
                return None
        else:
            price, where = float(price), "the price you passed"
        atm = int(np.argmin(np.abs(table["strike"].to_numpy(dtype=float) - float(price))))
        ib, isl = atm + int(buy_off), atm + int(sell_off)
        if ib == isl:
            print(f"buy_off and sell_off are the same strike ({buy_off}): that is not a spread")
            return None
        if not (0 <= ib < len(table) and 0 <= isl < len(table)):
            print(f"{symbol}: offsets {buy_off:+d}/{sell_off:+d} fall outside the {len(table)} strikes listed")
            return None
        step = (float(table.iloc[1]["strike"]) - float(table.iloc[0]["strike"])) if len(table) > 1 else 0.0
        shown = str(exps[min(expiry, len(exps) - 1)]) if isinstance(expiry, int) else str(expiry)
        return {"symbol": symbol.upper(), "opt": str(opt).upper(), "expiry": shown,
                "ref": price, "ref_from": where, "step": step, "atm_strike": float(table.iloc[atm]["strike"]),
                "buy_token": int(table.iloc[ib]["token"]), "sell_token": int(table.iloc[isl]["token"]),
                "buy_strike": float(table.iloc[ib]["strike"]), "sell_strike": float(table.iloc[isl]["strike"])}

    # ---- the orders: LimitOrder, priced, chased, closed on a new portfolio ----------------------------------------------
    def send_place(pf, token, side, qty, price, user):
        """The one subscribe that starts a LimitOrder plugin instance. PRICE is RAW feed units -- the engine divides by the
        contract's own Divisor itself. A Future with the ACK (the order is working), not a fill."""
        order = {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty), "PRICE": int(price)}
        return svc().send(pf, "subscribe", order, user=user, client=STRATEGY)

    def send_modify(pf, qty, price, user):
        """Re-price the resting order in place: onParamsUpdate MODIFYs it, no cancel/restart. qty is always the ORIGINAL target --
        the plugin works out the remainder from its own fill count."""
        return svc().send(pf, "apply", {"QTY": int(qty), "PRICE": int(price), "MAX_TRIES": ENGINE["MAX_TRIES"]},
                          user=user, client=STRATEGY)

    def send_cancel(pf, user):
        """The plugin's only cancel path."""
        return svc().pause(pf, user=user, client=STRATEGY)

    _slots = {}

    def next_slot(token):
        _slots[token] = _slots.get(token, 0) + 1
        return _slots[token] - 1

    def assign(token, label):
        a = pf_assign(STRATEGY, token, token, name=label, slot=next_slot(token))
        return a["pf"] if a else None

    def place(pf, token, side, qty, user, kind, forced=False, cb=None):
        """Send one LimitOrder and start chasing it."""
        price = best_price(token, side)
        if price <= 0:
            print(f"{STRATEGY}: no quote for token {token} yet, nothing sent")
            return False
        live.add(pf)
        pf_side[pf], pf_token[pf], ordered[pf] = side, token, qty
        chase[pf] = {"token": token, "side": side, "qty": qty, "price": price, "tries": 0,
                     "last": time.time(), "forced": bool(forced), "kind": kind}
        print(f"{STRATEGY}: {kind}: {'BUY' if side == 1 else 'SELL'} {qty} lot(s) token {token} at {price} (raw; "
              f"${price / divisor_of(token):.2f}) on PF {pf}{' [forced, spread still wide]' if forced else ''}")
        fut = send_place(pf, token, side, qty, price, user)
        if cb is not None:
            fut.add_done_callback(cb)
        return True

    def chase_check(pf):
        """One check of a resting order, at most one re-price every CHASE_EVERY_S: re-price when the spread is still ok AND the
        price moved; cancel once CHASE_TRIES is used up. Without this a limit order just rests unfilled and leg 2 never fires --
        which is why this tool has a chase at all."""
        c = chase.get(pf)
        if c is None:
            return
        if time.time() - c["last"] < CHASE_EVERY_S:
            return
        user = state["user"]
        if lots_filled(pf, c["token"]) >= c["qty"]:
            chase.pop(pf, None)                                    # fully filled: nothing to re-price
            return
        if c["tries"] >= CHASE_TRIES:
            chase.pop(pf, None)
            send_cancel(pf, user)
            print(f"{STRATEGY}: PF {pf} ({c['kind']}) chase used up {CHASE_TRIES} tries, cancelled "
                  f"(filled {lots_filled(pf, c['token'])} of {c['qty']} lot(s))")
            return
        if not spread_ok(c["token"], c["side"]) and not c["forced"]:
            return                                                 # spread went bad again: wait, does not count as a try
        price = best_price(c["token"], c["side"])
        if price == c["price"] or price <= 0:
            return                                                 # unchanged: does not count as a try either
        send_modify(pf, c["qty"], price, user)
        print(f"{STRATEGY}: PF {pf} ({c['kind']}) re-priced {c['price']} -> {price} (chase {c['tries'] + 1} of {CHASE_TRIES})")
        c["price"], c["tries"], c["last"] = price, c["tries"] + 1, time.time()

    # ---- the public call -------------------------------------------------------------------------------------------------
    def spread(symbol="SPXW", opt="PE", buy_off=-1, sell_off=1, qty=1, user=3, expiry=0, price=None, dry=False):
        """Fire one test spread. LEG 1 IS THE BUY, ALWAYS, and leg 2 (the sell) goes only once leg 1's fills are confirmed."""
        if state["pos"] is not None:
            print(f"{STRATEGY}: a test spread is already open -- spread_status(), then spread_close() before firing another")
            return None
        legs = pick(symbol, opt, buy_off, sell_off, expiry, price)
        if legs is None:
            return None
        qty = int(qty)
        if qty < 0:
            print("qty must be at least 0 lot")
            return None
        lot = lot_of(legs["buy_token"])
        buy_px, sell_px = last_px.get(legs["buy_token"]), last_px.get(legs["sell_token"])
        if buy_px is None or sell_px is None:                      # no ticks yet for these strikes: read them once, directly
            for tok in (legs["buy_token"], legs["sell_token"]):
                p = feed_snapshot(tok)
                if p:
                    last_px[tok] = p
            buy_px, sell_px = last_px.get(legs["buy_token"]), last_px.get(legs["sell_token"])
        net = (sell_px - buy_px) if (buy_px and sell_px) else None
        kind = "unknown (no prices yet)" if net is None else ("a CREDIT spread" if net > 0 else "a DEBIT spread")
        width = abs(legs["sell_strike"] - legs["buy_strike"])
        print(f"\n{STRATEGY}: {legs['symbol']} {legs['opt']} {legs['expiry']} spread, {qty} lot(s), user {user}")
        print(f"   reference {legs['ref']:.2f} from {legs['ref_from']}; nearest strike {legs['atm_strike']:g}, "
              f"step {legs['step']:g}, lot size {lot if lot else 'NOT KNOWN'}")
        print(f"   LEG 1  BUY  {legs['buy_strike']:g} {legs['opt']}  (offset {buy_off:+d})  token {legs['buy_token']}  "
              f"at {('$%.2f' % buy_px) if buy_px else 'no tick yet'}")
        print(f"   LEG 2  SELL {legs['sell_strike']:g} {legs['opt']}  (offset {sell_off:+d})  token {legs['sell_token']}  "
              f"at {('$%.2f' % sell_px) if sell_px else 'no tick yet'}")
        print(f"   net {('$%+.2f' % net) if net is not None else '?'} on a {width:g} pt width -- {kind}")
        if net is not None and net > 0 and lot:
            print(f"   worst case {width - net:.2f} pts = ${(width - net) * lot * qty:,.0f} (a credit spread's risk is the "
                  f"width less the credit, times the lot size)")
        print(f"   LEG 2 IS NOT SENT until LEG 1's fills are confirmed (up to {LEG_FILL_WAIT_S:g}s, then leg 1 is closed)")
        print(f"   each leg waits up to {SPREAD_WAIT_S:g}s for |best - ltp| <= ${SPREAD_MAX:.2f}, then is chased "
              f"{CHASE_TRIES}x every {CHASE_EVERY_S:g}s")
        if dry:
            print("   dry=True: nothing was sent.\n")
            return legs
        if user not in started:
            nats_connect(user=user, client=STRATEGY)
            registry_connect()
            algo_start(user, STRATEGY)
            nats_send(True, client=STRATEGY)
            started.add(user)
        state["user"] = user                                       # on EVERY fire: on_trade converts the wire PF with it
        pf_track(STRATEGY, [legs["buy_token"], legs["sell_token"]], slots=100)
        start_trade_listener()
        if listeners["trade"] is None:
            print("   orders_trade is not being followed, so LEG 1's fill could never be seen and LEG 2 would never fire. "
                  "Nothing sent.\n")
            return None
        tick_start()
        if not tick_state:
            print("   the tick listener could not start, so there is no bid/ask to price or chase an order with. Nothing sent.\n")
            return None
        pos = dict(legs, qty=qty, user=user, lot=lot, pf_buy=None, pf_sell=None,
                   entry_buy=None, entry_sell=None, net=None, sell_sent=False, sell_ok=None,
                   buy_closed=False, sell_closed=False, exit_buy=None, exit_sell=None,
                   at=datetime.now(NY), state="leg1 waiting for the spread")
        state["pos"] = pos
        for tok in (legs["buy_token"], legs["sell_token"]):
            tick_track(tok, True)
        pending["leg1"] = {"deadline": time.time() + SPREAD_WAIT_S}
        print(f"   LEG 1 armed: waiting for the {legs['buy_strike']:g} {legs['opt']}'s spread before anything is sent\n")
        pump()
        return pos

    def feed_snapshot(token):
        """One-off read of a token's price in dollars, for the dry run and the first look (before any tick has arrived)."""
        feed = current().tables.get(FEED_TABLE) or globals().get(FEED_TABLE)
        if feed is None:
            return None
        try:
            from deephaven.pandas import to_pandas
            from deephaven.liveness_scope import liveness_scope
            with exec_ctx, liveness_scope():
                df = to_pandas(feed.where(f"token == {int(token)}").view(["ltp"]))
            if df.empty:
                return None
            ltp, div = float(df["ltp"].iloc[-1]), divisor_of(token)
            return ltp / div if ltp > 0 and div else None
        except Exception:
            return None

    # ---- the three stages, each gated on the spread then driven by the ticks ---------------------------------------------
    def fire_leg1():
        pos = state["pos"]
        if pos is None or pos["pf_buy"] is not None:
            return
        pf = assign(pos["buy_token"], f"{pos['symbol']} buy leg")
        if pf is None:
            print(f"{STRATEGY}: no portfolio for LEG 1, nothing sent")
            state["pos"] = None
            return
        pos["pf_buy"] = pf
        pos["entry_buy"] = last_px.get(pos["buy_token"])
        pos["state"] = "leg1 resting"
        if not place(pf, pos["buy_token"], 1, pos["qty"], pos["user"], "LEG 1 (buy)", cb=lambda f: acked("buy", f)):
            print(f"{STRATEGY}: LEG 1 could not be priced, so nothing was sent and nothing is open -- no trade")
            for tok in (pos["buy_token"], pos["sell_token"]):      # the whole test is abandoned: without this, state["pos"] would
                tick_track(tok, False)                             # stay set and block every later spread() call
            state["pos"] = None
            return
        t = threading.Timer(LEG_FILL_WAIT_S, leg1_timeout, (pf,))
        t.daemon = True
        t.start()

    def fire_leg2(forced=False):
        """LEG 2: SELL, now that LEG 1 is CONFIRMED FILLED. Forced at its deadline rather than dropped -- half a spread is not
        what you asked for, and the long leg is already held and paid for."""
        pos = state["pos"]
        if pos is None or pos["sell_sent"]:
            return
        pos["sell_sent"] = True
        sell_px, buy_px = last_px.get(pos["sell_token"]), pos["entry_buy"]
        if sell_px and buy_px and sell_px - buy_px <= 0 and not forced:
            print(f"{STRATEGY}: the {pos['sell_strike']:g} {pos['opt']} is now worth no more than the bought leg "
                  f"(${sell_px:.2f} vs ${buy_px:.2f}): selling would make this a guaranteed loss. LEG 2 is NOT sent; "
                  f"closing the bought leg instead.")
            pos["sell_ok"], pos["sell_closed"] = False, True
            spread_close()
            return
        pf = assign(pos["sell_token"], f"{pos['symbol']} sell leg")
        if pf is None:
            print(f"{STRATEGY}: no portfolio for LEG 2; the bought leg is held alone and is closed")
            pos["sell_ok"], pos["sell_closed"] = False, True
            spread_close()
            return
        pos["pf_sell"] = pf
        pos["entry_sell"] = sell_px                            # an ESTIMATE: this order has not filled yet, and it rests
        est = (sell_px - buy_px) if (sell_px and buy_px) else None    # and is chased, so where it lands is not known here
        pos["state"] = "leg2 resting"
        print(f"{STRATEGY}: LEG 1 FILLED ({lots_filled(pos['pf_buy'], pos['buy_token'])} lot(s)) -- firing LEG 2"
              + (f", net about ${est:+.2f} if it fills near here" if est is not None else ""))
        if not place(pf, pos["sell_token"], 2, pos["qty"], pos["user"], "LEG 2 (sell)", forced=forced,
                     cb=lambda f: acked("sell", f)):
            print(f"{STRATEGY}: LEG 2 could not be priced (no quote on the {pos['sell_strike']:g} {pos['opt']}). Nothing is "
                  f"naked -- the bought leg is held -- but it is half a spread, so it is closed.")
            pos["sell_ok"], pos["sell_closed"], pos["pf_sell"] = False, True, None
            spread_close()

    def report_net():
        """Both legs are confirmed filled: the REAL net, from the two execution prices. Printed once.

        On this engine that is not a formality -- each leg is a LimitOrder that RESTS and is CHASED, so it can fill in pieces at
        several re-priced levels. The quantity-weighted average of its own fills is the only honest entry price."""
        pos = state["pos"]
        if pos is None or pos.get("net") is not None:
            return
        b = avg_fill(pos["pf_buy"], pos["buy_token"])
        sl = avg_fill(pos["pf_sell"], pos["sell_token"]) if pos["pf_sell"] is not None else None
        if not b or not sl:
            return
        pos["entry_buy"], pos["entry_sell"] = b, sl
        pos["net"] = sl - b
        width = abs(pos["sell_strike"] - pos["buy_strike"])
        lot = pos.get("lot") or 1
        print(f"{STRATEGY}: BOTH LEGS FILLED -- bought {pos['buy_strike']:g} at ${b:.2f}, sold {pos['sell_strike']:g} at "
              f"${sl:.2f}, net ${pos['net']:+.2f} ({'CREDIT' if pos['net'] > 0 else 'DEBIT'}) on a {width:g} pt width"
              + (f"; worst case {width - pos['net']:.2f} pts = ${(width - pos['net']) * lot * pos['qty']:,.0f}"
                 if pos["net"] > 0 and lot > 1 else ""))


    def acked(which, future):
        """One leg's subscribe was answered. An ACK means the order is WORKING -- it is NOT a fill."""
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        pos = state["pos"]
        if pos is None:
            return
        print(f"{STRATEGY}: {which} leg ACK {'ok' if ok else 'FAILED: ' + str(why)} (an ack is not a fill)")
        if which == "sell":
            pos["sell_ok"] = ok
            if ok:
                pos["state"] = "open"
            else:
                print(f"{STRATEGY}: the SELL leg was refused while the BUY leg is already held. Nothing is naked -- you hold a "
                      f"long {pos['opt']}. Closing it.")
                pos["sell_closed"] = True
                spread_close()
            return
        if not ok:
            print(f"{STRATEGY}: the BUY leg was refused, so the SELL leg is never sent and NOTHING is open. This is exactly "
                  f"why the buy goes first.")
            if pos["pf_buy"] is not None:
                live.discard(pos["pf_buy"])
                chase.pop(pos["pf_buy"], None)
            state["pos"] = None

    def leg1_timeout(pf):
        """Leg 1 did not fill in time, so leg 2 was never sent. Nothing is naked; cancel what rests and close what filled."""
        pos = state["pos"]
        if pos is None or pos["pf_buy"] != pf or pos["sell_sent"]:
            return
        got = lots_filled(pf, pos["buy_token"])
        pos["sell_sent"], pos["sell_ok"], pos["sell_closed"] = True, False, True
        chase.pop(pf, None)
        send_cancel(pf, pos["user"])                               # whatever still rests goes: it must not fill after this
        print(f"{STRATEGY}: LEG 1 did not fill in full inside {LEG_FILL_WAIT_S:g}s (filled {got} of {pos['qty']} lot(s)); "
              f"LEG 2 is NOT sent and the resting order is cancelled. "
              + ("Closing what filled." if got > 0 else "Nothing filled, so nothing is open."))
        if got > 0:
            spread_close()
        else:
            release(pf)
            state["pos"] = None

    # ---- closing: a NEW portfolio per leg, opposite side, sized from CONFIRMED FILLS -------------------------------------
    def spread_close():
        """Close the test spread. The SOLD leg is bought back FIRST: closing the bought leg first and then failing on the sold
        one would leave a naked short option. Each close is a NEW portfolio -- this engine has no squareup."""
        pos = state["pos"]
        if pos is None:
            print(f"{STRATEGY}: nothing open")
            return
        pending["close"] = {"deadline": time.time() + SPREAD_WAIT_S}
        pos["state"] = "closing"
        print(f"{STRATEGY}: closing -- the SOLD leg is bought back first, each on a NEW portfolio (no squareup on this engine); "
              f"waiting up to {SPREAD_WAIT_S:g}s for the spreads, then forced")
        pump()

    def fire_close(forced=False):
        pos = state["pos"]
        if pos is None:
            pending.pop("close", None)
            return
        for which in ("sell", "buy"):                              # SELL leg first: buying back the short removes the naked risk
            pf_in = pos[f"pf_{which}"]
            if pf_in is None or pos[f"{which}_closed"] or pos[f"exit_{which}"] is not None:
                continue
            token = pos[f"{which}_token"]
            qty = min(lots_filled(pf_in, token), ordered.get(pf_in, 0) or pos["qty"])
            if qty > 0 and qty != lots_filled(pf_in, token):      # CLAMPED to what was ordered: a close can never ask for more than
                print(f"{STRATEGY}: *** the {which} leg's fills read as {lots_filled(pf_in, token)} lot(s) but only "
                      f"{ordered.get(pf_in, 0) or pos['qty']} were ordered, so the close is held to the lots ordered. The fill "
                      f"unit on this portfolio is wrong -- do not trade 24 until the learn_unit line above is understood. ***")
            if qty <= 0:
                pos[f"{which}_closed"] = True
                print(f"{STRATEGY}: the {which} leg shows no confirmed fill, so there is nothing to close on it")
                release(pf_in)
                continue
            closing_side = 2 if which == "buy" else 1
            pf_out = assign(token, f"{pos['symbol']} {which} leg exit")
            if pf_out is None:
                print(f"{STRATEGY}: no portfolio to close the {which} leg on; try spread_close() again")
                return
            if not place(pf_out, token, closing_side, qty, pos["user"], f"CLOSE the {which} leg", forced=forced,
                         cb=lambda f, w=which, p=pf_out: close_acked(w, p, f)):
                print(f"{STRATEGY}: the {which} leg's close could not be priced (no quote); it is STILL OPEN -- run "
                      f"spread_close() again. Nothing was squared up; this engine has no squareup.")
                continue                                           # exit_{which} is deliberately left None so a later
            pos[f"exit_{which}"] = pf_out                          # spread_close() retries this leg instead of skipping it
        pending.pop("close", None)
        if pos["buy_closed"] and pos["sell_closed"]:
            finish()

    def close_acked(which, pf, future):
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        print(f"{STRATEGY}: the {which} leg's closing order ACK {'ok' if ok else 'FAILED: ' + str(why)}")
        pos = state["pos"]
        if pos is not None and not ok:
            pos[f"exit_{which}"] = None
            chase.pop(pf, None)
            live.discard(pf)
            print(f"{STRATEGY}: the {which} leg is STILL OPEN -- run spread_close() again")

    def release(pf):
        """Unsubscribe a portfolio that is done with: it destroys the plugin instance and frees the engine's slot."""
        token = pf_token.get(pf)
        if token is None:
            live.discard(pf)
            return
        try:
            fut = svc().unsubscribe(pf, token, user=state["user"], client=STRATEGY)
            fut.add_done_callback(lambda f: live.discard(pf))
        except Exception as e:
            print(f"{STRATEGY}: PF {pf} could not be unsubscribed ({e}); do it from the console")

    def finish():
        pos = state["pos"]
        if pos is None:
            return
        print(f"{STRATEGY}: both legs closed. Unsubscribing the portfolios. spread(...) again to fire another, or "
              f"spread_stop() to finish.")
        for pf in (pos["pf_buy"], pos["pf_sell"], pos["exit_buy"], pos["exit_sell"]):
            if pf is not None:
                chase.pop(pf, None)
                release(pf)
        for tok in (pos["buy_token"], pos["sell_token"]):
            tick_track(tok, False)
        state["pos"] = None

    # ---- the pump: the spread gates and the chase, driven by every tick ---------------------------------------------------
    def pump():
        """One pass of what the tick listener does. Called from on_tick, and directly by spread() / spread_close() so that
        neither has to wait for the next tick to arrive."""
        pos = state["pos"]
        if pos is not None:
            p = pending.get("leg1")
            if p is not None:
                if spread_ok(pos["buy_token"], 1):
                    pending.pop("leg1", None)
                    fire_leg1()
                elif time.time() >= p["deadline"]:
                    pending.pop("leg1", None)                      # LEG 1 is DROPPED, not forced: nothing is open, so there is
                    print(f"{STRATEGY}: LEG 1's spread never tightened inside {SPREAD_WAIT_S:g}s -- nothing was sent, no trade")
                    for tok in (pos["buy_token"], pos["sell_token"]):
                        tick_track(tok, False)
                    state["pos"] = None
                    return
            p = pending.get("leg2")
            if p is not None:
                if spread_ok(pos["sell_token"], 2):
                    pending.pop("leg2", None)
                    fire_leg2()
                elif time.time() >= p["deadline"]:
                    pending.pop("leg2", None)
                    fire_leg2(forced=True)                         # FORCED: the bought leg is already held
            p = pending.get("close")
            if p is not None:
                legs_ok = all(spread_ok(pos[f"{w}_token"], 2 if w == "buy" else 1)
                              for w in ("sell", "buy") if pos[f"pf_{w}"] is not None and not pos[f"{w}_closed"])
                if legs_ok:
                    fire_close()
                elif time.time() >= p["deadline"]:
                    fire_close(forced=True)
        for pf in list(chase):
            chase_check(pf)

    def on_tick(update, is_replay):
        """Every tick of a followed token. fo_market_data is a last_by table: a token's first tick arrives added, every one
        after that modified -- both must be read."""
        for ch in (update.added(["token", "ltp", "b0p", "a0p"]), update.modified(["token", "ltp", "b0p", "a0p"])):
            if ch is None:
                continue
            for tok, ltp, b, a in zip(ch["token"], ch["ltp"], ch["b0p"], ch["a0p"]):
                tok = int(tok)
                if ltp > 0:
                    last_tick[tok] = float(ltp)
                    div = divisor_of(tok)
                    if div:
                        last_px[tok] = float(ltp) / float(div)
                if b > 0 and a > 0:
                    best[tok] = (float(b), float(a))
        pump()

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
        """The ticks are NOT optional here: they carry the bid/ask that every order is priced and chased with."""
        if tick_state:
            return
        try:
            feed = globals().get(FEED_TABLE)
            if feed is None:
                raise RuntimeError(f"no table {FEED_TABLE!r} in this session")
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
            print(f"{STRATEGY}: following {FEED_TABLE} for the bid/ask that prices and chases every order")
        except Exception as e:
            tick_state.clear()
            print(f"{STRATEGY}: the tick listener could not start ({e}); no order can be priced")

    # ---- fills: this is what releases leg 2, and what sizes every close ---------------------------------------------------
    def on_trade(update, is_replay):
        """orders_trade. Two things depend on it, and both are why 24 cannot work without it:
             * a confirmed fill on the BUY leg is what releases LEG 2;
             * every closing order is SIZED from these fills.
        The number is printed as it arrives, and learn_unit() measures what unit it is in before anything is sized from it."""
        ch = update.added(["PF", "buy_sell", "fill_quantity", "fill_price", "original_volume"])
        if ch is None:
            return
        for wire_pf, bs, qty, px, ovol in zip(ch["PF"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"],
                                              ch["original_volume"]):
            pf = int(wire_pf) - (state["user"] or 0) * PF_PER_USER
            if pf not in pf_side:
                continue
            q = int(qty)
            filled[pf] = filled.get(pf, 0) + (q if int(bs) == pf_side[pf] else -q)
            if int(bs) == pf_side[pf] and q > 0 and float(px) > 0:     # OPENING fills only: a close must not move the entry
                v = fill_val.setdefault(pf, [0.0, 0])
                v[0] += float(px) * q
                v[1] += q
            tok = pf_token.get(pf)
            print(f"{STRATEGY}: FILL on PF {pf}: {'bought' if int(bs) == 1 else 'sold'} {q} (RAW) -> net {filled[pf]} "
                  f"against {ordered.get(pf, 0)} lot(s) ordered")
            if tok is not None:
                learn_unit(pf, ovol)                            # MUST come before `got`: it is what makes the next line's unit right
            got = lots_filled(pf, tok) if tok is not None else filled[pf]
            c = chase.get(pf)
            if c is not None and got >= c["qty"] > 0:
                chase.pop(pf, None)                                # complete: stop chasing before a cancel can hit it
            pos = state["pos"]
            if pos is None:
                continue
            if not pos["sell_sent"] and pf == pos["pf_buy"] and got >= pos["qty"] > 0:
                pending["leg2"] = {"deadline": time.time() + SPREAD_WAIT_S}      # LEG 2 is armed, spread-gated then forced
                print(f"{STRATEGY}: LEG 1's fills are confirmed -- LEG 2 is armed (waiting up to {SPREAD_WAIT_S:g}s for its "
                      f"spread, then forced)")
                pump()
            elif pf == pos["pf_sell"] and got >= pos["qty"] > 0:
                report_net()                                # both legs in: the REAL net, from both execution prices
            for which in ("buy", "sell"):                          # a closing order that has filled in full finishes its leg
                if pos[f"exit_{which}"] == pf and got >= ordered.get(pf, 0) > 0:
                    pos[f"{which}_closed"] = True
                    chase.pop(pf, None)
                    print(f"{STRATEGY}: the {which} leg is CLOSED ({got} lot(s))")
                    if pos["buy_closed"] and pos["sell_closed"]:
                        finish()

    def start_trade_listener():
        if listeners["trade"] is not None:
            return listeners["trade"]
        table = globals().get("orders_trade")
        if table is None:
            print(f"{STRATEGY}: orders_trade is not in this session, so FILLS CANNOT BE SEEN -- leg 2 would never be released "
                  f"and no close could be sized. Start the order services first.")
            return None
        try:
            from deephaven.table_listener import listen
            old = current().shared.setdefault("trade_handles", {}).pop(STRATEGY, None)
            if old is not None:
                old.stop()
            listeners["trade"] = listen(table, on_trade, do_replay=False)
            current().shared["trade_handles"][STRATEGY] = listeners["trade"]
            print(f"{STRATEGY}: following orders_trade -- leg 2 is released by a confirmed fill on leg 1")
        except Exception as e:
            print(f"{STRATEGY}: could not follow orders_trade ({e})")
        return listeners["trade"]

    # ---- by hand ---------------------------------------------------------------------------------------------------------
    def spread_status():
        pos = state["pos"]
        print(f"{STRATEGY}: QTY goes out in LOTS (qty=1 is ONE lot). What fill_quantity comes back in is MEASURED per "
              f"portfolio from original_volume, not assumed -- this engine has been seen doing both. Units so far: "
              + (", ".join(f"PF {k} x{v}" for k, v in sorted(pf_unit.items())) or "none learned yet")
              + ". Every close is clamped to the lots ordered.")
        if pos is None:
            print(f"   nothing open. spread(\"SPXW\", \"PE\", buy_off=-1, sell_off=+1, dry=True) to see what it would do.")
            return
        print(f"   {pos['symbol']} {pos['opt']} {pos['expiry']} {pos['qty']} lot(s), user {pos['user']}, "
              f"fired {pos['at']:%H:%M:%S} NY, state {pos['state']}")
        for which, side in (("buy", 1), ("sell", 2)):
            pf, tok = pos[f"pf_{which}"], pos[f"{which}_token"]
            got = lots_filled(pf, tok) if pf is not None else 0
            c = chase.get(pf) if pf is not None else None
            now = last_px.get(tok)
            print(f"   {'LEG 1  BUY ' if which == 'buy' else 'LEG 2  SELL'} {pos[f'{which}_strike']:g}  "
                  f"PF {pf if pf is not None else 'NOT SENT'}  filled {got}/{pos['qty']}  "
                  f"entry {('$%.2f' % pos[f'entry_{which}']) if pos[f'entry_{which}'] else '-'}  "
                  f"now {('$%.2f' % now) if now else '?'}"
                  + (f"  resting at {c['price']} (chase {c['tries']}/{CHASE_TRIES})" if c else "")
                  + (f"  closing on PF {pos[f'exit_{which}']}" if pos[f'exit_{which}'] else "")
                  + ("  CLOSED" if pos[f"{which}_closed"] else ""))
        if pos.get("net") is not None:
            nb, ns = last_px.get(pos["buy_token"]), last_px.get(pos["sell_token"])
            if nb and ns:
                print(f"   net taken ${pos['net']:+.2f}, worth ${ns - nb:+.2f} now, so ${pos['net'] - (ns - nb):+.2f} pts"
                      + (f" = ${(pos['net'] - (ns - nb)) * pos['lot'] * pos['qty']:,.0f}" if pos.get("lot") else ""))
        gb = lots_filled(pos["pf_buy"], pos["buy_token"]) if pos["pf_buy"] is not None else 0
        gs = lots_filled(pos["pf_sell"], pos["sell_token"]) if pos["pf_sell"] is not None else 0
        if pos["sell_ok"] and gb != gs:
            print(f"   WARNING: the legs are NOT the same size ({gb} vs {gs}). An unmatched SOLD leg is a NAKED short option "
                  f"-- close it.")
        print(f"   waiting on spread: {', '.join(pending) or 'nothing'}; chasing: {len(chase)} order(s); "
              f"{len(live)} portfolio(s) held")

    def spread_stop():
        if state["pos"] is not None:
            spread_close()
            deadline = time.time() + 30.0
            while state["pos"] is not None and time.time() < deadline:
                pump()                                             # the close is a limit order and needs the chase driven
                time.sleep(1.0)
            if state["pos"] is not None:
                print(f"{STRATEGY}: STILL OPEN after 30s. Nothing was squared up (this engine has no squareup): close it from "
                      f"the console, or run spread_close() again.")
        for pf in sorted(live):
            chase.pop(pf, None)
            release(pf)
        if listeners["trade"] is not None:
            listeners["trade"].stop()
            listeners["trade"] = None
        if tick_state:
            tick_state[1].stop()
            tick_jobs.put(None)
            tick_state.clear()
        try:
            algo_stop(STRATEGY, unsubscribe=False)                 # the portfolios were released above; no squareup is ever sent
        except Exception as e:
            print(f"{STRATEGY}: algo_stop said {e}")
        started.clear()
        print(f"{STRATEGY}: stopped. Nothing is listening and sending is off.")

    shared = globals()
    shared["spread"] = spread
    shared["spread_status"], shared["spread_close"], shared["spread_stop"] = spread_status, spread_close, spread_stop
    print("\nSPXW spread order test ready. ALWAYS START WITH dry=True:\n"
          "    spread(\"SPXW\", \"PE\", buy_off=-1, sell_off=+1, qty=1, user=3, dry=True)    put CREDIT spread (24's shape)\n"
          "    spread(\"SPXW\", \"CE\", buy_off=+1, sell_off=+3, qty=1, user=3, dry=True)    bull call DEBIT spread\n"
          "then the same call with dry=False to really send it.  spread_status()  spread_close()  spread_stop()\n"
          "LEG 1 IS ALWAYS THE BUY, and LEG 2 is sent only once leg 1's fills are confirmed.\n"
          "Every order is a chased LimitOrder and every close is a NEW portfolio -- this engine has no squareup.\n"
          "qty is in LOTS. The unit fills come back in is MEASURED from original_volume per portfolio -- read that line after a fire.")


run_spxw_spread_order_test()
