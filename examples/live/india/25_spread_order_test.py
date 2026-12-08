# INDIA SPREAD ORDER TEST -- a by-hand tool for testing ORDER SHOOTING on a two-leg option spread. Paste in the India
# server's terminal after the services are up (init.py). It takes NO params.ini: everything is an argument, so one paste
# lets you fire as many different spreads as you like.
#
# WHAT IT IS FOR. 19 (call spread) and 23 (put spread) both leg their spreads in the same disciplined way, and that
# sequencing is the part worth testing against the real engine before trusting it in a strategy:
#
#       leg 1   the BUY leg goes out ALONE.
#       leg 2   the SELL leg goes out ONLY once leg 1's fills are CONFIRMED by orders_trade -- never before.
#
# So there is never a moment when you are short an option without already holding the one that caps the loss. If leg 1
# never fills, nothing is sold at all and nothing is open. If leg 2 never fills, you hold a long option -- a small
# defined debit. This script does exactly that, with the same CrossOrder fields 19 and 23 use, and prints every step so
# you can line it up against the engine's own log (infra/logs/<pf>_<time>.log).
#
# IT IS NOT A STRATEGY. No filters, no straddle series, no VT, no automatic exit, no time exit. It fires when you tell it
# to and sits there until you close it. One spread at a time.
#
# HOW TO USE IT
#
#   spread("NIFTY", "PE", buy_off=-1, sell_off=+1)       a PUT CREDIT spread  (what 23 trades: sell the higher strike)
#   spread("NIFTY", "PE", buy_off=+1, sell_off=-1)       a PUT DEBIT spread   (the other way round)
#   spread("NIFTY", "CE", buy_off=+1, sell_off=+3)       a BULL CALL DEBIT spread (what 19 trades)
#   spread("NIFTY", "CE", buy_off=+3, sell_off=+1)       a CALL CREDIT spread
#
#   The offsets are in STRIKE STEPS from the strike nearest the reference price: 0 is the money, +1 one strike up, -1 one
#   strike down. Whether that comes out as a credit or a debit is worked out from the live prices and printed -- you do
#   not declare it. "Sell the spread" just means the leg you SELL is the one nearer the money, so it is worth more.
#
#   Other arguments:  qty=1 (LOTS)   user=4   expiry=0 (0 = nearest)   price=None (None = the straddle's Synthetic if it
#   is running, else the future's last candle close)   dry=False (dry=True prints the two orders and sends NOTHING)
#
#   spread_status()      where the current test spread stands, with the real filled quantity of each leg
#   spread_close()       close it: the SHORT leg is bought back FIRST, then the long one is sold
#   spread_stop()        close it, drop the listeners and switch sending off
#
# ALWAYS START WITH dry=True. It resolves the strikes, prices both legs, says which leg is leg 1 and what the net would
# be, and sends nothing.
#
# WHAT IT LEAVES IN THE TERMINAL:  spread()  spread_status()  spread_close()  spread_stop()

def run_spread_order_test():
    import threading
    import time
    from contextlib import nullcontext
    from datetime import datetime
    from zoneinfo import ZoneInfo

    import numpy as np

    from algo import current
    from algo.comms.nats_service import NO_SERVICE
    from algo.ui.filters import PF_PER_USER         # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf

    # ---- the only fixed settings. Everything else is an argument to spread(). -------------------------------------------
    STRATEGY = "spreadtest"
    ENGINE = {"strategyname": "CrossOrder", "SERVERCODE": 26286, "ACCOUNT": "", "ALGOID": "34500"}
    FEED_TABLE = "fo_market_data"
    LEG_FILL_WAIT_S = 20.0                          # leg 1 has this long to fill; after that leg 2 is NOT sent and leg 1 is closed
    IST = ZoneInfo("Asia/Kolkata")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()                   # taken here, in the terminal: the listener threads have none and they read tables
    except Exception:
        exec_ctx = nullcontext()

    state = {"pos": None, "user": None}             # one spread at a time
    filled = {}                                     # pf -> the REAL net filled quantity, from orders_trade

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

    fill_val = {}                                   # pf -> [sum(qty * raw fill_price), sum(qty)] over its OPENING fills only
    said_unit = set()                               # pfs whose original_volume has already been reported on (printed once each)

    def avg_fill(pf, token):
        """The quantity-weighted average price a portfolio's OPENING fills really went through at, in rupees -- taken from
        orders_trade's own `fill_price`, which is the EXECUTION price, not a last-trade guess off the feed. Raw in the table (the
        UI divides it by the contract's Divisor too), so the divisor is applied here. None when nothing has filled yet."""
        v = fill_val.get(pf)
        if not v or v[1] <= 0:
            return None
        div = divisor_of(token)
        return (v[0] / v[1]) / div if div else None
    pf_side = {}                                    # pf -> the side that OPENED it (1 bought, 2 sold), so closing fills SUBTRACT
    last_px = {}                                    # token -> its latest price in rupees
    listeners = {"trade": None}
    started = set()                                 # users this paste has already called algo_start for

    def svc():
        return current().get("nats") or NO_SERVICE

    def divisor_of(token):
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    def feed_price(token):
        """A leg's current price straight from the live feed (fo_market_data), in rupees. None when it has no tick yet.

        A SNAPSHOT of a live table, so it may only be called FROM THE TERMINAL -- spread() and spread_status(). Deephaven refuses to
        snapshot a refreshing table from its own update-processing thread ("Previous values requested or inconsistent"), and a
        listener that raises is DROPPED, so every later fill would be lost. Inside a listener, use avg_fill() instead: the real
        execution price out of orders_trade. This returns None rather than raising."""
        feed = current().tables.get(FEED_TABLE) or globals().get(FEED_TABLE)
        if feed is None:
            return None
        try:
            from deephaven.pandas import to_pandas
            with exec_ctx:
                df = to_pandas(feed.where(f"token == {int(token)}").view(["ltp"]))
        except Exception as e:
            print(f"{STRATEGY}: the feed price of token {token} could not be read ({e!r}); treated as 'no price yet'. If it says "
                  f"'Previous values requested or inconsistent', something called feed_price from inside a listener thread.")
            return None
        if df.empty:
            return None
        ltp = float(df["ltp"].iloc[-1])
        div = divisor_of(token)
        return ltp / div if ltp > 0 and div else None

    def reference_price(symbol):
        """What the strike offsets are measured from: the straddle series' Synthetic if it is running (that is what 19 and 23
        anchor on), else the nearest future's last candle close."""
        table = current().tables.get("straddle_series")
        if table is not None:
            try:
                from deephaven.pandas import to_pandas
                with exec_ctx:
                    df = to_pandas(table.where(f"Symbol = `{symbol.upper()}`").view(["Synthetic"]))
                if not df.empty:
                    v = float(df["Synthetic"].iloc[-1])
                    if v == v and v > 0:
                        return v, "the straddle series' Synthetic"
            except Exception:
                pass
        try:
            p = last_price(symbol + " FUT")
            if p:
                return float(p), "the future's last candle close"
        except Exception:
            pass
        try:
            p = last_price(symbol)
            if p:
                return float(p), "the underlying's last candle close"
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
            print(f"{symbol}: no option expiry in the master")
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
        shown = str(exps[min(expiry, len(exps) - 1)]) if isinstance(expiry, int) else str(expiry)    # expiry may be 0/1/2 or a date
        return {"symbol": symbol.upper(), "opt": str(opt).upper(), "expiry": shown,
                "ref": price, "ref_from": where, "step": step,
                "atm_strike": float(table.iloc[atm]["strike"]),
                "buy_token": int(table.iloc[ib]["token"]), "sell_token": int(table.iloc[isl]["token"]),
                "buy_strike": float(table.iloc[ib]["strike"]), "sell_strike": float(table.iloc[isl]["strike"])}

    # ---- the orders ----------------------------------------------------------------------------------------------------
    def send_leg(pf, token, side, qty, user):
        order = {**ENGINE, "TOKEN": int(token), "SIDE": int(side), "QTY": int(qty)}
        return svc().send(pf, "subscribe", order, user=user, client=STRATEGY)

    def send_exit(pf, user):
        return svc().squareup(pf, user=user, client=STRATEGY)

    def spread(symbol="NIFTY", opt="PE", buy_off=-1, sell_off=1, qty=1, user=4, expiry=0, price=None, dry=False):
        """Fire one test spread. LEG 1 IS THE BUY, ALWAYS, and leg 2 (the sell) is sent only once leg 1's fills are confirmed."""
        if state["pos"] is not None:
            print(f"{STRATEGY}: a test spread is already open -- spread_status(), then spread_close() before firing another")
            return None
        legs = pick(symbol, opt, buy_off, sell_off, expiry, price)
        if legs is None:
            return None
        qty = int(qty)
        if qty < 1:
            print("qty must be at least 1 lot")
            return None
        buy_px, sell_px = feed_price(legs["buy_token"]), feed_price(legs["sell_token"])
        net = (sell_px - buy_px) if (buy_px and sell_px) else None
        kind = "unknown (no prices yet)" if net is None else ("a CREDIT spread" if net > 0 else "a DEBIT spread")
        width = abs(legs["sell_strike"] - legs["buy_strike"])
        print(f"\n{STRATEGY}: {legs['symbol']} {legs['opt']} spread, {qty} lot(s), user {user}")
        print(f"   reference {legs['ref']:.2f} from {legs['ref_from']}; nearest strike {legs['atm_strike']:g}, "
              f"step {legs['step']:g}")
        print(f"   LEG 1  BUY  {legs['buy_strike']:g} {legs['opt']}  (offset {buy_off:+d})  token {legs['buy_token']}  "
              f"at {('%g' % buy_px) if buy_px else 'no tick yet'}")
        print(f"   LEG 2  SELL {legs['sell_strike']:g} {legs['opt']}  (offset {sell_off:+d})  token {legs['sell_token']}  "
              f"at {('%g' % sell_px) if sell_px else 'no tick yet'}")
        print(f"   net {('%+.2f' % net) if net is not None else '?'} on a {width:g} pt width -- {kind}")
        if net is not None and net > 0:
            print(f"   worst case {width - net:.2f} pts (a credit spread's risk is the width less the credit taken)")
        print(f"   LEG 2 IS NOT SENT until LEG 1's fills are confirmed (up to {LEG_FILL_WAIT_S:g}s, then leg 1 is closed)")
        if dry:
            print(f"   dry=True: nothing was sent.\n")
            return legs
        if not buy_px:
            print(f"   no feed price for the BUY leg yet -- nothing sent (the fill price could not be recorded). Try again "
                  f"in a moment, or check that {FEED_TABLE} is live.\n")
            return None
        if user not in started:
            nats_connect(user=user, client=STRATEGY)
            registry_connect()
            algo_start(user, STRATEGY)
            pf_track(STRATEGY, [legs["buy_token"], legs["sell_token"]], slots=100)
            nats_send(True, client=STRATEGY)
            started.add(user)
        else:
            pf_track(STRATEGY, [legs["buy_token"], legs["sell_token"]], slots=100)
        state["user"] = user                                    # on EVERY fire: on_trade converts the wire PF with it, so a second
                                                                # spread fired as a different user must not keep the first one's
        print(f"   expiry {legs['expiry']}")
        start_trade_listener()
        a_buy = pf_assign(STRATEGY, legs["buy_token"], legs["buy_token"], name=f"{legs['symbol']} buy leg", slot=next_slot(legs["buy_token"]))
        if not a_buy:
            print("   no portfolio could be assigned for the BUY leg -- nothing sent\n")
            return None
        a_sell = pf_assign(STRATEGY, legs["sell_token"], legs["sell_token"], name=f"{legs['symbol']} sell leg", slot=next_slot(legs["sell_token"]))
        if not a_sell:
            print("   no portfolio could be assigned for the SELL leg -- nothing sent (the buy leg is not fired on its own)\n")
            return None
        pos = dict(legs, qty=qty, user=user, pf_buy=a_buy["pf"], pf_sell=a_sell["pf"],
                   entry_buy=buy_px, entry_sell=None, net=None, sell_sent=False, sell_ok=None,
                   buy_closed=False, sell_closed=False, at=datetime.now(IST), state="leg1")
        state["pos"] = pos
        pf_side[a_buy["pf"]], pf_side[a_sell["pf"]] = 1, 2
        last_px[legs["buy_token"]], last_px[legs["sell_token"]] = buy_px, sell_px or 0.0
        print(f"   firing LEG 1: BUY {qty} lot(s) {legs['buy_strike']:g} {legs['opt']} on PF {a_buy['pf']} "
              f"(PF {a_sell['pf']} is reserved for leg 2)\n")
        send_leg(a_buy["pf"], legs["buy_token"], 1, qty, user).add_done_callback(lambda f: acked("buy", f))
        t = threading.Timer(LEG_FILL_WAIT_S, leg1_timeout, (a_buy["pf"],))
        t.daemon = True
        t.start()
        return pos

    _slots = {}

    def next_slot(token):
        _slots[token] = _slots.get(token, 0) + 1
        return _slots[token] - 1

    def acked(which, future):
        """The engine answered one leg's subscribe. An ACK means the order is WORKING -- it is NOT a fill."""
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
            print(f"{STRATEGY}: the BUY leg was refused, so the SELL leg is never sent and NOTHING is open. "
                  f"This is exactly why the buy goes first.")
            state["pos"] = None

    def send_sell_leg():
        """LEG 2, once leg 1's fills are confirmed. Called from ON_TRADE -- i.e. from Deephaven's update-processing thread.

        So it reads NO live table. Snapshotting a refreshing table from the update thread raises "Previous values requested or
        inconsistent", the listener is dropped, and every later fill is lost. There is nothing to snapshot anyway: the buy leg's
        price is its REAL fill price out of orders_trade, and CrossOrder carries TOKEN/SIDE/QTY with no PRICE at all. The net is
        not known yet either -- it is printed once the sell leg's own fills arrive."""
        pos = state["pos"]
        if pos is None or pos["sell_sent"]:
            return
        pos["sell_sent"] = True
        real = avg_fill(pos["pf_buy"], pos["buy_token"])
        if real:
            pos["entry_buy"] = real                         # the execution price replaces the pre-trade estimate
        print(f"{STRATEGY}: LEG 1 FILLED {lots_filled(pos['pf_buy'], pos['buy_token'])} lot(s) "
              f"({filled.get(pos['pf_buy'], 0)} qty) at {('%g' % real) if real else '?'} -- firing LEG 2: SELL {pos['qty']} "
              f"lot(s) {pos['sell_strike']:g} {pos['opt']} on PF {pos['pf_sell']} (the net is printed when it fills)")
        send_leg(pos["pf_sell"], pos["sell_token"], 2, pos["qty"], pos["user"]).add_done_callback(lambda f: acked("sell", f))

    def report_net():
        """Both legs have filled: the REAL net, from the two execution prices. Printed once."""
        pos = state["pos"]
        if pos is None or pos.get("net") is not None:
            return
        b = avg_fill(pos["pf_buy"], pos["buy_token"])
        sl = avg_fill(pos["pf_sell"], pos["sell_token"])
        if not b or not sl:
            return
        pos["entry_buy"], pos["entry_sell"] = b, sl
        pos["net"] = sl - b
        width = abs(pos["sell_strike"] - pos["buy_strike"])
        lot = lot_of(pos["buy_token"]) or 1
        print(f"{STRATEGY}: BOTH LEGS FILLED -- bought {pos['buy_strike']:g} at {b:g}, sold {pos['sell_strike']:g} at {sl:g}, "
              f"net {pos['net']:+.2f} ({'CREDIT' if pos['net'] > 0 else 'DEBIT'}) on a {width:g} pt width"
              + (f", so {abs(pos['net']) * lot * pos['qty']:,.0f} rupees received/paid at a lot size of {lot}" if lot > 1 else ""))

    def leg1_timeout(pf):
        """Leg 1 did not fill in time, so leg 2 was never sent. Nothing is naked; close whatever leg 1 got."""
        pos = state["pos"]
        if pos is None or pos["pf_buy"] != pf or pos["sell_sent"]:
            return
        got, raw = lots_filled(pf, pos["buy_token"]), filled.get(pf, 0)
        pos["sell_sent"], pos["sell_ok"], pos["sell_closed"] = True, False, True
        if got >= pos["qty"] > 0:
            print(f"{STRATEGY}: LEG 1 FILLED IN FULL ({got} of {pos['qty']} lot(s) = {raw} qty) but LEG 2 was never released "
                  f"inside {LEG_FILL_WAIT_S:g}s. That is NOT a market problem -- the fill arrived and nothing acted on it, so "
                  f"look for a listener error in the Deephaven log (an exception in on_trade stops the listener and every "
                  f"later fill is lost). Closing the buy leg.")
        elif got > 0:
            print(f"{STRATEGY}: LEG 1 filled only {got} of {pos['qty']} lot(s) ({raw} qty) inside {LEG_FILL_WAIT_S:g}s; "
                  f"LEG 2 is NOT sent. Closing what filled.")
        else:
            print(f"{STRATEGY}: LEG 1 did not fill at all inside {LEG_FILL_WAIT_S:g}s ({raw} qty); LEG 2 is NOT sent and "
                  f"nothing is open -- squaring the portfolio anyway.")
        spread_close()

    # ---- fills: this is what releases leg 2 -----------------------------------------------------------------------------
    def on_trade(update, is_replay):
        """orders_trade. The TIMING matters here: a confirmed fill on the BUY leg is what releases leg 2.

        The test is `filled >= qty`, which is right whichever unit the engine reports fill_quantity in SO LONG AS qty IS 1
        LOT. NIFTY's lot size is 75: with qty above 1 and a units-reporting engine, one lot's fill already exceeds the lot
        count and would release leg 2 against a buy leg that is only partly filled. Watch the printed numbers -- if leg 1
        reports 75 for 1 lot, the engine reports UNITS, and that is worth knowing before 19/23/24 size anything from it."""
        ch = update.added(["PF", "buy_sell", "fill_quantity", "fill_price", "original_volume"])
        if ch is None:
            return
        for wire_pf, bs, qty, px, ovol in zip(ch["PF"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"],
                                              ch["original_volume"]):
            try:                                                # NEVER let one row kill this listener: Deephaven DROPS a listener
                pf = int(wire_pf) - (state["user"] or 0) * PF_PER_USER      # that raises, and from then on no fill is seen at all,
                if pf not in pf_side:                           # so leg 2 is never released. That is exactly what happened on 130.
                    continue
                q, opens = int(qty), pf_side[pf]
                filled[pf] = filled.get(pf, 0) + (q if int(bs) == opens else -q)
                if int(bs) == opens and q > 0 and float(px) > 0:            # OPENING fills only: a close must not move the entry price
                    v = fill_val.setdefault(pf, [0.0, 0])
                    v[0] += float(px) * q
                    v[1] += q
                pos = state["pos"]                              # read FIRST: everything below needs it
                tok_of = {pos["pf_buy"]: pos["buy_token"], pos["pf_sell"]: pos["sell_token"]} if pos else {}
                tok = tok_of.get(pf)
                print(f"{STRATEGY}: FILL on PF {pf}: {'bought' if int(bs) == 1 else 'sold'} {q} qty at {float(px):g} (raw) "
                      f"-> net {filled[pf]} qty"
                      + (f" = {lots_filled(pf, tok)} lot(s) at {avg_fill(pf, tok):g} avg" if tok is not None
                         and avg_fill(pf, tok) else ""))
                if pos is None:
                    continue
                if pf not in said_unit and tok is not None:      # original_volume is the order AS THE EXCHANGE SAW IT. We sent QTY
                    said_unit.add(pf)                            # in LOTS, so this says outright how the engine converts them --
                    lot, o = lot_of(tok), int(ovol or 0)         # no partial fill needed to find out.
                    if o > 0:
                        if o == pos["qty"]:
                            print(f"{STRATEGY}: PF {pf} original_volume {o} equals the {pos['qty']} LOT(S) ordered -- this engine "
                                  f"takes and reports QTY IN LOTS.")
                        elif lot > 1 and o == pos["qty"] * lot:
                            print(f"{STRATEGY}: PF {pf} original_volume {o} = {pos['qty']} lot(s) x lot size {lot} -- the engine "
                                  f"converts LOTS to EXCHANGE QTY, so fill_quantity is in qty and must be divided by {lot}.")
                        else:
                            print(f"{STRATEGY}: PF {pf} original_volume {o} against {pos['qty']} lot(s) ordered and a lot size of "
                                  f"{lot or 'unknown'} -- it matches neither; do not trust the lot conversion until this is "
                                  f"understood.")
                if not pos["sell_sent"] and pf == pos["pf_buy"] and lots_filled(pf, pos["buy_token"]) >= pos["qty"] > 0:
                    send_sell_leg()
                elif pf == pos["pf_sell"] and lots_filled(pf, pos["sell_token"]) >= pos["qty"] > 0:
                    report_net()                                # both legs are in: the REAL net, from both execution prices
            except Exception as e:
                print(f"{STRATEGY}: a fill row could not be handled ({e!r}); the listener is kept alive so later fills still "
                      f"arrive, but LEG 2's release reads these numbers -- check it")

    def start_trade_listener():
        if listeners["trade"] is not None:
            return listeners["trade"]
        table = globals().get("orders_trade")
        if table is None:
            print(f"{STRATEGY}: orders_trade is not in this session, so FILLS CANNOT BE SEEN -- leg 2 would never be released. "
                  f"Start the order services first.")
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
            print(f"{STRATEGY}: could not follow orders_trade ({e}); leg 2 would never be released")
        return listeners["trade"]

    # ---- by hand -------------------------------------------------------------------------------------------------------
    def spread_status():
        pos = state["pos"]
        if pos is None:
            print(f"{STRATEGY}: nothing open. spread(\"NIFTY\", \"PE\", buy_off=-1, sell_off=+1, dry=True) to see what it would do.")
            return
        got_b = lots_filled(pos["pf_buy"], pos["buy_token"])
        got_s = lots_filled(pos["pf_sell"], pos["sell_token"])
        now_b, now_s = feed_price(pos["buy_token"]), feed_price(pos["sell_token"])
        print(f"{STRATEGY}: {pos['symbol']} {pos['opt']} {pos['qty']} lot(s), user {pos['user']}, fired {pos['at']:%H:%M:%S}, "
              f"state {pos['state']}")
        fb, fs = avg_fill(pos["pf_buy"], pos["buy_token"]), avg_fill(pos["pf_sell"], pos["sell_token"])
        print(f"   LEG 1  BUY  {pos['buy_strike']:g}  PF {pos['pf_buy']}  filled {got_b} lot(s)  at "
              f"{('%g' % fb) if fb else 'not filled'}  now {('%g' % now_b) if now_b else '?'}")
        print(f"   LEG 2  SELL {pos['sell_strike']:g}  PF {pos['pf_sell']}  filled {got_s} lot(s)  at "
              f"{('%g' % fs) if fs else ('not filled' if pos['sell_sent'] else 'NOT SENT YET')}  "
              f"now {('%g' % now_s) if now_s else '?'}")
        if pos.get("net") is not None and now_b and now_s:
            now_net = now_s - now_b
            print(f"   net taken {pos['net']:+.2f}, worth {now_net:+.2f} now, so {pos['net'] - now_net:+.2f} pts")
        if got_b != got_s and pos["sell_ok"]:
            print(f"   WARNING: the legs are NOT the same size ({got_b} vs {got_s}). An unmatched SOLD leg is a NAKED short "
                  f"option -- close it.")

    def spread_close():
        """Close the test spread. The SOLD leg is bought back FIRST: squaring the bought leg first and then failing on the
        sold one would leave a naked short option, which is the whole thing this ordering avoids."""
        pos = state["pos"]
        if pos is None:
            print(f"{STRATEGY}: nothing open")
            return
        user = pos["user"]
        if pos.get("sell_ok"):
            print(f"{STRATEGY}: closing -- buying back the SOLD leg (PF {pos['pf_sell']}) first, then selling the bought leg "
                  f"(PF {pos['pf_buy']})")
            send_exit(pos["pf_sell"], user).add_done_callback(lambda f: closed("sell", f))
        else:
            print(f"{STRATEGY}: closing -- the sell leg was never filled, so only the bought leg (PF {pos['pf_buy']}) is held")
            pos["sell_closed"] = True
        send_exit(pos["pf_buy"], user).add_done_callback(lambda f: closed("buy", f))

    def closed(which, future):
        try:
            ok = bool(future.result().ok)
            why = "" if ok else future.result().status
        except Exception as e:
            ok, why = False, repr(e)
        pos = state["pos"]
        if pos is None:
            return
        print(f"{STRATEGY}: {which} leg squareup {'ok' if ok else 'FAILED: ' + str(why)}")
        if not ok:
            return
        pos[f"{which}_closed"] = True
        if pos["buy_closed"] and pos["sell_closed"]:
            print(f"{STRATEGY}: both legs closed. spread(...) again to fire another, or spread_stop() to finish.")
            state["pos"] = None

    def spread_stop():
        if state["pos"] is not None:
            spread_close()
            time.sleep(2.0)
        if listeners["trade"] is not None:
            listeners["trade"].stop()
            listeners["trade"] = None
        for u in list(started):
            try:
                algo_stop(STRATEGY, pause=False)
            except Exception as e:
                print(f"{STRATEGY}: algo_stop for user {u} said {e}")
        started.clear()
        print(f"{STRATEGY}: stopped. Nothing is listening and sending is off.")

    shared = globals()
    shared["spread"] = spread
    shared["spread_status"], shared["spread_close"], shared["spread_stop"] = spread_status, spread_close, spread_stop
    print("\nspread order test ready. ALWAYS START WITH dry=True:\n"
          "    spread(\"NIFTY\", \"PE\", buy_off=-1, sell_off=+1, qty=1, user=4, dry=True)    put CREDIT spread (23's shape)\n"
          "    spread(\"NIFTY\", \"CE\", buy_off=+1, sell_off=+3, qty=1, user=4, dry=True)    bull call DEBIT spread (19's shape)\n"
          "then the same call with dry=False to really send it.  spread_status()  spread_close()  spread_stop()\n"
          "LEG 1 IS ALWAYS THE BUY, and LEG 2 is sent only once leg 1's fills are confirmed.\n")


run_spread_order_test()
