# INDIA SPREAD ORDER TEST (MultiCross) -- a by-hand tool for testing the MultiCross plugin on a two-leg option spread, the way 19
# (call spread) and 23 (put spread) now trade. Paste in the India server's terminal after the services are up (init.py). It takes
# NO params.ini: everything is an argument, so one paste lets you fire as many different spreads as you like.
#
# WHAT THE PLUGIN DOES (libMultiCross.so), and what to watch for here:
#
#       leg 1   the BUY leg is the ANCHOR: worked PASSIVELY at the best bid, modified as the bid moves (PASSIVE_MAX_MODS, 0 = forever)
#       leg 2   the SELL leg is a HEDGE: CROSSED (at the bid) only for the share of leg 1 that has really filled -- so the short is
#               never bigger than the long. Watch the fills below: the sell should only ever follow a buy.
#       M2M     M2M_LIMIT (signed rupees: -500 = stop at a 500 loss, 500 = lock 500 of profit; 0 = off) and M2M_TARGET (rupees,
#               0 = off). Breach -> the plugin squares up by itself.
#       square  `squareup` (or a breach): the SHORT is bought back FIRST, the long is sold only once no short is left.
#
# It is one portfolio per spread, ONE `subscribe`:
#       {"strategyname": "MultiCross", "TOKEN1": <buy>, "SIDE1": 1, "QTY1": 1, "TOKEN2": <sell>, "SIDE2": 2, "QTY2": 1, "QTY": lots,
#        "TOKEN3".."TOKEN6": 0, "M2M_LIMIT": .., "M2M_TARGET": .., "PRICE_DIV": 100, "PASSIVE_MAX_MODS": .., "MAX_TRIES": .., "SERVERCODE": 15046, ...}
#
# IT IS NOT A STRATEGY. No filters, no time exit. One spread at a time.
#
# HOW TO USE IT
#
#   spread("NIFTY", "PE", buy_off=-1, sell_off=+1)       a PUT CREDIT spread  (23's shape: sell the higher strike)
#   spread("NIFTY", "CE", buy_off=+1, sell_off=+3)       a BULL CALL DEBIT spread (19's shape)
#
#   Offsets are STRIKE STEPS from the strike nearest the reference price (0 = the money, +1 one strike up).
#   Other arguments:  qty=1 (lots)  user=3  expiry=0 (0 = nearest)  price=None (None = the straddle's Synthetic, else the future)
#                     m2m_limit=0  m2m_target=0  (rupees, see above)  passive_max_mods=0  max_tries=3
#                     dry=False (dry=True prints the subscribe and sends NOTHING)
#
#   spread_status()                    the legs' real filled quantity, the M2M from the fills and the ticks, the limits sent
#   spread_limits(limit, target=None)  pause -> apply M2M_LIMIT / M2M_TARGET -> unpause (the live change 19/23 use for the trail)
#   spread_close()                     squareup: the plugin buys the short back first, then sells the long
#   spread_stop()                      close it if open, unsubscribe, drop the listener and switch sending off
#
# ALWAYS START WITH dry=True.
#
# WHAT IT LEAVES IN THE TERMINAL:  spread()  spread_status()  spread_limits()  spread_close()  spread_stop()

def run_spread_order_test():
    import time
    from contextlib import nullcontext
    from datetime import datetime
    from zoneinfo import ZoneInfo

    import numpy as np

    from algo import current
    from algo.comms.nats_service import NO_SERVICE
    from algo.core.config import PF_PER_USER         # orders_trade's PF is wire-level: USER * PF_PER_USER + the book's pf

    STRATEGY = "spreadtest"
    ENGINE = {"strategyname": "MultiCross", "SERVERCODE": 15046, "ACCOUNT": "", "ALGOID": "34500"}
    FEED_TABLE = "fo_market_data"
    IST = ZoneInfo("Asia/Kolkata")

    try:
        from deephaven.execution_context import get_exec_ctx
        exec_ctx = get_exec_ctx()
    except Exception:
        exec_ctx = nullcontext()

    state = {"pos": None}
    listeners = {"trade": None}
    started = set()
    _slots = {}

    def svc():
        return current().get("nats") or NO_SERVICE

    def divisor_of(token):
        app = current()
        return app.master.divisor_of.get(int(token)) or app.market.price_div

    def lot_of(token):
        try:
            opt = current().master.opt
            row = opt[opt["Token"].astype("int64") == int(token)]
            v = int(row["lot"].iloc[0]) if len(row) else 0
            return v if v >= 1 else 0
        except Exception:
            return 0

    def feed_price(token):
        """A leg's price from the live feed, in rupees. A snapshot: only ever call it from the terminal, never from a listener."""
        feed = current().tables.get(FEED_TABLE) or globals().get(FEED_TABLE)
        if feed is None:
            return None
        try:
            from deephaven.pandas import to_pandas
            from deephaven.liveness_scope import liveness_scope
            with exec_ctx, liveness_scope():
                df = to_pandas(feed.where(f"token == {int(token)}").view(["ltp"]))
        except Exception as e:
            print(f"{STRATEGY}: the feed price of token {token} could not be read ({e!r})")
            return None
        if df.empty:
            return None
        ltp = float(df["ltp"].iloc[-1])
        div = divisor_of(token)
        return ltp / div if ltp > 0 and div else None

    def reference_price(symbol):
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
        for what in (symbol + " FUT", symbol):
            try:
                p = last_price(what)
                if p:
                    return float(p), f"{what}'s last candle close"
            except Exception:
                pass
        return None, "nothing"

    def pick(symbol, opt, buy_off, sell_off, expiry, price):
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
        shown = str(exps[min(expiry, len(exps) - 1)]) if isinstance(expiry, int) else str(expiry)
        return {"symbol": symbol.upper(), "opt": str(opt).upper(), "expiry": shown, "ref": price, "ref_from": where,
                "atm_strike": float(table.iloc[atm]["strike"]),
                "buy_token": int(table.iloc[ib]["token"]), "sell_token": int(table.iloc[isl]["token"]),
                "buy_strike": float(table.iloc[ib]["strike"]), "sell_strike": float(table.iloc[isl]["strike"])}

    def done_print(what):
        def cb(f):
            try:
                r = f.result()
                ok, st = bool(r.ok), ("" if r.ok else r.status)
            except Exception as e:
                ok, st = False, repr(e)
            print(f"{STRATEGY}: {what} {'ok' if ok else 'FAILED: ' + str(st)}")
            pos = state["pos"]
            if pos is not None and what.startswith("subscribe") and not ok:
                state["pos"] = None
        return cb

    # ---- fire --------------------------------------------------------------------------------------------------------------------------
    def spread(symbol="NIFTY", opt="PE", buy_off=-1, sell_off=1, qty=1, user=3, expiry=0, price=None,
               m2m_limit=0, m2m_target=0, passive_max_mods=0, max_tries=3, dry=False):
        """Fire one test spread through MultiCross: leg 1 BUY (anchor, passive), leg 2 SELL (hedge, only for leg 1's fills)."""
        if state["pos"] is not None:
            print(f"{STRATEGY}: a test spread is already open -- spread_status(), then spread_close() / spread_stop() first")
            return None
        legs = pick(symbol, opt, buy_off, sell_off, expiry, price)
        if legs is None:
            return None
        qty = int(qty)
        if qty < 1:
            print("qty must be at least 1 lot")
            return None
        if int(m2m_limit) > 0:
            print(f"{STRATEGY}: m2m_limit {m2m_limit} is POSITIVE -- M2M starts at 0, so the plugin would square off at once. Use a "
                  f"negative number for a loss stop (positive only later, through spread_limits, to lock in profit).")
            return None
        bt, st = legs["buy_token"], legs["sell_token"]
        buy_px, sell_px = feed_price(bt), feed_price(st)
        lot = lot_of(bt)
        net = (sell_px - buy_px) if (buy_px and sell_px) else None
        payload = {**ENGINE, "TOKEN1": bt, "SIDE1": 1, "QTY1": 1, "TOKEN2": st, "SIDE2": 2, "QTY2": 1, "QTY": qty,
                   "M2M_LIMIT": int(m2m_limit), "M2M_TARGET": int(m2m_target), "PRICE_DIV": int(divisor_of(bt) or 100),
                   "PASSIVE_MAX_MODS": int(passive_max_mods), "MAX_TRIES": int(max_tries),
                   **{f"TOKEN{n}": 0 for n in range(3, 7)}}                   # legs 3-6 unused: token 0 = not subscribed
        print(f"\n{STRATEGY}: {legs['symbol']} {legs['opt']} spread, {qty} lot(s) x {lot or '?'}, user {user}, expiry {legs['expiry']}")
        print(f"   reference {legs['ref']:.2f} from {legs['ref_from']}; nearest strike {legs['atm_strike']:g}")
        print(f"   LEG 1  BUY  {legs['buy_strike']:g} {legs['opt']}  token {bt}  at {('%g' % buy_px) if buy_px else 'no tick yet'}  (anchor: passive at the bid)")
        print(f"   LEG 2  SELL {legs['sell_strike']:g} {legs['opt']}  token {st}  at {('%g' % sell_px) if sell_px else 'no tick yet'}  (hedge: crossed for leg 1's fills)")
        print(f"   net {('%+.2f' % net) if net is not None else '?'} -- "
              + ("unknown" if net is None else ("a CREDIT spread" if net > 0 else "a DEBIT spread"))
              + f";  M2M_LIMIT {int(m2m_limit)}  M2M_TARGET {int(m2m_target)} (rupees, 0 = off)")
        print(f"   subscribe: {payload}")
        if dry:
            print("   dry=True: nothing was sent.\n")
            return legs
        if user not in started:
            nats_connect(user=user, client=STRATEGY)
            registry_connect()
            algo_start(user, STRATEGY)
            nats_send(True, client=STRATEGY)
            started.add(user)
        pf_track(STRATEGY, [bt], slots=100)
        start_trade_listener()
        slot = _slots.get(bt, 0)
        _slots[bt] = slot + 1
        a = pf_assign(STRATEGY, bt, bt, name=f"{legs['symbol']} {legs['opt']} spread", slot=slot)
        if not a:
            print("   no portfolio could be assigned -- nothing sent\n")
            return None
        pos = dict(legs, pf=a["pf"], user=user, qty=qty, lot=lot, payload=payload, at=datetime.now(IST),
                   net={bt: 0, st: 0}, cash={bt: 0.0, st: 0.0}, limit=int(m2m_limit), target=int(m2m_target), closing=False)
        state["pos"] = pos
        print(f"   PF {a['pf']}: subscribing\n")
        svc().send(a["pf"], "subscribe", payload, user=user, client=STRATEGY).add_done_callback(done_print(f"subscribe PF {a['pf']}"))
        return pos

    # ---- fills ------------------------------------------------------------------------------------------------------------------------
    def on_trade(update, is_replay):
        ch = update.added(["PF", "token", "buy_sell", "fill_quantity", "fill_price", "original_volume"])
        if ch is None:
            return
        for wire_pf, tok, bs, qty, px, ovol in zip(ch["PF"], ch["token"], ch["buy_sell"], ch["fill_quantity"], ch["fill_price"],
                                                    ch["original_volume"]):
            try:                                                # never let one row kill the listener
                pos = state["pos"]
                if pos is None:
                    continue
                pf = int(wire_pf) - pos["user"] * PF_PER_USER
                tok = int(tok)
                if pf != pos["pf"] or tok not in pos["net"]:
                    continue
                q, p, buy = int(qty), float(px), int(bs) == 1
                pos["net"][tok] += q if buy else -q
                pos["cash"][tok] += (-q if buy else q) * p
                leg = "LEG 1 (buy)" if tok == pos["buy_token"] else "LEG 2 (sell)"
                div = divisor_of(tok) or 1
                print(f"{STRATEGY}: FILL {leg} {'bought' if buy else 'sold'} {q} qty at {p / div:g} (order {int(ovol or 0)}) -> "
                      f"long {pos['net'][pos['buy_token']]} / short {-pos['net'][pos['sell_token']]} qty")
                if -pos["net"][pos["sell_token"]] > pos["net"][pos["buy_token"]]:
                    print(f"{STRATEGY}: *** the SHORT is bigger than the LONG ({-pos['net'][pos['sell_token']]} vs "
                          f"{pos['net'][pos['buy_token']]}) -- the plugin's hedge rule did not hold. Close it: spread_close() ***")
                if pos["closing"] and all(v == 0 for v in pos["net"].values()):
                    realised = sum(pos["cash"][t] / (divisor_of(t) or 1) for t in pos["cash"])
                    print(f"{STRATEGY}: both legs flat, realised {realised:+,.0f} rupees. spread_stop() to unsubscribe, or "
                          f"spread_stop() then spread(...) for another.")
            except Exception as e:
                print(f"{STRATEGY}: a fill row could not be handled ({e!r}); the listener is kept alive")

    def start_trade_listener():
        if listeners["trade"] is not None:
            return listeners["trade"]
        table = globals().get("orders_trade")
        if table is None:
            print(f"{STRATEGY}: orders_trade is not in this session -- the fills cannot be seen. Start the order services first.")
            return None
        try:
            from deephaven.table_listener import listen
            old = current().shared.setdefault("trade_handles", {}).pop(STRATEGY, None)
            if old is not None:
                old.stop()
            listeners["trade"] = listen(table, on_trade, do_replay=False)
            current().shared["trade_handles"][STRATEGY] = listeners["trade"]
            print(f"{STRATEGY}: following orders_trade")
        except Exception as e:
            print(f"{STRATEGY}: could not follow orders_trade ({e})")
        return listeners["trade"]

    # ---- by hand ----------------------------------------------------------------------------------------------------------------------
    def spread_status():
        pos = state["pos"]
        if pos is None:
            print(f"{STRATEGY}: nothing open. spread(\"NIFTY\", \"PE\", buy_off=-1, sell_off=+1, dry=True) to see what it would send.")
            return
        bt, st = pos["buy_token"], pos["sell_token"]
        lot = pos["lot"] or 1
        now_b, now_s = feed_price(bt), feed_price(st)
        m2m = None
        if now_b and now_s:
            m2m = (sum(pos["cash"][t] / (divisor_of(t) or 1) for t in pos["cash"])
                   + pos["net"][bt] * now_b + pos["net"][st] * now_s)
        print(f"{STRATEGY}: {pos['symbol']} {pos['opt']} PF {pos['pf']}, {pos['qty']} lot(s), user {pos['user']}, fired {pos['at']:%H:%M:%S}"
              + (", CLOSING" if pos["closing"] else ""))
        print(f"   LEG 1  BUY  {pos['buy_strike']:g}  filled {pos['net'][bt] / lot:g} lot(s)  now {('%g' % now_b) if now_b else '?'}")
        print(f"   LEG 2  SELL {pos['sell_strike']:g}  filled {-pos['net'][st] / lot:g} lot(s)  now {('%g' % now_s) if now_s else '?'}")
        print(f"   M2M about {format(m2m, '+,.0f') if m2m is not None else '?'} rupees (LTP; the plugin marks at bid/ask)  "
              f"M2M_LIMIT {pos['limit']}  M2M_TARGET {pos['target']}")

    def spread_limits(limit, target=None):
        """Pause -> apply M2M_LIMIT (and M2M_TARGET if given) -> UnPause, on the open spread's portfolio."""
        pos = state["pos"]
        if pos is None:
            print(f"{STRATEGY}: nothing open")
            return
        payload = {"M2M_LIMIT": int(limit)}
        if target is not None:
            payload["M2M_TARGET"] = int(target)

        async def job(call):
            r = None
            for cmd, pl in (("pause_unpause", {"Action": "Pause"}), ("apply", payload), ("pause_unpause", {"Action": "UnPause"})):
                r = await call(cmd, pl)
                print(f"{STRATEGY}: PF {pos['pf']} {cmd} {pl} {'ok' if getattr(r, 'ok', False) else 'FAILED: ' + str(getattr(r, 'status', r))}")
                if not getattr(r, "ok", False):
                    return r
            return r
        pos["limit"] = int(limit)
        if target is not None:
            pos["target"] = int(target)
        svc().submit(pos["pf"], job, user=pos["user"], client=STRATEGY, label="m2m")

    def spread_close():
        pos = state["pos"]
        if pos is None:
            print(f"{STRATEGY}: nothing open")
            return
        pos["closing"] = True
        print(f"{STRATEGY}: squareup PF {pos['pf']} -- the plugin buys the short back first, then sells the long")
        svc().squareup(pos["pf"], user=pos["user"], client=STRATEGY).add_done_callback(done_print(f"squareup PF {pos['pf']}"))

    def spread_stop(wait_s=60):
        pos = state["pos"]
        if pos is not None:
            if any(v != 0 for v in pos["net"].values()) and not pos["closing"]:
                spread_close()
            end = time.time() + wait_s
            while time.time() < end and any(v != 0 for v in pos["net"].values()):
                time.sleep(1.0)
            if any(v != 0 for v in pos["net"].values()):
                print(f"{STRATEGY}: *** still not flat after {wait_s}s (long {pos['net'][pos['buy_token']]}, short "
                      f"{-pos['net'][pos['sell_token']]} qty) -- check the engine; unsubscribing anyway ***")
            fut = svc().send(pos["pf"], "unsubscribe", pos["payload"], user=pos["user"], client=STRATEGY)
            fut.add_done_callback(done_print(f"unsubscribe PF {pos['pf']}"))
            time.sleep(2.0)
            state["pos"] = None
        if listeners["trade"] is not None:
            listeners["trade"].stop()
            listeners["trade"] = None
        for u in list(started):
            try:
                algo_stop(STRATEGY, unsubscribe=False, pause=False)
            except Exception as e:
                print(f"{STRATEGY}: algo_stop for user {u} said {e}")
        started.clear()
        print(f"{STRATEGY}: stopped. Nothing is listening and sending is off.")

    g = globals()
    g["spread"], g["spread_status"], g["spread_limits"] = spread, spread_status, spread_limits
    g["spread_close"], g["spread_stop"] = spread_close, spread_stop
    print("\nMultiCross spread test ready. ALWAYS START WITH dry=True:\n"
          "    spread(\"NIFTY\", \"PE\", buy_off=-1, sell_off=+1, qty=1, user=3, m2m_limit=-500, dry=True)   put CREDIT spread (23's shape)\n"
          "    spread(\"NIFTY\", \"CE\", buy_off=+1, sell_off=+3, qty=1, user=3, m2m_limit=-500, dry=True)   bull call DEBIT spread (19's shape)\n"
          "then the same call with dry=False.  spread_status()  spread_limits(-200)  spread_close()  spread_stop()\n"
          "LEG 1 (buy) is the anchor, worked passively; LEG 2 (sell) is crossed only for what leg 1 has filled.\n")


run_spread_order_test()
