"""The headless side of the old operator console: the live tables a UI reads, and the feed that enforces the limits.

    app.run(Monitor())        needs the master and the registry (+ the orders_trade table and the market's feed)

Publishes
    strategy_limits       one live row per strategy: its turnover / M2M limits, where it stands, breached or not
    strategy_limits_log   every change of a limit
    portfolio_states_log  one row per confirmed command on a portfolio (algo.core.pfstate as a table)
    pf_by_token           the portfolio that trades each contract (by token), with its state and strategy

and feeds the guard (Guard.on_values) each strategy's whole-day turnover and net M2M on every change, on the server, so the turnover
and M2M limits are enforced whether or not any UI is open. Set a limit with guard_of(app).set_limit(strategy, "turnover" | "m2m", value).
"""
from __future__ import annotations

from datetime import datetime

from algo.core.config import PF_PER_USER
from algo.core.limits import limits_of
from algo.core.pfstate import pf_states
from algo.core.plugin import Plugin
from algo.strategy import tables as q
from algo.strategy.guard import guard_of


class Monitor(Plugin):
    name = "monitor"

    def __init__(self, trades: str = "orders_trade", pf_per_user: int = PF_PER_USER):
        super().__init__()
        self.trades, self.pf_per_user = trades, pf_per_user
        self.requires = ("master", "registry")
        self._keep: tuple = ()

    def start(self) -> None:
        app = self.app
        smap = q.strategy_map(app.table("portfolio_registry"), self.pf_per_user)       # PF -> strategy, live from the registry
        trades = q.tag(q.dedup_fills(app.table(self.trades)), "PF", smap)             # a fill the engine published twice counts once
        path = f"{app.paths.state}/limits.json"
        feed = q.traded_feed(trades, app.table(app.market.feed))                    # the feed narrowed to the traded tokens, once
        self._keep += (feed,)
        self._limits(smap, trades, feed, limits_of(app.shared, path), guard_of(app, path))
        self._states(smap)
        self.log.info("publishing strategy_limits, strategy_limits_log, portfolio_states_log, pf_by_token; the limit guard is fed")

    def _limits(self, smap, trades, feed, limits, guard) -> None:
        from deephaven import DynamicTableWriter, dtypes as dht, merge
        from deephaven.constants import NULL_DOUBLE
        from deephaven.table_listener import listen
        app, mk = self.app, self.app.market
        writer = DynamicTableWriter({"Strategy": dht.string, "TurnoverLimit": dht.double, "M2MLimit": dht.double,
                                     "TurnoverHit": dht.bool_, "M2MHit": dht.bool_, "Changed": dht.string})

        def record(strategy: str) -> None:
            r = limits.get(strategy)
            writer.write_row(strategy, float(r["turnover"]) if r["turnover"] else NULL_DOUBLE, float(r["m2m"]) if r["m2m"] else NULL_DOUBLE,
                             bool(r["turnover_hit"]), bool(r["m2m_hit"]), datetime.now(mk.zone).strftime("%H:%M:%S"))

        for name in limits.names():                                     # what was saved before this start
            record(name)
        self._undo.append(limits.on_change(record))
        log_tbl = writer.table
        lots = q.lot_table(app.master) if mk.code == "US" else None       # US fills come back in LOTS: money is lots x lot size x price
        totals = q.strategy_totals(trades, feed, mk.price_div, q.divisor_table(app.master), mk.expense_per_crore,
                                   q.kind_table(app.master), lots)     # the M2M limit is checked on the NET M2M
        strategies = merge([smap.view("Strategy"), log_tbl.view("Strategy")]).select_distinct("Strategy")
        app.publish("strategy_limits_log", log_tbl)
        app.publish("strategy_limits", q.limits_view(strategies, log_tbl.last_by("Strategy"), totals))

        def changed(update, is_replay):
            for rows in (update.added(), update.modified()):
                if rows and len(rows.get("Strategy", ())):
                    for strategy, turnover, m2m in zip(rows["Strategy"], rows["Turnover"], rows["M2M"]):
                        guard.on_values(str(strategy), turnover, m2m)

        handle = listen(totals, changed, do_replay=True)
        self._undo.append(handle.stop)
        self._keep += (writer, totals, strategies)

    def _states(self, smap) -> None:
        from deephaven import DynamicTableWriter, dtypes as dht
        from deephaven.constants import NULL_LONG
        states = pf_states(self.app.shared)
        writer = DynamicTableWriter({"User": dht.int64, "PF": dht.int64, "Token": dht.int64, "Subscribed": dht.bool_, "Paused": dht.bool_,
                                     "Squared": dht.bool_, "By": dht.string, "Cmd": dht.string, "AtN": dht.int64})

        def record(user, pf, st) -> None:
            writer.write_row(int(user), int(pf), NULL_LONG if st.option is None else int(st.option), bool(st.subscribed), bool(st.paused),
                             bool(st.squared), str(st.by), str(st.cmd), int(st.at * 1000))

        for user, pf, st in states.items():                             # what is known before this start
            record(user, pf, st)
        self._undo.append(states.on_change(record))
        table = q.pf_by_token(writer.table, smap, self.pf_per_user)
        self.app.publish("portfolio_states_log", writer.table)
        self.app.publish("pf_by_token", table)
        self._keep += (writer, table)
