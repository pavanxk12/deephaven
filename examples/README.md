# The examples

Written for: you, using the services from the Deephaven terminal. Each file is pasted (or run) in the terminal after `import algo; algo.install(globals(), "NSE")`
(`"US"` on the US box). `algo_help()` lists every function.

## `examples/live/`: the strategies that run

One folder per market, each with its own `params.ini` (one section per strategy, plus a shared `[engine]` section). A live strategy is a **class** on a base in
`algo/strategies.py`; pasting the file starts it (its last line is `algo_start("<section>")`) and every strategy is then controlled the same way:
`algo_status` / `algo_exit` / `algo_pause` / `algo_resume` / `algo_stop("<section>")`. See CLAUDE.md "Strategies are classes".

| script | section | what it is |
|---|---|---|
| `india/11_india_fut_rsi_crossorder.py` | `meanrevert` | stock-futures baskets, 5-minute RSI, basket and own-history filters, CrossOrder |
| `india/13_india_directional_crossorder.py` | `directional` | stock-futures basket, extreme-of-the-day / basket-average / relative / absolute filters |
| `india/21_nifty_500.py` | `nifty_500_directional` | the same idea on NIFTY 500 sub-sector cash equities, with RTURNOVER in place of the straddle V |
| `india/22_india_directional_1min.py` | `directional_1min` | 13 on 1-minute bars |
| `india/19_dip_bounce_call_spread.py` | `dipbounce` | bull call spread after an oversold bounce (MultiCross) |
| `india/23_dip_bounce_put_spread.py` | `dipput` | put credit spread, per-DTE strikes, with the roll (MultiCross) |
| `india/28_straddle_models.py` | `straddle_models` | switches the engine's own STRADDLE module on, one portfolio per model, with a stepped M2M trail |
| `india/06_nifty_rsi_churning.py` | `nifty_churning` | NIFTY option churning on a 5-minute RSI; a plain script, not a class |
| `india/17_nifty_rsi_churning_adaptive.py` | `nifty_churning_adaptive` | NIFTY churning switched by the candles' `di` of the future: one side (PE or CE) at a time on two fixed PFs |
| `india/25_spread_order_test.py` | | an order-test tool, not a strategy |
| `us/08_us_basket_rsi_crossorder.py` | `meanrevert` | US basket, 5-minute RSI, spread-gated LimitOrder entries and exits |
| `us/14_us_directional_crossorder.py` | `directional` | the US version of 13 |
| `us/20_us_directional_1min_scalp_dryrun.py` | `directional_1min_scalp` | a US 1-minute scalp with `DRY_RUN`: signals and exits print, no order is sent |
| `us/24_us_dip_bounce_put_spread.py` | `dipput_us` | SPXW put credit spread, LimitOrder |
| `us/27_spxw_put_butterfly.py` | `fly_us` | SPXW put butterfly, LimitOrder |
| `us/26_spxw_spread_order_test.py` | | an order-test tool, not a strategy |

## `examples/*.py`: the services and the low-level automation API

Plain function calls and plain scripts: no class. They show the services and the bare `algo_start(user, "name")` automation (a book, a bridge and a sending switch).

| file | what it is |
|---|---|
| `00_services.py` | starts the shared services **once** for everyone: master, candles, registry, NATS (users 3 and 4) |
| `01_lookups.py` | look up any contract, and read the latest price and candles |
| `02_manual_trade.py` | a trade by hand: find the option, take a portfolio number, send subscribe / pause / apply / unpause |
| `03_algo_template.py` | an automation as a plain script: your settings, a few functions, two listeners. For a new live strategy use the class form instead |
| `04_nifty_multistrike.py` | NIFTY churning on `N_STRIKES` strikes, 1-minute RSI |
| `05_nifty_sma_cross.py` | NIFTY near-expiry options, the 5 strikes nearest the money, churned when a fast SMA of the future crosses a slow one (needs `candles_start("1min", symbols=["NIFTY"], expiries=1)`) |
| `07_basket_rsi_crossorder.py` | a basket of symbols, 1-minute RSI entry allowed only while the stock sits in the middle of the basket, own target and stop, CrossOrder |
| `10_us_zscore_crossorder.py` | 08 without the RSI: the basket middle filter plus a z-score of the % from the VWAP on 5-minute bars (needs about 64 saved trading days) |
| `12_india_fut_zscore_crossorder.py` | 10 for the NSE stock futures |

`tests/test_examples.py` runs 00 to 05 against fake data and a fake NATS connection; the live scripts are tested as described in CLAUDE.md. None of this has run on a live Deephaven here.

## The order: start once, then every script connects

```
00_services.py      once a day, by one person or at the end of init.py (or day_auto()):  master, candles, registry_start(), nats_start(users=[3, 4]), the Monitor
01, 02              plain calls, any time
a strategy          pasting it starts it; or, for a plain script:  nats_connect(user=..) registry_connect() algo_start(..) ... listeners ... nats_send(True, client="<its name>")
```

* **A script never starts a shared service.** `nats_connect` and `registry_connect` only check that they are up (and that the user may send); they start and change nothing. Any number
  of scripts can start, stop and be re-pasted without disturbing each other.
* **`nats_start` and `registry_start` are safe to call twice** (they do nothing the second time) and refuse to change a running service with other settings; that is `nats_restart`, on
  purpose. A new user is added with `nats_add_user(5)`, no restart.
* **Every strategy starts OFF and switches itself on:** `nats_send(True, client="<name>")`; `nats_send(False, client=...)` stops only that one, `nats_send(False)` is the master switch
  for everyone. A command goes out only when both are on. A typed command (example 02) needs only the master switch.
* **Data is started once too:** `candles_start` restarts the candle table every time it is called, so it is in `00_services.py`, not in a script.
* **Reading is cheap, but not free.** `last_price` and the others make a short-lived filtered table; do not call them on every update. Inside a listener use the update's own data
  (`update.added(...)`), and `show=False` on the lookups.
