# Technical overview: what runs, how it is wired, how a signal becomes an order

Written for: an engineer who has to understand, operate or extend the whole stack. Nothing here has been run on a live Deephaven yet;
what is verified is the logic, by tests with fakes (475 passing), and that is said where it matters (section 12).

---

## 1. The whole picture

Everything runs **inside one Deephaven session** (one Python process in the Deephaven container) plus **one real NATS server** outside it.
The package `algo` is a wheel installed in that session. The session holds a small number of long-lived pieces ("plugins"); your trading
scripts (algos) are plain Python pasted into the same session and call plain functions.

```
 exchange feed ──► fo_market_data (ticking table, one row per token: ltp, ltt, volume ...)      [Deephaven, from your feed]
                        │ listener
                        ▼
   contract file ─► MASTER ──► CANDLES ──► table `candles`  ─────────────┬──► STRADDLE ──► `straddle_series`
   (.db3, daily)    (lookups)   (bars)      (closed bars only)           │
                        │                                                ├──► END OF DAY ──► parquet files (+ .meta.json)
                        │                                                └──► your algo scripts (watch("candles", fn))
                        ▼
              lookups: contract, strikes, last_price ...   (plain functions, read-only)

   your algo script ── algo_start(user, "name") ─► its own BOOK + BRIDGE ─┐
        pf_assign()  = BOOK picks the portfolio number (REGISTRY keeps it, unique per user)
        pf_activate()= BRIDGE queues: [retire old] subscribe, pause, apply, unpause  ──► NATS SERVICE ──► NATS server ──► order bridge (C++/other)
                                                                                         │ (one service for everybody)
   console (UI) ── click a row, then Pause / Square up / Subscribe ───────────────────────┘
                                                                                         │ every confirmed command
                                                                                         ▼
                                                                  SHARED PORTFOLIO STATE (algo.core.pfstate)  ──► read by algos AND the console
   order/trade/ack tables from the bridge (strategy_events, orders_trade, orders_ack) ──► CONSOLE: one window per strategy
```

Three rules hold the design together:

1. **Services are independent.** None imports another one (a test reads every import line and fails if one is added). They find each other
   *by name in the `App`* only when needed. If one stops or is busy, the others carry on (section 9).
2. **Algos are plain functions and scripts**, not classes of the package. The package gives infrastructure only: master, candles, straddle,
   end of day, NATS, registry/book/bridge, console. Indicators, signals and sizing are written in the algo script.
3. **One place for each fact.** Contract data in the master; bars in `candles`; commands only through the NATS service; portfolio identity in the
   registry; what the commands did in the shared portfolio state.

---

## 2. What is running (and on what thread)

| piece | what it is | started by | thread | published tables |
|---|---|---|---|---|
| **App** | one per session: the running plugins, the published tables, `app.shared` (objects that must outlive a plugin restart) | `algo.install(globals(), "NSE")` | - | - |
| **master** | parses the day's contract `.db3` once (cached as a pickle), builds the lookups | `master_build("NSE")` | caller's | `master` (dict) |
| **candles** | turns the live feed into closed bars | `candles_start("1min", ...)` | Deephaven's listener thread (no own thread) | `candles` |
| **straddle** | V / D straddle series per underlying and expiry, from candles | `straddle_start(0)` | one sampler thread `algo-straddle` + candle listener | `straddle_series` |
| **eod** | saves whole tables to Parquet once a day | `eod_auto()` (or `eod_save()` now) | one thread `algo-eod` | files, `candles_hist`... on load |
| **schedule** | starts the day by itself and closes it: master, candles, registry, NATS, monitor at set times; at the close saves the candles and straddle tables, then stops the straddle and candles | `day_auto()` | one thread `algo-schedule` | none of its own (it starts the others) |
| **registry** | the portfolio registry: (user, number) -> strategy, name, owner | `registry_start()` | caller's (a small file append) | `portfolio_registry`, `portfolio_registry_log` |
| **nats** | the ONE command service | `nats_start(ip, port, users=[...])` | one asyncio loop thread `algo-nats` | `cmd_queue_automated`, `nats_events`, `portfolio_state_log` |
| **monitor** | the limit guard's feed and the live tables a UI reads | `app.run(algo.Monitor())` | table listeners on the Deephaven update thread | `strategy_limits`, `strategy_limits_log`, `portfolio_states_log`, `pf_by_token` |
| **absolute / relative** | the history service behind `absolute()` and `relative()`: one `AbsoluteService` per session (kept in `app.shared`), a 200 MB LRU cache of per-(symbol, day) arrays, `ParquetSource` for the saved day files, and readers for today's `candles` and `straddle_series` tables (each read is kept while the table has the same row count, see "Today's rows" below) | first call of `absolute()` / `relative()` / `absolute_warm()` | none of its own: it runs on the caller's thread (the terminal, or a candle listener that holds the terminal's query context) | none |
| **per algo**: `<name>_book`, `<name>_bridge`, `<name>` | what `algo_start` creates for one automation | your script | none of their own (the bridge uses the NATS loop) | - |

Plain functions (not plugins) read the master and candles: `contract`, `strikes`, `nearest_strikes`, `last_price`, `last_candles` (`algo/lookup.py`).

`algo_status()` lists what is running; `algo_help()` lists every function by service.

---

### Start-up at container start

The India host's `init.py` ends with a guarded block that runs the start-up sequence (install, master from Postgres or the file, candles, registry, NATS, console) each time the Deephaven
container starts; see `run.md` section 0 for what that means for the day. The single-order strategy (`07_basket_rsi_crossorder.py`) is started by one `subscribe` per trade on a new
portfolio with `"strategyname": "single"` and closed with `squareup`: the engine's plugin reads its parameters once per portfolio.

## 3. The plugin framework (`algo/core`)

* `App` (`app.py`): `plugins` (name -> running plugin), `tables` (published), `shared`, `ns` (the session globals, so a published table is also a
  variable in the IDE). `app.run(plugin)` first stops a running plugin of the same name, so **a re-paste never leaves a duplicate listener behind**.
* `Plugin` (`plugin.py`): `requires = (...)` names other plugins it needs (a clear message if one is missing: *"straddle needs ['candles']. Call
  candles_start() first."*); `start()` builds its output; `listen(table, fn)` for table listeners and `spawn(fn)` for threads, **both stopped for
  you** when the plugin stops; `follow("candles", cb)` = "call me when another plugin republishes this table" (how the straddle notices a candle
  restart); `on_stop()` for cleanup.
* `config.py`: `Market` (NSE / US: timezone, price scale, session times, file formats, feed table name) and `Paths` (where state, cache, EOD and the
  market data live). `FIRST_PF = 1001`, the first portfolio number.
* `pfstate.py`: the shared portfolio state (section 8). `files.py`: safe atomic writes (temp file + rename, retrying a briefly locked rename).
  `nulls.py`, `timeframe.py`, `log.py`: small helpers.
* `algo.install(globals(), "NSE")` builds the `App` and puts the plain functions of `api.py` into the session.

Start-up order (each step needs the ones before it; calling out of order prints what to call first):

```
algo.install(globals(), "NSE")      the App and the functions
master_build("NSE")                 contract master            (needs the .db3 in /data/fo_market_data)
candles_start("1min")               needs master and the live table fo_market_data
straddle_start(0)                   needs master + candles                (optional)
eod_auto()                          needs candles / straddle              (optional)
registry_start()                    portfolio numbers                     (once)
nats_start("192.168.1.130", 4222, users=[3, 4])   the command service     (once)
app.run(algo.Monitor())             needs master + registry (+ the orders_trade table)
--- then, per algo script ---
nats_connect(user=, client=) ; registry_connect() ; algo_start(user, "name") ; ... listeners ... ; nats_send(True, client="name")
```

"Start once, connect many": `nats_start` and `registry_start` are safe to call twice (second call does nothing and refuses to change a running
service with other settings; that is `nats_restart` on purpose). A script only **connects** (`nats_connect`, `registry_connect` check that the
service is up and the user may send; they start and change nothing).

---

## 4. The data path: feed -> candles -> everything derived

**Feed.** `fo_market_data` is a Deephaven table with one row per token holding the last value (`ltp`, `ltt` last trade time, `volume`). It is your table; the
code assumes `ltp` is in the exchange's minor unit (NSE: paise) and applies the multiplier (default `1/price_div`; or each contract's own `Divisor`).

**Master** (`algo/data/master.py`). Reads the day's `.db3` (refuses the other market's file), keeps dictionaries token -> symbol, divisor, tick, expiry,
strike ...; `tokens_for(symbols, kind, expiries)` selects instruments. Cached as a pickle keyed by file name, mtime and size. About 17 MB retained for all NSE.

**Candles** (`algo/data/candles.py`). The listener gets each batch of changed feed rows; numpy cleans and scales the batch in one pass (drops NaN, inf,
null, zero or negative prices, negative volume, unparseable times); a `CandleAggregator` keeps one open bar per token (~230 B) and emits **only closed
bars** after a 10 s grace, on epoch-aligned buckets (30s / 1min / 5min / 15min). A bar is written as one row of numbers to a `DynamicTableWriter`; the
`Symbol` text is joined from a small static table, not stored per row. Row = `Minute, Symbol, token, Open, High, Low, Close, Volume, CVD` = 64 bytes.
A quiet token produces no row for that bar (no forward fill). Starting in the middle of a minute starts at the next full bar. Options to bound memory:
`symbols=`, `kind="FUT"|"OPT"|"EQ"`, `expiries=1` (about 1.8 GB/day for everything on 1-minute bars; 0.7 GB with `expiries=1`; 14 MB futures only; a
size estimate is logged at start). `candles_start` again restarts the table empty and **republishes** it; whoever `follow`s it moves to the new table.

`CVD` is the day-anchored cumulative volume delta: a running tick-rule total of `ltq` (the size of each individual trade) per token, added when a
trade prints above the previous trade's price, subtracted when it prints below, credited to the last known direction when it prints unchanged.
It exists because the feed's own `tbq`/`tsq` (total buy/sell quantity) report 0 on this feed, so there is no real buy/sell tag to use instead.
It is computed inline in the same per-tick state machine that already tracks OHLC (no new listener, no new table), and is naturally anchored to the
day because a fresh `Candles` instance is built each morning by `day_auto` -- there is no separate reset.

**Straddle** (`algo/series/straddle.py`). For each underlying and expiry it uses the future that goes with that expiry (nearest future on or after it;
spot if no future exists, e.g. US) and builds V / D series from the candles of the future and the options, one point per minute (per candle if candles
are larger). Backfills from existing candles, then runs live (listener + sampler thread). Restarts itself when candles restart.

**End of day** (`algo/data/store.py`). `eod_save()` writes whole tables (all rows and columns plus a `Date` column) to Parquet with a `.meta.json`, via a
temporary file renamed on completion (a crash never leaves half a file or damages yesterday's). `eod_auto()` does it daily 5 minutes after the close;
`eod_load()` brings files back as tables. By default it snapshots first (briefly one extra copy of the table in memory).

**Algos and candles.** `watch("candles", fn)` (in `algo/automation.py`) listens to the `candles` table **and follows it** across restarts; `fn(update,
is_replay)` gets each batch of newly closed candles. `last_candles(x, n)` seeds an indicator from today's history. Any time frame at or above the candle size is
the algo's own roll-up. The indicator (e.g. Wilder RSI) is computed in the script (`examples/03_algo_template.py`).

---

## 5. The command path: signal -> portfolio -> NATS -> bridge

### 5.1 Identity: registry and book

* A **portfolio** is identified by **(user, number)**. The same number under two users is two portfolios; a user never gets a number twice.
  Numbers start at **1001** (`FIRST_PF`) unless an algo gives `pf_start`.
* **Registry** (`algo/strategy/registry.py`): the Postgres table `algo_portfolios` when `ALGO_STATE_STORE=postgres` (see "State in Postgres" below), else the append-only JSONL file `portfolio_registry.json` in the state folder. For each (user, number) it
  remembers `owner` (the book), `algo` (the strategy), `name` (what it trades), `created`, `note`. `allocate/create` reserve a number *before* returning it.
  Tables `portfolio_registry` (current record) and `portfolio_registry_log` (every change).
* **Book** (`algo/strategy/book.py`): one per automation (`<name>_book`). It decides *which portfolio an instrument and option map to*:
  none yet -> a new number from the registry; same option -> the same portfolio; another option -> a **new** portfolio and the old one is reported as
  `old_pf` (to retire). The algo never picks a number. State kept: `pf_map` (instrument -> pf, file), `subscribed` (pf -> option, file), caps, paused,
  live leg, allow flags, last failure. Slots: `instrument*100 + slot` lets one instrument have several portfolios (multi-strike).
  Old files can be adopted (`algo_start(..., map_file=, sub_file=)`); clashes are reported, wrong-format files are refused, never overwritten.

### 5.2 Your script

```python
algo_start(USER, STRATEGY, pf_start=1001)       # registers: its own book + bridge + sending switch, starts OFF; opens its console window
pf_track(STRATEGY, [future], slots=N)           # find the portfolios it had before a restart
watch("candles", on_candle)                     # your listener
a = pf_assign(STRATEGY, future, option, name="NIFTY", slot=k)   # the BOOK picks the number; None while OFF or while unticked on the console
pf_activate(a, "CALL", params)                  # the BRIDGE queues the sequence; returns at once
nats_send(True, client=STRATEGY)                # last line: switch this automation on
```

`params` (ival, jval, sval, trp, ranges ...) come from **your** code (`order_params` in the examples): sizing is strategy logic.

### 5.3 Bridge (`algo/strategy/bridge.py`)

One per algo (`<name>_bridge`); it holds **no connection**. It knows the *order of commands* and gives the NATS service a workflow:

```
swap(pf, option, params):   [retire old: pause -> (squareup) -> (unsubscribe)]   then   subscribe (if new) -> pause -> apply (maxqty = cap + add_qty) -> unpause
```

Any step that is not `ok` stops the sequence, leaves the portfolio **paused**, rolls the book's bookkeeping back, sets a cooldown (`pf_cooling`) and writes a
`swap failed` row to `nats_events`. Each bridge is one **client** of the service with **its own send switch** (starts OFF).

### 5.4 NATS service (`algo/comms/nats_service.py`) — the only thing that talks to NATS

* **One thread, one asyncio loop**, no locks. A **lane per (user, portfolio)** is a bounded FIFO: commands of one portfolio always run in the order
  given (pause, apply, unpause can never overtake each other); different portfolios run side by side. `max_in_flight` (64) caps requests on the wire for all;
  `lane_depth` caps waiting jobs per lane; `max_queued` (5000) caps everything inside. Over a cap the command is refused with status `full`, never silently lost.
* Each command is a NATS request on subject `cmd.hft.<pf>` with `{"Cmd", "Payload", "ReplyId"}`; the payload is stamped with `USERIDENTIFIER`/`user_id` and `SENDER`.
  The answer's `Status` ("ok" or an error) becomes a `Reply(ok, status, ...)`.
* **Never raises to the caller; never resends by itself.** After a timeout it is unknown whether the bridge acted, so the caller sees `timeout` and decides.
  Statuses besides the bridge's own: `timeout, no_responders, disconnected, service_down, off, dry, full, stopped, bad_reply, error, no_user, user_not_allowed, blocked`.
  Every refusal and failure is also a row in `nats_events`; every accepted command is a row in `cmd_queue_automated` (audit).
* **Connection**: if NATS drops, commands fail fast with `disconnected` and the client reconnects about once a second (no restart needed). The first
  connect times out after about 3 s with a clear error. `NatsService` stopped/never started -> `NO_SERVICE` stand-in answers `service_down`: algos and
  console keep working and say what is wrong.
* **Users and blocks**: `nats_start(users=[3,4])` lists who may send (`nats_add_user` adds one live); `nats_block(user=)` / `(user=, pf=)` stops sending for a user
  or one portfolio; blocks live in `app.shared` and **survive a service restart** (a restart that names a user lifts that user's block).
* **Switches**: master (`nats_send(True/False)`) and one per strategy (`nats_send(True/False, client="name")`, the name given to `algo_start`; a name that is not a running strategy is refused). A command goes out only if both are on. Typed commands (`pf_pause(...)`) and the
  console buttons have no client and need only the master switch.
* **Dry run**: `nats_start(dry_run=True)` opens no connection and only logs.

### 5.5 Shared portfolio state (`algo/core/pfstate.py`)

After every command the bridge answers `ok`, the service records it in one shared object (`app.shared["pf_states"]`), **whoever sent it**: per (user, pf)
`option, subscribed, paused, squared, by, cmd, at`. A failed command changes nothing. Each change is a row in `portfolio_state_log`. Listeners are told.

```
 algo command  ──►  NATS service ──ok──►  PfStates  ──►  console (State column of the positions table, toolbar)
 console click ──►  NATS service ──ok──►  PfStates  ──►  the algo's bridge hears it and updates its book:
                                                            pause / resume   -> book.paused; the algo's next order APPLIES but does not unpause (their pause stands)
                                                            square up        -> pf_leg() = None: the slot may start again
                                                            Unsubscribe      -> slot blocked: pf_allowed() False, pf_assign() None, until subscribed again
```

An algo's *own* unsubscribe (retiring a portfolio) never blocks its slot; only the operator's Unsubscribe does. After a Deephaven restart the states start
empty and each book re-adopts what it had subscribed.

---

## 6. The Monitor (`algo/strategy/monitor.py`) — no UI in this repo

The operator console was moved out to its own code base; this repo keeps only the functions and the live tables it reads.
`app.run(algo.Monitor())` (started by `day_auto`) needs the master and the registry and publishes:

* `strategy_limits` (one row per strategy: both limits, turnover and net M2M now, breached or not) and `strategy_limits_log` (every change);
* `portfolio_states_log` (one row per confirmed command, the table form of `PfStates`) and `pf_by_token` (for every contract, the portfolio that trades it, with its strategy).

Trade rows carry `PF = user * 10000 + portfolio number` and are tagged with a `Strategy` joined live from `portfolio_registry`. Query helpers: `algo/strategy/tables.py`.

* **Limits** (`algo/core/limits.py` numbers and latches, `algo/strategy/guard.py` the action): set with `guard_of(app).set_limit(strategy, "turnover" | "m2m", value)` (0 = none).
  The Monitor feeds the guard each strategy's whole-day turnover and net M2M from a server-side table listener on every change. Turnover at/above its limit: that strategy's
  sending switch goes OFF. M2M at/below its limit: its subscribed portfolios are paused, squared up and unsubscribed as operator commands, then its switch goes OFF. Either way a
  row goes to `nats_events` (`cmd = limit`). The breach is **latched**: ON (`nats_send(True, client=...)`) is refused until the limit is set to a value the strategy is no longer
  past. State: `<work>/state/limits.json`. **Without the Monitor running, the limits are not enforced.**

---

## 7. Files and tables

| where | what |
|---|---|
| `/data/fo_market_data/` (read-only mount) | contract `.db3`, `stocks.txt`, `logo.png`, history to load |
| `/data/deephaven/state/` | `portfolio_registry.json`, per-algo `pf_map`/`pf_sub` files, `limits.json` (the state itself; with `ALGO_STATE_STORE=postgres` they are a backup copy of what is in Postgres) |
| `/data/deephaven/cache/` | master pickles |
| `/data/fo_market_data/` (the market-data folder, mounted writable) or your `eod_dir` | `candles_<day>.parquet`, `straddle_<day>.parquet` (+ `.meta.json`) |

Published tables (Deephaven IDE variables): `candles`, `straddle_series`, `portfolio_registry`, `portfolio_registry_log`, `cmd_queue_automated`, `nats_events`,
`portfolio_state_log` (the NATS service's), `strategy_limits`, `strategy_limits_log`, `portfolio_states_log`, `pf_by_token` (the Monitor's), `strategies` / `strategies_log` (every strategy class: loaded, running, paused, stopped); after `eod_load`: `candles_<day>`, `candles_hist`, ...

---

## 8. Memory and CPU

* Candles dominate: **56 B per closed bar row**; ~230 B per instrument for the open bar. Control with `symbols=`, `kind=`, `expiries=`, the bar size.
* Master ~17 MB; registry a few hundred bytes per portfolio (3,000 portfolios load in under a second); shared portfolio state ~100 B each.
* NATS: one thread; queued commands are tiny; bounded by `max_queued`.
* No extra threads for candles (Deephaven's listener thread); straddle and EOD one thread each; NATS one. Measurements are external; the code has no instrumentation.
* **The ceiling is one Python thread.** All Python in the Deephaven process (the candle builder, every strategy's listener, every console callback) shares one lock, so it can use one
  core. Measured on the India host (16 cores, 2026-10-19, all 85,957 instruments): the container used about 110% CPU (one core), the Python thread averaged ~70% and peaked at 100%,
  memory was flat at ~2.9 GiB of a 16 GiB limit, and candle batches took a median of 0.4 to 0.9 s against a 250 ms limit. Cutting the candle instruments (`expiries=1`, `kind="FUT"`)
  is the lever; adding strategies or panels only adds to that thread. Docker's memory figure is the whole process; the Deephaven UI's is only the Java heap in use.

---

## 9. What happens when something breaks

| breaks | effect on the rest |
|---|---|
| **NATS server down / connection lost** | candles, straddle, master, registry untouched; algos keep computing signals; commands return `disconnected`, swaps roll back and retry after the cooldown; reconnects by itself |
| **NATS service stopped** (`nats_stop`) | same, answers `service_down`; restart with `nats_start`, algos need not restart; every algo is OFF again and switches itself on |
| **registry** | only creating a *new* number fails, with a message |
| **candles restarted** | straddle and `watch()` listeners follow the new table; a plain `listen()` would stay on the old, silent one |
| **an algo** | the others do not know it exists |
| **a command times out** | not resent; caller sees `timeout`; look at the bridge before sending again |
| **a bad feed row** | dropped and counted, never stored |
| **Deephaven restarted during the day** | scripts pasted into the terminal are gone (positions in them are no longer known: square them up from the console); a stop that was waiting out `squareup_settle_s` loses its unsubscribe, so those portfolios stay subscribed (flat) in the engine; the candles table starts again, so "open" and "VWAP" mean the restart time; `orders_ack` / `orders_trade` / `orders_error` continue from the committed Kafka offset of group `deephaven-hft` and do not show what was consumed before |
| **the engine's plugin slots are used up** | seen on 130 on 2026-10-22: PFs 31001 to 31032 (32 plugin instances) were created and none after that, while every later `subscribe` was still acknowledged "ok" and nothing reached `orders_ack` / `orders_trade`. The cap is inferred from that pattern, not read from the engine. A portfolio that is squared up but not unsubscribed keeps its slot |

---

## 10. Where each thing lives in the code

```
algo/core/      app.py plugin.py config.py pfstate.py limits.py files.py log.py nulls.py timeframe.py
algo/data/      master.py candles.py store.py symbols.py
algo/series/    straddle.py
algo/comms/     nats_service.py
algo/strategy/  registry.py book.py bridge.py config.py guard.py monitor.py tables.py hub.py
algo/           api.py (functions you type)  automation.py (functions an algo script uses)  lookup.py (contract/price lookups)
examples/       00_services.py .. 10_us_zscore_crossorder.py   (plain scripts; 03/04/06/07/08 compute their own RSI and sizing, 10 a z-score; 07, 08 and 10 keep all their names inside one function)
scripts/        00_install .. 05_start_day.py   (the lines you paste; 05 is the whole start-up, which the India host's init.py also runs at every container start)
tests/          pytest, no Deephaven needed
```
Allowed imports (test-enforced): `core` knows nothing; `data` uses core; `series` core+data; `comms` and the registry core only; `strategy` core+comms+data; `ui` anything.

---

## 10b. History, `absolute()` and `relative()`

Saved days (`candles_<day>`, `straddle_<day>` Parquet files, from `eod_save` and the converters in `tools/`) feed two plain functions that compute on call and keep only a size-limited cache: `absolute(series, level, symbol, n)` compares a symbol with its own past at the same exchange session minute, and `relative(series, level, symbol, basket)` compares it with a basket from `baskets.txt`. Details, formulas, costs and checks: `docs/history_absolute_relative.md`.

---

## 11. Extending it

* **A new algo**: copy `examples/03_algo_template.py`, change `STRATEGY`, `USER`, the signal and the sizing. Nothing in the package changes.
* **A new data service**: a `Plugin` with `requires`, `start()` publishing a table, listeners via `self.listen`; add a function in `api.py`.
* **A new command**: add it in `nats_service.py` (and, if it changes what the console shows, in `pfstate.PfStates.record`).

---

## 12. What is verified and what is not

Verified by tests (fakes for Deephaven tables and the NATS connection; real registry, book, bridge, service logic): candle aggregation and timing, master parsing for NSE
and US files, straddle maths and replay, NATS ordering/caps/errors/reconnect/blocks, registry persistence and uniqueness, the command sequences and their rollbacks,
shared state both ways, the example scripts end to end, Wilder RSI against textbook values, import-direction independence.

**Not verified:** anything on a live Deephaven (query semantics of `natural_join`, `where_in`, listeners, `deephaven.ui` rendering of the console), the real order bridge's
replies, real feed row shapes, the join of the integer `PF` column with the registry (cast to long on both sides), and real memory/CPU numbers (the sizes above are
arithmetic from row sizes). The wheel built from this tree has not been deployed to the dev host.

Since then, on the live India Deephaven (2026-10-19): start-up from `init.py`, the Postgres master, the limits table and its guard, the native positions table with its toolbar,
and orders from `07_basket_rsi_crossorder.py` to the engine have been run. What is still only reasoned about: the toolbar's Unsubscribe for a single-order portfolio (it sends `T1`,
the single-order strategy names its contract `TOKEN`), and the live read of `relative()` for a whole basket under load.

Open items: the subscribe payload defaults are service-wide (a strategy adds its own fields with `algo_start(..., subscribe={...})`); one NATS server per service; the candle
builder is a Python loop (the main CPU cost); `candles_start`/`master_build` are not start-once; the trades-event mapping (contracts, qty, M2M per portfolio) is the next piece.

## State in Postgres (`algo/core/statedb.py`)

With `ALGO_STATE_STORE=postgres` in the Deephaven service's environment, the registry, each strategy's book and the limits live in four small tables of the `algofusion` database
instead of JSON files (created if missing; nothing existing is touched): `algo_portfolios (user_id, pf, owner, name, algo, created, note, updated_at)` primary key (user_id, pf);
`algo_pf_map (book, token, pf)` and `algo_pf_sub (book, pf, option_token)`, where `book` is the book's file name such as `pf_map_nifty_rsi_book.json`; `algo_limits (strategy, turnover, m2m, turnover_hit, m2m_hit, updated_at)`.
The login is the one the contract master uses (`AUTOMATION_DATABASE_URL`, or `ALGO_PG_PASSWORD`; host `postgres`). Each write is one upsert (or one transaction for a book's map) committed before the caller is answered, and a failed write is
raised and undone in memory, so a number is never handed out and then lost. The same change is then also written to the old JSON file as a BACKUP COPY (best effort: a failure there is only logged and never stops a write), and at every start the files are rewritten from the tables, so they always say what Postgres says. A dropped connection is retried once on a new one. If Postgres cannot be reached when the registry, a book or the limits start, they REFUSE to start and say why (starting empty would hand out numbers
already in use); `day_auto` retries the registry step every minute. The first time a table is empty and the old JSON file exists, the file is imported; after that the table is the only source (a file that was changed by hand is overwritten at the next start).
Each server has its own Postgres, so each keeps its own numbers. Without the variable nothing changes: the JSON files are used.

## Expense, net M2M and currency (the console summary)

**Lot size (2026-12-14).** US fills come back in LOTS (owner, 2026-12-14), so on the US market every money figure of `net_positions` and `strategy_totals` -- buy and sell value, turnover, realised, M2M, expense -- is quantity × the contract's lot size × price (`with_lots`, the master's `LotSize` via `lot_table`; a token without one counts 1). Before this fix the US option figures, and so the US turnover and M2M limits, were 100× too small for SPXW. India's fills are exchange quantity: no multiplier. Averages stay a price per unit and quantities stay as reported.

`net_positions` (algo/strategy/tables.py) gives every traded instrument `M2M` = the GROSS result (realised + unrealised), `Expense` and `NetM2M = M2M - Expense`. The summary window shows, in this order: REALISED, UNREALISED, GROSS M2M (their sum), EXPENSE,
NET M2M (gross less expense); the positions table has the same two columns. The expense is rupees per crore (1.0E7) of the value BOUGHT and of the value SOLD, by instrument kind, from `Market.expense_per_crore`:
NSE futures 600 buy / 5,400 sell, options 5,625 / 20,328, equity 200 / 200 (US: none, so no expense tiles). The kind of each instrument comes from the contract master (`kind_table`: its own option, future and equity lists), and only a token the master
does not know falls back to the symbol text ("... CE" / "... PE" option, "... FUT" future; the space matters, RELIANCE is a stock). The M2M limit is checked on the NET M2M (gross less expense) wherever the market has an expense rate (NSE); the limits table column is "M2M (NET)" and the box says "net of expense". On the rupee market the TURNOVER tile and the turnover limit box are shown and typed in LAKHS (1 lakh = 100,000; that display now lives in the separate UI code base), while what is stored and compared is always the rupee amount; every other money figure is the actual amount (not crores or millions), with `Market.currency` (rupee for NSE, `$` for the US, whose turnover stays in dollars). The per-crore rates are only used to work out the expense. The queries were run in a real Deephaven session against hand-computed values.

The console divides every price by ITS contract's own divisor, read from the contract master (the `divisor` column of `resultset_<day>`: US stocks 100, US options 10000, NSE 100), not by one number per market; `Market.price_div` is only the fallback for a token the master does not know. A fill the engine published twice (the CrossOrder plugin's) is counted once (`dedup_fills`: one row per portfolio, order number and fill number).

A fill the engine publishes twice (the CrossOrder plugin's) is counted once: `dedup_fills` keeps one row per (`pf`, `response_order_number`, `fill_number`) before positions, totals and the order book are built. The raw `orders_trade` still holds both rows, and the plugin's own position can still double count.

**Which portfolio belongs to which strategy, and the stop.** The book records every confirmed subscribe of one of its portfolios, whoever sent it (the strategy's own bridge, a script that subscribes by itself such as the CrossOrder scripts, the console, a typed command), in `algo_pf_sub`. If the book has nothing, `Bridge.subscribed_option(pf)` asks the NATS service's record of the confirmed subscribe. `algo_stop(strategy)` and the M2M breach use it: for every subscribed portfolio of that strategy they pause, square up, wait `BridgeConfig.squareup_settle_s` (60 s) and unsubscribe. The wait lets a plugin send and fill its closing order, because the unsubscribe destroys the plugin. `algo_stop` waits up to 10 s for the commands, then stops the automation; the unsubscribes finish in the background, and are lost if Deephaven restarts inside the wait. A portfolio nobody subscribed is left alone.

**Money display.** Amounts in the console keep two decimals when the market's currency is not the rupee (`$`), and are whole numbers for NSE.

## Contract picker, null symbols and speed (`algo/series/absolute.py`)

`absolute("pct", ..., "SBIN FUT", n)` needs, for each of the n earlier days, the contract that was the nearest unexpired future of SBIN on that day. `ParquetSource._futures_of` finds it in the
day file's `Symbol` column. Until 2026-10-22 its cache held 64 answers, but a 68-day look-back over 230 stocks needs about 15,000, so every call read the `Symbol` column of 68 files again:
on 130 that step alone took about 380 ms of the 360 ms a call took; on a PC with the real history, 60 stocks x 68 days: **331 ms per stock before, 0.4 ms after** (first pass 7 ms per stock). Now `_index_of` reads
each file's `Symbol` column once into `{underlying: [its future names]}` (800 files kept) and the answers are cached up to 200,000 (file, spec). Measured live on 130 with the new wheel: z-scores of 209
futures in 2.9 s (about 14 ms each; before about 240 to 360 ms each).

A straddle day file saved before the IV column existed (130's own save of 2026-10-12 had no `IV`) made `ParquetSource.iv` / `iv_many` raise `ArrowInvalid`, which broke `absolute("iv")` for every stock; they now check the file's schema and return "no data" for that day, so the series skips it (measured on 130 with the patched reader: 194 underlyings, 22 days, 2.5 ms per call, warm-up 4.3 s). The wheel built on 2026-10-27 has this fix (in the servers' build folders; live after the image is rebuilt); on 130 the file was moved out of `fo_market_data` meanwhile.

A day file can hold a row with a null `Symbol` (130's own end-of-day save of 2026-10-12 had 1,675 of them, tokens the master did not know). `month_contract` used to raise `TypeError` on it, which made
`absolute_warm` and every later `absolute()` fail; it now skips names that are not text. Scripts 11 and 12 also wrap `month_contract` themselves when they are pasted (once), so they work
on a wheel that does not have the fix yet.

### Today's rows are read once per change (2026-10-27)

`relative()` and `absolute()` read TODAY from the live `candles` and `straddle_series` tables at every call (the history comes from the 200 MB cache). Measured on 130 from a candle listener, 25 stocks, the six calls a script makes per stock
(`relative` open / VWAP / IV, `absolute` open / VWAP / IV): **255 ms per stock, 6.4 s for the pass**, all on the update-graph thread, so the candle builder, the tick listeners and every other strategy waited behind it. Timing the parts of one
`relative()` call (79 ms): the table read about 25 ms, and **about 50 ms the futures-master lookup** (a pandas filter and sort per stock, done twice per stock: once for the token, once to pin the contract).

`deephaven_readers` now (a) remembers the master lookup per (stock, day), and (b) keeps each read of `candles` / `straddle_series` while the table has the same number of rows (`size_cached`; both tables are written by a `DynamicTableWriter`, rows are only
appended, a restart makes a new table object, which the cache treats as a different table). A basket read made by `relative()` is also the answer for one of its stocks in `absolute()` at the same row count; without it `absolute()` reads on its own. Nothing is started: still plain functions, no thread, no listener.
Same live data, old code and patched code side by side on 130 (750 results compared, 0 different): `relative` open 85 ms to 5 ms, VWAP 84 to 4, IV 32 to 3; `absolute` open 22 to 0.8, VWAP 20 to 0.8, IV 16 to 0.4; **a pass of 25 stocks 6.5 s to 0.35 s**. The first call after each new candle batch still pays one read per basket.
The wheel with this is on the three servers' build folders (backup `*.bak_20261027`); the running containers have it only after their images are rebuilt. Not measured on 131 (US cash symbols have no master lookup, so the gain there is the table reads only).

## India stock-futures scripts (`examples/11_*`, `12_*`)

11 is 08 and 12 is 10 for the NSE. The universe is every stock future in the master that has not expired (index futures NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50 left out; 232 on 2026-10-22),
dealt one by one into `N_BASKETS = 4` baskets (`fut_1` .. `fut_4`, 58 each). A basket entry is `"SBIN FUT"`: the nearest unexpired future, on each day, so `relative()` ranks today's nearest futures
against each other and `absolute()` compares a future with the nearest future of each earlier day (open and VWAP are taken from the same contract of that day, so a roll does not add the calendar
spread). The trade goes to `contract("SBIN")`, the nearest future. 11 seeds its RSI from the last `HIST_DAYS` saved days, picking each day's nearest future by expiry (`future_names`); a stock's RSI can
show one jump on the morning it rolls. History needs the futures in the saved candle files: on 130 the converted GDFL futures (`history/india_futures_2026` and `..._aug_oct` on the PC,
2026-01-01 to 2026-10-16, copied into `fo_market_data`) plus the server's own saved days; 2026-07-31, 2026-10-19 and the exchange holidays have no file.

**Time exit.** In 08, 10, 11 and 12 `EXIT_AT` now starts the same stop as `algo_stop` (in its own thread, once): pause and squareup every portfolio, unsubscribe after `squareup_settle_s`, stop the
listener. It refuses while sending is OFF (it prints that; run `<strategy>_stop()` by hand). Take-profit, stop-loss and the z-exit send `squareup` for that portfolio. Each trade uses a new portfolio and the engine keeps one plugin instance per subscribed portfolio
until it is unsubscribed, so (given the engine finding in section 9) a squareup alone leaves the slot used and the slots ran out after about 32 trades (seen twice on 130 on 2026-10-22: from the 33rd
entry on, the script printed trades that never reached the engine). All four scripts (08, 10, 11, 12) now **release** the portfolio: `UNSUB_AFTER_S` (60) seconds after an exit is confirmed they send
`unsubscribe` for it (the same command `algo_stop` uses), and `MAX_PORTFOLIOS` (28) stops new entries while the script holds that many portfolios (open positions plus closed ones waiting for their
unsubscribe); a blocked entry is not remembered as "traded in this zone", so the next signal tries again. Two scripts running together share the engine's slots, so their limits must add up to less
than the cap. A release waiting in its timer is lost if Deephaven restarts (the stop at the end of the day still unsubscribes everything). Not yet run against the live engine; the tests check the
command sequence (subscribe, squareup, unsubscribe) and the limit.

**Entries seen on 2026-10-22.** The z-score script (`Z_ENTRY = 3.0`) made no entry: the largest |z| of 209 futures was 1.74 (99th percentile 1.69), and an entry also needs the future's % from open and from
VWAP in the middle 50% of its basket, which works against a 3-sigma move. How many entries a setting would give has not been measured over the saved days.

## Compose and servers

`docker-compose.yml` on 130 adds `ALGO_STATE_STORE: "postgres"` and mounts `fo_market_data` writable (no `:ro`) so the end-of-day save can write there. 131 also sets `ALGO_MARKET=US` and `ALGO_NATS_IP`;
104 sets `ALGO_NATS_IP`. The compose files are not in this repository. The day timer (`day_auto`) is started from `init.py`, not from the compose file; `day_auto(stop=True)` switches it off until the next restart.

## Benchmarking every service and strategy — to be built, starting now

**Status.** Today only two things are measured: the candle batch time (`SLOW_BATCH_MS`, one log line a minute when a batch exceeds 250 ms, no percentiles) and the NATS service's counters (the
bridge log line: sent / ok / failed / timeout / dropped, waiting, last ms). Everything below is to be added. From now on **every new service or strategy ships with its own timing hook and a
baseline number in this file, and the baseline is re-run on each wheel release** (DEPLOY.md), so a slowdown is seen when it is introduced and not months later.

**Two views, both needed.** All Python runs on one thread under the GIL (section 8), so a per-service breakdown alone can look fine while the shared Deephaven update thread falls behind
its 250 ms budget: every table in the update cycle waits for the slowest batch. So measure (1) the shared thread and (2) each service and strategy, and read them together.

**Method.**

* `time.perf_counter_ns()` around the hot paths. Report **p50, p95 and p99 and the max**, never only the average: a candle batch of 0.4 to 0.9 s hides in a mean.
* **Wall time and CPU time separately** (`time.thread_time_ns()` beside the wall clock): the difference is time spent waiting, for the GIL, the network or another listener. A slow
  callback that is mostly waiting is a different problem from one that is mostly computing.
* The hooks must cost almost nothing on the update thread: one `perf_counter_ns()` pair and a write into a fixed-size ring buffer (no allocation, no table read, no formatting), with
  the percentiles computed off the hot path. An off switch (an environment variable) so a hook can be disabled if it ever shows up in its own numbers.
* Publish the results as a live table (`bench`: name, count, p50, p95, p99, max, window) from a worker thread every few seconds, the same way the other live tables are made, so they can
  be read in the IDE and saved with the end-of-day files.

**1. Shared and thread-level numbers (do these first).**

| What | Numbers |
|---|---|
| Update thread, per batch | time in the listener's decode and enqueue, time in direct listener callbacks on the update thread, time blocked behind other work (wall minus CPU) |
| Candle batch (`fo_market_data` -> candles) | processing ms against the 250 ms budget (India host, all 85,957 instruments: median 0.4 to 0.9 s), input rows changed per batch, closed bars emitted per batch |
| Process and memory | container CPU %, Python thread CPU % (the India host averaged about 70%, peaking at 100%), RSS and heap growth over the session, row counts of `candles`, `straddle_series`, `orders_trade`, `orders_ack`, `orders_error` |

**2. Per-service and per-strategy numbers.**

| Service | Numbers |
|---|---|
| `algo.Hub` (once built), event path | per-strategy queue depth, oldest-item age (lag), replay and dedup time, quarantine trigger count and the time to flatten |
| `algo.Hub`, filter and health | time to update the filter table when keys change, per-table staleness age (`feed_health`) |
| `algo.Hub`, price path (only if the optional price cache is built) | conflation ratio (raw rows in against dirty tokens notified), Tick build and swap time, worker callback duration |
| NATS service and bridges | round-trip ms per command type (subscribe, pause, apply, unpause, squareup, unsubscribe), queue depth and `max_in_flight` use, counts by status (ok, timeout, full, disconnected, blocked, no_responders, bad_reply) |
| Each strategy | signal and listener callback ms, active portfolio count against `MAX_PORTFOLIOS` and the engine's plugin-slot use |
| `absolute()` / `relative()` | call ms, split into `size_cached` hits (same row count), live table reads after a new batch, and master / Parquet lookups |
| Registry, `PfStates`, Monitor, EOD | Postgres upsert and transaction ms and the retry and error count (when `ALGO_STATE_STORE=postgres`), `PfStates` notification time, the Monitor's limit-evaluation time, `eod_save()` duration and file size |

**Baseline 1: the update graph on 130, read from its own log (2026-12-14).** Deephaven's `PeriodicUpdateGraph` already logs the update graph's cycle time every second, so a first update-thread
baseline costs nothing and needs no hook: `docker logs --since 4h algofusion-deephaven | grep 'Update Graph Processor cycleTime'`. Taken 08:54 to 12:48 IST (market open), the deployed wheel
`20261211.1+india` (the old console and its joins live, the `dipput` and `straddle_models` strategies running, all 92,488 instruments in the candles), container at 21% CPU and 4.5 of 16 GiB:

| 12,767 cycles | ms |
|---|---|
| mean / p50 | 52.4 / 48.9 |
| p95 / p99 / p99.9 | 70.7 / 95.3 / 161.9 |
| max | 3,611.7 (12:03 IST); 2 cycles over a second in all (the other: 1,101 at 10:21 IST) |
| cycles over 100 / 250 / 500 / 1000 ms | 94 / 6 / 4 / 2 |

So the update thread used about 5% of its one-second cycle on a normal minute, and the candle path logged **no** slow-batch warning (over 250 ms) in those 4 hours. The few long cycles
(the worst 3.6 s at 12:03, 1.1 s at 10:21, 0.93 s at 11:44, all IST) have not been attributed to anything yet; finding what ran then is the first job for the hooks below. This is one morning on one
host: the 2026-10-19 figure above was measured with a different load, and neither number says what a busier day or more strategies will do.

**Order of work.**

1. Add the timing hooks to the hot paths first, before any Hub code: the candle batch handler (keep `SLOW_BATCH_MS`, add the percentiles), the strategies' `orders_*` and tick listeners, and
   the NATS command calls (the service already times each request; keep its numbers and add the percentiles).
2. Run a **baseline pass on a representative tick and candle load** and record p50, p95 and p99 for update-thread decode against callback time, and for the candle batch. That answers whether
   decode, or fan-out across the listeners, is actually using the budget. Write the baseline (date, host, load) into this file.
3. Only then decide how much of the Hub below is justified; its Step 0 is this baseline.
4. After that, every strategy and service added gets its row in the tables above and a baseline of its own.

## Cheaper price joins in `algo/strategy/tables.py` — measured on 130, approach 1+2 built

**What is there now.** `net_positions` and `strategy_totals` each end in their own `natural_join(feed.view(["TokenL = (long) token", "ltp"]), on="TokenL", joins="LtpRaw = ltp")`: a handful of
traded tokens on the left, the **whole price feed on the right** (37,439 tokens on the India host). Each of those joins, and the `(long) token` view under it, is a separate node in the update
graph, and the right side's every tick is processed by it even though almost none of those tokens is traded. Only `strategy_totals` is used in this repo now (the Monitor, which feeds the
limit guard); `net_positions` and `order_book` are the separate UI's queries and would add their own join per window.

**Better approaches, to try in this order.**

1. **Pre-filter the feed before joining.** Narrow `fo_market_data` to the tokens that actually appear in the trades (`TokenL`) with a `where_in` on the traded-token set, and join against that, so
   unrelated tick updates across the other tokens never reach the position joins. The filter node still looks at each tick, but cheaply (a set lookup) and before the `(long) token` formula
   and the join.
2. **One shared joined table.** Do the join **once** on a narrow price view (token + ltp only, for the traded tokens), and derive every per-strategy and per-window view and every `agg_by`
   total from that single node, instead of each view calling `natural_join(fo_market_data, ...)` itself. The cost then stays flat however many views or windows read the prices.
3. **Throttle the display.** The risk side (the limit guard's M2M) must stay live. Figures that are only shown (a UI's M2M and totals) do not need every tick: use `snapshot_when` on a
   periodic trigger table (for example once a second), so the update thread recomputes them on a timer instead of on every tick.
4. **`multi_join` for several lookups on the same keys.** Where a query joins more than one reference table on the same key (`symbols`, `kinds`, `divisors`, the feed), one `multi_join` replaces
   the chain of separate joins.

**Measured on 130, 2026-12-14, market open** (wheel `20261211.1+india`: the old console live with these same queries). Each variant was built in the live session
from a separate client on the console's own tables, for one 60 s interval of Deephaven's update-performance log each, with **six consumers** (three copies of
`net_positions` + `strategy_totals`, as three windows would have). The feed had 37,461 tokens and about 10,200 modified rows a second; 36 tokens were traded.
The cost is the engine's own `UsageNanos` of the nodes each variant created:

| variant | nodes | update work | feed rows processed |
|---|---|---|---|
| A: as the code was (every consumer joins the whole feed) | 17 | **22.4 ms/s** (each feed join 3.4 to 3.8 ms/s) | 69,788/s |
| B: approaches 1 + 2 (the feed narrowed to the traded tokens once, shared) | 14 | **1.05 ms/s** (the one filter node 0.52 ms/s; each join behind it 5 to 20 rows/s) | 10,377/s |
| C: B + approach 3 (`snapshot_when` once a second) | 21 | **1.36 ms/s** | 10,672/s |

* **B is 21 times cheaper than A** and stays flat as consumers are added: only the one filter node reads the whole feed.
* **C did not help here**: with 36 traded tokens the work behind the filter is already tiny, and the snapshot adds about 0.3 ms/s. It would matter only for much
  heavier display queries. Approach 4 (`multi_join`) was not measured.
* In absolute terms the saving is about 20 ms of work a second (about 2% of a core), against a live cycle of about 49 ms at the median: worth having, not urgent.
* Only the cost was compared, not the rows each variant produced; B gives the same answers by construction (the joins only ever used traded tokens' prices).

**Built: approach 1 + 2.** `tables.traded_feed(trades, feed)` is the feed narrowed to the traded tokens by one live `where_in` (a newly traded token joins the
set by itself); the Monitor builds it once and passes it to `strategy_totals`. A UI should pass the same narrowed table to `net_positions` and anything else
that prices positions, instead of the whole feed.

**Lesson from running the test on a live session.** Dropping the Python references to a test table does NOT stop it: Deephaven keeps an abandoned ticking
table updating until the JVM collects it. The 18 test joins were still running (about 24 ms/s) at 13:02:32 IST, after the test, and were expected to go when
the crashed test client's session expired or at a later JVM collection (not confirmed). While they ran, the update-graph cycle went from p50 46.5 / p99 82 ms
to p50 49.5 / p99 151 ms, with one 599 ms cycle. A forced `System.gc()` was not used: this JVM runs G1 with `MaxGCPauseMillis=100` and no
`ExplicitGCInvokesConcurrent`, so it would be a full stop-the-world collection on a live trading session. **Next time: build test tables inside a Deephaven
liveness scope and release the scope at the end, run after the close, and check the performance log afterwards that the test's nodes have stopped.**

## The Hub: one listener per shared table — prices and order tables built (fan-out); per-PF queues and the fills ledger planned

**Status (2026-12-14): built in `algo/strategy/hub.py` — the price path, and a fan-out for `orders_trade`, `orders_ack` and `orders_error`. The per-PF
queues, the replay with de-duplication and the shared fills ledger below are still the plan.** Not yet run on a box.

**Built: the order tables (`EventHub`).** One listener per order table, made on the first `self.follow_events("orders_trade", on_trade, columns, table)`.
Each update is decoded once with the union of the columns asked for, and every subscriber gets **all** its rows through the same `added(cols)` /
`modified(cols)` its own listener used to see: nothing is filtered, merged or dropped, so each strategy still picks out its own portfolios and nets its own
fills exactly as before. `do_replay=False`, as every strategy had. Callbacks run on the listener thread, one after the other; an exception in one, or a column
it asked for that the table lacks, reaches only that strategy. The 10 strategies that read fills (13, 19, 21, 22, 23, 08, 14, 20, 24, 27) use it;
`orders_ack` and `orders_error` have no reader yet, so no listener is opened for them until somebody subscribes. `algo_hub()` shows every hub's timings.
This removes the duplicate listeners and decodes; it deliberately does not change fill accounting (hard rule 4) -- moving `learn_unit()` and the netting
into one ledger is the next step, and it needs a box.

**Built: the price path.** Every live strategy used to build its own token `input_table`, its own `fo_market_data.where_in(keys).where("ltp > 0").view(...)`
(a filter node over the whole feed: 0.52 ms/s each on 130), its own listener and its own key-editing thread. Now one `Hub` per feed owns all of that:

* one `input_table` holding the union of every strategy's tokens (counted: a token stays while anybody follows it), one filtered view with the union of
  the columns asked for (`token`, `ltp`, and `b0p` / `a0p` for the US), one listener, and one worker thread (`hub-tick-keys`) for the key edits;
* a strategy calls `sub = self.follow_ticks(on_tick, columns, feed, FEED_TABLE)` and `sub.track(token, on)`; its `on_tick(update, is_replay)` is
  unchanged, because the hub hands it an object with the same `added(cols)` / `modified(cols)` holding only its own tokens;
* callbacks still run on the update thread, one after the other, exactly as each strategy's own listener did: moving them to worker threads (the design
  below) changes the strategies' timing and is left until it can be tried on a box. One strategy's exception is printed and does not reach the others;
* a strategy that starts following a token somebody already follows gets the cached last tick with the next update (no new row would come otherwise);
* `hub.price(token)` is the latest `Tick(ltp, bid, ask, ts, seq)` from any thread; `algo_hub()` prints the decode and per-strategy callback timings
  (p50 / p95 / p99 / max), the benchmarking hooks this service ships with.

All 11 live strategy classes (11, 13, 19, 21, 22, 23, 08, 14, 20, 24, 27) follow their ticks through it; 25 and 26 (order-test tools) keep their own.
Expected saving on 130 from the measurement above: about 0.5 ms/s per strategy beyond the first, plus a thread and an input table each; small, as
the measured update-graph headroom already showed. The cost case for the order-table path below still waits for profiling.

**The plan, as designed:** the rest of this section. Where it says "not built", read: not built for the order tables. Items marked **[verify on a box]** have not been checked: this PC has no Java, so no
Deephaven behaviour can be tested here.

**The problem.** Every strategy reads the same Kafka-fed tables. Each strategy opens its own listeners (about four listener sites per script, plus a tick worker thread and an `orders_trade`
retry timer), so the same `orders_trade` chunk is decoded once per strategy, and each US script carries its own copy of the fill accounting (`lots_filled`, `learn_unit`, duplicate-fill
handling). It is not polling (Deephaven pushes updates), but all of that Python runs on the one update thread (section 8). On 2026-10-19, with every instrument in the candles, candle batches took a
median of 0.4 to 0.9 s against the 250 ms `SLOW_BATCH_MS` limit in `algo/data/candles.py`; **but the baseline read from 130 on 2026-12-14 (Benchmarking section) shows the update graph at a
median of 49 ms per cycle, with 6 cycles over 250 ms in 12,767, so today the thread has headroom and the duplication is not shown to be a bottleneck.** The duplication has not been profiled
yet; the case for the hub is the duplicated fill code and the per-strategy listener count, and the cost case stands only if profiling shows it. Anything added to that thread must still cost almost nothing.

**Scope decision.** **Candles keep their existing direct listener on `fo_market_data`**: the 250 ms-budgeted candle path does not go behind a new component. The strategies' tick listening on `fo_market_data` was first meant to stay out of the hub until profiling showed it mattered; on the owner's request (2026-12-14) it was moved in anyway (the price path, built, above), since it removes a filter, a listener, an input table and a thread per strategy at little risk. The order tables `orders_trade`, `orders_ack` and `orders_error` (and `strategy_events` if useful) are the hub's next, still planned, part.

**Step 0: measure before building** (the baseline pass in the Benchmarking section above). Time the listener's decode on the update thread separately from the callbacks on the worker threads,
first on today's per-strategy listeners, to know what the duplication really costs. The hub's listener must then stay near zero cost: extract the chunk's columns as NumPy arrays or
plain lists, never build one object per row, and build per-row objects lazily and only for keys somebody subscribed to.

```
Kafka -> Deephaven tables (engine)   orders_trade | orders_ack | orders_error           (fo_market_data and candles: unchanged, outside the hub)
              | one listener each; the engine itself drops rows nobody subscribed to (filter table, below)
              v
        HUB   decode columns once, hand off to worker thread(s) so the update thread returns at once
              EVENTS  trade / ack / error -> one lossless FIFO per subscribing strategy
              FILLS   ledger  wire pf -> net lots, average price, unit factor (computed once; `learn_unit()` lives here)
              HEALTH  age of the last update per table, and each queue's lag   -> table `feed_health`
              v
        strategies   PUSH self.on_trade(pfs, fn) / on_ack / on_error for their own PFs      PULL hub.filled(pf), hub.feed_age()
```

**Events: a lossless ordered FIFO per subscriber.** Every event matters and the order matters, so nothing is conflated or dropped, and the queue is deliberately unbounded (a cap forces a
choice between blocking the update thread and losing a fill). It is watched instead: past a high-water mark (about 10,000 events or 5 s of lag) the hub logs loudly, shows the lag in
`feed_health` and blocks that strategy's entries (the quarantine policy below). Each strategy has its own queue, so a slow one cannot delay the others.

**Ordering and workers.** One event worker to start with. If event workers are ever scaled out, the worker count is **fixed at startup** (no elastic resizing) and an event goes to worker
`hash(wire pf) % N`, where the wire PF is `user * 10000 + pf`. The key is the portfolio, not the strategy, so a portfolio's stream never jumps workers mid-flight, including when a
restarted strategy re-adopts its book. Callbacks run on the workers, never on the update thread, and an exception in one strategy is logged without stopping the worker.

**Idempotent replay: one dedup key per table.** On start the hub replays each table once through the same path as the live stream, so a restart neither loses nor double-counts an event.
`orders_trade`: (PF, order number, fill number), as `dedup_fills` does today. `orders_ack` and `orders_error` need their own explicit key, **not** the trade one. This repo does not define
their columns (they come from `init.py` and Kafka); the natural key is Kafka partition + offset if the tables carry them, otherwise (PF, order number, status/error code, time)
**[verify on a box]**. The key is fixed per table before replay is written.

**The dynamic filter.** The subscribed PFs are an updatable **filter table** (an `input_table` of allowed wire PFs) joined to the source table, so strategies starting and stopping add and
remove keys by editing that table; the `where_in` is never re-bound in a closure. Edits to an input table must not be made from inside a listener (the tick scripts already route them through
a worker thread). What is **not** known yet is atomicity: the expectation is that a filter change takes effect between update cycles, so a chunk is filtered entirely by the old set or entirely
by the new one, never half and half **[verify on a box]**. Until then a strategy must not depend on seeing the very first event after it subscribes: it takes one snapshot of its own PFs on a
worker thread (never in a listener) when it subscribes.

**Quarantine policy: when a strategy's queue crosses the lag threshold.** Entries are blocked first and the queue is **kept and drained, never dropped**. What happens to open positions
depends on the market, because the two markets close differently:

* **India:** if the lag persists beyond a set time (not on a brief spike), the strategy's active portfolios are squared up through the NATS path, which does not depend on the hub: the engine
  closes whatever it holds and needs no fill data. Then the strategy stops.
* **US: no squareup, ever** (hard rule 3 and the owner's rule that the US scripts close only with their own limit orders). A quarantined strategy's fill view is the stale one, and a limit close
  sized from stale fills risks the lots-versus-quantity error of hard rule 4. So: block entries, alarm the operator, and give that one strategy a **fallback direct listener on
  `orders_trade`** (the pre-hub path) so `close_out()` can still size its closing orders from real fills. Closing remains the operator's or the strategy's own `close_out`, not an automatic
  squareup.

**Rules for the hub's code.**

* **CLAUDE.md hard rule 5 applies in full:** never read a live table from inside a table listener. `to_pandas` or any snapshot of a refreshing table on the update-processing thread raises
  `Previous values requested or inconsistent`, and **Deephaven then drops the listener, so every later update is silently lost.** Inside the listener use only the values in the update chunk.
  Snapshots (the subscribe snapshot above) are taken on a worker thread. `exec_ctx` supplies the query context but does not make a read in a listener legal.
* The listener only decodes and puts, and each row is wrapped in try/except so one bad row cannot kill it (the same discipline as a fill listener today). The hub reports health and restarts
  its listener automatically if it is dropped; like `watch()` it follows a table that is restarted.
* A strategy's `stop()` drops its subscriptions, removes its keys from the filter table and discards its queue only after the close-out is finished, so a stopped strategy costs nothing.

**The price cache: built with the price path** (`hub.price(token)`, an immutable `Tick` swapped per token, `seq` and `ts` for "changed?" and "how old?"). Push is not conflated yet: every update's rows go to the strategies that follow them, on the update thread, as before. A strategy that starts following a token another one already follows gets the cached tick with the next update. The candle listener is not touched.

**Order of work.**

0. Step 0 above: measure listener decode time and callback time, on the existing per-strategy listeners.
1. The hub with `orders_trade` only: the event FIFO, replay and de-duplication, the filter table, `feed_health`, the shared fills ledger (so `learn_unit()` lives once).
2. `orders_ack` and `orders_error`, each with its own dedup key; the quarantine policy.
3. Move the strategies over by editing the base classes (`self.on_trade`) and deleting each script's own `start_trade_listener` and fill code, **one script at a time, proved on a box first.
   The safe first one is `examples/live/us/20_us_directional_1min_scalp_dryrun.py`: its `DRY_RUN = True` sends no order, so the fill path can be exercised with no risk.**
4. Only then, if the numbers justify it, the optional price cache.

**Pros.** The order-table cost no longer grows with the number of strategies; fill accounting and `learn_unit()` exist once instead of in every US script; one place shows lag and staleness
and can block entries; fewer threads and one decoded copy in memory; no snapshot of a live table is ever needed in a listener.

**Cons and how they are contained.** One listener failing blinds every strategy at once (wrap each row, publish health, restart the listener automatically, and the US fallback listener
above). A queue hop adds a small delay (negligible at one-minute bars, not free for tick scalping). A stuck subscriber can grow memory (the lag alarm and the entry block are the safety valve;
events are never dropped). Filter edits and the first event after a subscribe depend on update-cycle behaviour that is **[verify on a box]**. The migration touches 12 scripts, of which
`19`, `23`, `24`, `27` and `28` have no tests of their own, so it can only be proven on a box. If strategies ever ran as separate processes this design would not hold; that would need
shared memory or a message bus, a much heavier change.
