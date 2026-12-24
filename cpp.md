# The C++ algod: what each piece does

This is a guide to the `cpp/` folder: the C++ port of the Python `algo` stack. It explains what every service, class and
strategy piece does, how they connect, and which Python file each one replaces. For the porting phases see
[cpp_port_plan.md](cpp_port_plan.md); for writing a strategy plugin step by step see
[cpp/sdk/DEVELOPER_GUIDE.md](cpp/sdk/DEVELOPER_GUIDE.md).

Everything here is plain native C++17 (Linux): no JVM, no Python, no Deephaven client linked in. Builds and tests run in
Docker (`make -C cpp`).

---

## 1. The big picture

```
                market data                                             operator / API
                    |                                                         |
   FeedSource (Kafka / Deephaven / replay CSV)                     StrategyHost: algoStart / algoStop /
                    |  rows -> Ticks                               algoPause / algoExit / algoStatus ...
                    v                                                         |
              FeedPipeline  ------ token -> slot (TokenIds) <---- MasterService (day's contracts)
               |        |                                                     |
               v        v                                                     v
         QuoteTable   CandleBuilder -> CandleAggregator --- closed bars ---> strategies (.so plugins)
        (last quote                                                           |   onBars / onTimer / ...
         per token)  <------------------- quote(token) -------------------    |
                                                                              | assign / activate / subscribe /
                                                                              | pause / squareup / unsubscribe
                                                                              v
                                       AlgoControl -> Bridge -> Book / Registry (StateDB, Postgres)
                                                         |
                                                         v
                                             NatsService (one lane per portfolio)
                                                         |
                                                         v
                                              trading engine (over NATS)
                                                         |
                          replies -> PfStates ----------+------- fills -> StrategyTotals -> Guard -> Limits
                          (what each portfolio is now)            (turnover / M2M; breach = switch OFF / square up)
```

In words:

1. **Market data** comes in as rows, is turned into fixed-size `Tick`s, and updates two things: the **quote table** (the
   latest price of every token) and the **candles** (1-minute bars).
2. **Strategies** are shared libraries (`.so`) loaded by the **StrategyHost**. Each one receives closed bars and timers,
   reads quotes and contract info, and decides when to trade.
3. A strategy does not place exchange orders itself. It sends **portfolio commands** (subscribe, pause, apply, unpause,
   squareup, unsubscribe). The engine's own plugin (CrossOrder, Churning, ...) works the actual orders.
4. Those commands go through the strategy's **Bridge** (which knows the order of steps), the **Book** (which portfolio
   number belongs to which token), and finally the shared **NatsService**, which sends them to the engine.
5. The engine's answers update **PfStates** (what each portfolio is right now), which the strategy and the console both see.
6. The engine's **fills** feed **StrategyTotals**, which computes each strategy's turnover and M2M; the **Guard** enforces
   the risk **Limits** (switch sending off, or square up everything).

---

## 2. Folder map

| Folder | What lives there |
|---|---|
| [cpp/core/](cpp/core/) | Building blocks: config readers, time zones, lock-free rings and seqlocks, Postgres/SQLite state, limits, the plugin/app frame, params.ini |
| [cpp/data/](cpp/data/) | Market data: ticks, feed adapters, token ids, the quote table, candles, the contract master |
| [cpp/comms/](cpp/comms/) | The NATS service that sends portfolio commands to the engine |
| [cpp/strategy/](cpp/strategy/) | Portfolio bookkeeping and the command sequences: Book, Registry, Bridge, AlgoControl, Guard, StrategyTotals |
| [cpp/host/](cpp/host/) | What strategies plug into: StrategyHost (loads and runs them) and ContractApi (contract lookups) |
| [cpp/sdk/](cpp/sdk/) | The only headers a strategy needs: `AlgoSDK.h`, `AlgoStrategies.h`, `AlgoUtil.h`, plus examples and a mock host |
| [cpp/config/](cpp/config/) | `algod.ini` (process settings) and `markets/NSE.ini`, `markets/US.ini` (everything that differs per exchange) |
| [cpp/tools/](cpp/tools/) | Small command-line programs: replay recorded data, dump the master, dump params, check a plugin |
| [cpp/tests/](cpp/tests/) | Unit and end-to-end tests, and parity scripts that compare the C++ output against the real Python code |

---

## 3. Configuration

| File | What it holds |
|---|---|
| [cpp/config/algod.ini](cpp/config/algod.ini) | Which market to run, where the data volume is mounted, how to reach Postgres. The password is never in the file: it is read from the env var named by `password_env`. |
| [cpp/config/markets/NSE.ini](cpp/config/markets/NSE.ini), [US.ini](cpp/config/markets/US.ini) | Everything that differs between exchanges: time zone, holidays, the feed's time format, `price_div` (100 for NSE, 10000 for US), session and trade window, the daily schedule (master at 09:00, candles at 09:14:30 ...), where contracts come from, expense rates (India only). A new exchange is a new `.ini`, not new code. |
| `params.ini` (per market, same file as Python) | One `[section]` per strategy plus a shared `[engine]`. Values are Python literals. Read by [core/params.h](cpp/core/params.h) exactly as `strategies.py load_params` reads it. |

Readers: [core/ini.h](cpp/core/ini.h) is strict (a duplicate or unknown key stops start-up, so a typo can't be silently
ignored); [core/market.h](cpp/core/market.h) turns a market `.ini` into plain values once at start;
[core/process_config.h](cpp/core/process_config.h) reads `algod.ini`.

---

## 4. Core building blocks (`cpp/core/`)

| File | What it does | Python counterpart |
|---|---|---|
| [app.h](cpp/core/app.h) | Owns every running plugin and every published value. Starting a plugin that is already running stops the old one first, so a reload never leaves duplicate threads. | `algo/core/app.py` |
| [plugin.h](cpp/core/plugin.h) | One component (master, candles, NATS service, ...): declares what it needs, builds in `start()`, everything it owns is torn down when stopped. | `algo/core/plugin.py` |
| [event_bus.h](cpp/core/event_bus.h) | Topic → subscribers. When a plugin republishes something (e.g. a new master), everyone following it is told. | `App.on_publish` / `Plugin.follow` |
| [ini.h](cpp/core/ini.h) | Strict INI reader (see section 3). | — |
| [params.h](cpp/core/params.h) | params.ini reader: Python-literal values (`None`, ints, floats, strings, lists, tuples, sets, dicts, `dict(a=1)`), `[engine]` merged into `ENGINE`. Parity-tested against the real Python. | `strategies.py load_params` |
| [market.h](cpp/core/market.h) | One exchange's settings as plain values. | `algo/core/config.py` Market |
| [process_config.h](cpp/core/process_config.h) | `algod.ini`. | `algo/core/pg.py` defaults |
| [tz.h](cpp/core/tz.h) | Time zones from the system tz database, so a zone is just a name in the `.ini`. | `zoneinfo` |
| [sql.h](cpp/core/sql.h) | Tiny SQL seam: the same code runs on Postgres (production) and SQLite (tests). | injectable `connect` in `statedb.py` |
| [statedb.h](cpp/core/statedb.h) | The algo's own Postgres tables: `algo_portfolios` (registry), `algo_pf_map` and `algo_pf_sub` (each book), `algo_limits`. Same names and columns as Python, so Python and C++ can hand state back and forth. | `algo/core/statedb.py` |
| [limits.h](cpp/core/limits.h) | Per-strategy turnover and M2M limits. A breach is **latched**: the strategy stays blocked until the limit is changed. Persisted in `algo_limits`. | `algo/core/limits.py` |
| [pfstate.h](cpp/core/pfstate.h) | What each portfolio is right now (subscribed token, paused, ...) as confirmed by the engine, whoever sent the command. Algos and screens both read and listen to it. | `algo/core/pfstate.py` |
| [seqlock.h](cpp/core/seqlock.h) | One writer, many readers, no locks: the reader retries only if a write overlapped its copy. Used for quotes. | — (new, for speed) |
| [spsc_ring.h](cpp/core/spsc_ring.h) | Single-producer/single-consumer queue between two threads, wait-free. | — |
| [mirror_ring.h](cpp/core/mirror_ring.h) | Broadcast ring in shared memory: one writer, any number of readers in other processes; a slow reader can never slow the writer. | — |

---

## 5. Market data (`cpp/data/`)

### 5.1 Contracts: what exists today

- **[master.h](cpp/data/master.h): `MasterData`.** The day's contracts, loaded from Postgres (`resultset_<yyyymmdd>`) or
  the dated `.db3` file, classified into futures / options / equities / chains, indexed by token. Parity-tested against
  `algo/data/master.py` on a real `.db3` file.
- **[master_service.h](cpp/data/master_service.h): `MasterService`.** The "master" plugin. Builds the master once per
  day (Postgres first, `.db3` fallback, as the market `.ini` says) and publishes two things everyone uses:
  - `master`: an immutable snapshot of all contracts (any thread can read it without a lock);
  - `token_ids`: the day's single token → slot map (see below).
- **[token_ids.h](cpp/data/token_ids.h): `TokenIds`.** Every per-token array in algod (quotes, candles, strategy state) is
  indexed by a small dense number ("slot") instead of the exchange token. This map is created once per day, is
  **append-only** (a token the master didn't know gets the next free slot; nothing is ever renumbered), and lookups never
  take a lock. [token_index.h](cpp/data/token_index.h) is the fast lookup structure underneath.

### 5.2 Ticks: the feed path

- **[tick.h](cpp/data/tick.h): `Tick`.** The one record every feed produces: token, slot, ltp, bid, ask, cumulative
  volume, time, bid/ask quantity, and `di` (5-level depth imbalance of that row). Exactly 64 bytes, prices as integers in
  minor units (paise, or the contract's own divisor), never doubles. `0` means "no value".
- **[feed_source.h](cpp/data/feed_source.h): `FeedSource` and `TextRowAdapter`.** The plug for market data. The adapter
  turns a text row (Kafka `hft.marketdata.fo` / Deephaven `fo_market_data`) into Ticks with the same cleaning rules as
  Python, including the depth imbalance `di = (Σbid qty − Σask qty) / (Σbid qty + Σask qty)`. Swapping the source (a direct
  exchange feed later) means writing one new source; nothing downstream changes.
  - Built today: the adapter and replay from CSV.
  - **Not built yet:** the real `KafkaFeed` (needs librdkafka) and `DhFeed` (needs the Deephaven C++ client).
- **[ltt_parser.h](cpp/data/ltt_parser.h).** Turns the feed's `ltt` text into epoch seconds, using the format from the
  market `.ini`. No `strptime` and no allocation: it reads digits at fixed offsets.
- **[feed_pipeline.h](cpp/data/feed_pipeline.h): `FeedPipeline`.** What every feed delivers to. Per batch: token → slot
  once; update the quote table; pass trades to the candle builder; close finished bars once per batch (the Python rule).

### 5.3 Quotes

- **[quote_table.h](cpp/data/quote_table.h): `QuoteTable`.** The latest state of every token, one 64-byte slot each,
  written by the feed thread and read by anyone (strategies, P&L, the API) without a lock (seqlock, about 20 ns per read).
  A field is replaced only by a usable value: a quote-only tick keeps the last ltp, a tick with no bid keeps the last bid.
  Same idea as the one-row-per-token feed table in Python.

### 5.4 Candles

- **[candle_builder.h](cpp/data/candle_builder.h): `CandleBuilder`.** Applies the Python Candles plugin's rules to each
  batch: only ticks with a trade build candles; a repeat row (same ltt and volume: only the order book moved) builds
  nothing but still adds its `di` to the open bar; after the batch, bars older than `bar_grace_s` close.
- **[candle_aggregator.h](cpp/data/candle_aggregator.h): `CandleAggregator`.** Ticks → OHLC bars of N seconds. Volume is
  the change in cumulative volume; `di` is the sum of every row's depth imbalance over the bar. Flat arrays by slot, no
  allocation after start. A state-for-state port of `algo/data/candles.py`, checked bar for bar by the parity test.

---

## 6. Sending commands to the engine (`cpp/comms/`)

**[nats_service.h](cpp/comms/nats_service.h): `NatsService`.** The one NATS connection that every algo and the UI send
portfolio commands through (port of `algo/comms/nats_service.py`).

- **One lane per portfolio.** Each active (user, portfolio) gets its own worker that runs that portfolio's commands in
  order, while different portfolios run side by side. A job inside a lane can wait for each reply, so a sequence reads top
  to bottom: subscribe → pause → apply → unpause.
- **Commands:** `subscribe`, `unsubscribe`, `pause`, `unpause`, `squareup`, `apply`, `send` (any command), `submit` (a
  multi-step job on one lane), `go` (a workflow across several lanes).
- **Switches, all of which must be ON to send:** the master switch (`on/off`), per user (`userOn/userOff`), per strategy
  (`strategyOn/strategyOff`), per portfolio (`pfOn/pfOff`). `offReason()` says which one blocks.
- **Safety caps:** `max_in_flight` caps requests on the wire; `max_queued` caps waiting commands.
- **Status:** `state()` (`service_down / dry / disconnected / off / on`), `counts()`, `events()`, `pfState()`.
- After every command the engine answers "ok" to, it writes the result to `PfStates`.
- **Transport:** the actual wire is a pluggable interface. Tests use a fake. **The real NATS transport (nats.c) is not
  built yet**, so today nothing reaches a real engine.

---

## 7. Portfolios, sequences and risk (`cpp/strategy/`)

A **portfolio (PF)** is a numbered slot on the engine, `(user, number)`, that trades one token for its whole life.

| Class | What it does | Python counterpart |
|---|---|---|
| [Registry](cpp/strategy/registry.h) | Who owns which portfolio number, per user, and what it is for. Numbers are never reused, and each one is saved to Postgres **before** it is handed out, so two strategies (or a restart) can never get the same number. | `algo/strategy/registry.py` |
| [Book (`Portfolios`)](cpp/strategy/book.h) | One strategy's bookkeeping: which tracked token currently has which PF (`pf_map`), which token each PF trades (`subscribed`), plus session state (paused, live leg, allow switches, cooldowns). The two maps survive a restart (Postgres). `assign()` picks the PF for a signal: the current one, or a new one if the traded token changed (the old one is retired). | `algo/strategy/book.py` |
| [Bridge](cpp/strategy/bridge.h) | Knows the **order of commands** for each workflow, and has the strategy's own send switch (starts OFF). `swap` = [retire old] subscribe, pause, apply, unpause. `retire` = squareup, wait `SQUAREUP_SETTLE_S`, unsubscribe. Also `pauseAll`, `unpauseAll`, `exitAll`, `unsubscribeAll`. A failure leaves the PF paused and rolls the book back. A strategy that closes its own positions registers `onClose`, and then "square up" hands over to it instead of sending the engine's squareup. | `algo/strategy/bridge.py` |
| [AlgoControl](cpp/strategy/algo_control.h) | The per-strategy operator commands, on top of Book and Bridge: `algoStart` (its book + switch, OFF), `algoSendOn/Off`, `algoPause/Unpause`, `algoExit`, `algoUnsubscribe`, `algoStop` (unsubscribe everything, wait, then stop; refused if it can't unsubscribe), plus the `pf_*` helpers (`pfTrack`, `pfAssign`, `pfActivate`, `pfLeg`, `pfMark`, `pfAllowed`, `pfCooling`, `algoPortfolios`). | `algo/automation.py` |
| [StrategyTotals](cpp/strategy/totals.h) | Each strategy's whole-day turnover and M2M from the engine's fills. A repeated fill counts once. The strategy is found from the PF via the registry. India fills are in quantity; US fills are in lots (× lot size). India M2M subtracts expenses per crore from the market `.ini`. | `algo/strategy/monitor.py` + `tables.py` |
| [Guard](cpp/strategy/guard.h) | Enforces the limits with the values from StrategyTotals. **Turnover breached** → that strategy's sending is switched OFF. **M2M breached** → every portfolio of the strategy is paused, squared up and unsubscribed, and sending goes OFF. Changing a limit acts at once if already past it. | `algo/strategy/guard.py` |

---

## 8. Strategies

### 8.1 How a strategy is built

A strategy is a C++ class compiled into its own `.so` file. It includes only the SDK headers, never algod's own code, so
it can be rebuilt and reloaded without rebuilding algod.

- **[sdk/AlgoSDK.h](cpp/sdk/AlgoSDK.h): the contract between algod and a strategy** (ABI version 4; a mismatched plugin
  is refused at load). It defines:
  - the data types (`AlgoQuote`, `AlgoBar`, `AlgoContract`, `AlgoParams`, ...), all fixed size, prices as integers;
  - the **callbacks** algod calls on the strategy (section 8.3);
  - the **host functions** the strategy calls on algod (section 8.4).
- **[sdk/AlgoStrategies.h](cpp/sdk/AlgoStrategies.h): the class layer**, a port of `algo/strategies.py`. Pick one base
  class; it gives the shared lifecycle (start from params, trading window, exit time, stop, pause, status reports), and
  you only write the signal and how a position is closed.
- **[sdk/AlgoUtil.h](cpp/sdk/AlgoUtil.h): indicators.** Rolling windows, SMA, EMA, Wilder RSI, z-score, tick rounding;
  no allocation.

A plugin ends with one line naming each class and its `params.ini` section:

```cpp
ALGO_STRATEGIES(ALGO_CLASS(DipPut, "nifty_bull_put_spread", "india"))
```

### 8.2 The three base classes: they differ in how a position is closed

| Base class | When to use it | What `algo_stop` does |
|---|---|---|
| **`IndiaStrategy`** | India; the engine's plugin manages each position. | Squares up and unsubscribes every portfolio in the book, then stops. |
| **`IndiaSelfClosing`** | India; the strategy subscribes its portfolios itself. | Calls `leave()` on each open position (its own squareup), waits until flat (polling, up to `CLOSE_WAIT_S`), then `releaseAll()` unsubscribes each one, then stops. |
| **`UsStrategy`** | US; closes with its own limit orders, never the engine's squareup. | `closeOut()`: `beforeClose()` drops anything half-done, `leave()` arms each exit, `pump()` works them until flat or `CLOSE_WAIT_S`, then `releaseRemaining()` unsubscribes; stops without the engine squareup. |

What you write in a strategy:

| Method | Required? | Purpose |
|---|---|---|
| `build()` | yes | Read settings with `P()` and set up the signal and order logic. |
| `onBars()` | yes | React to closed bars (the signal). |
| `positions()` | usually | List the keys of open positions (used by stop, exit and status). |
| `leave(key, why)` | self-closing / US | Close one position with the strategy's own exit. |
| `releaseAll()` / `releaseRemaining()` | self-closing / US | Unsubscribe the portfolios it holds. |
| `beforeClose()`, `pump()`, `hurryExits()` | US | Drop half-done work, work exits one pass, bring exit deadlines forward. |
| `label`, `report`, `headline`, `positionInfo`, `pendingExits`, `orders` | optional | Text for `algo_status`, `algo_pfs` and `algo_orders`. |

What the base class gives you:

| Helper | Purpose |
|---|---|
| `P()` | The strategy's params.ini section (with `[engine]` merged). |
| `inWindow()`, `pastExit()` | Inside `WINDOW` / `WINDOW_START`–`WINDOW_END` and before `EXIT_AT`? |
| `mayEnter()` | False once paused or stopping. Check it before every entry. |
| `later(seconds, fn)`, `cancelTimer`, `cancelTimers` | Timers on the strategy's own thread (what Python did with `time.sleep`). |
| `count(key)`, `say(text)` | Signal counters for `algo_counts`; a message the operator sees. |
| `stop()`, `exitPositions(which)`, `pause()`, `resume()`, `summary()` | The lifecycle actions the operator commands call. |
| `onTeardown(fn)` | Cleanup run at stop, after the close. |
| automatic `EXIT_AT` | At that time the strategy closes everything its own way and stops, once. |

### 8.3 Callbacks: algod → strategy

All callbacks of one strategy instance run on that instance's own thread, one at a time, so a strategy needs no locks.

| Callback | When |
|---|---|
| `onStart(settings)` | Once, after loading; the base class reads the window and exit settings, then calls `build()`. |
| `onBars(batch)` | Closed candles. |
| `onQuotes(...)` | Quote updates for tokens given to `watchQuotes()` *(not wired yet)*. |
| `onAnalytics(minute)` | The analytics it asked for are ready *(not wired yet)*. |
| `onPfState(state)` | A confirmed change to one of its portfolios. |
| `onCommandResult(result)` | The engine's answer to a queued command. |
| `onTimer()` | A timer fired (the base class routes it to your `later()` callbacks). |
| `onSendingChanged(on)` | Its switch or the master switch flipped. |
| `onSettingsUpdate(settings)` | Live settings changed. |
| `onStopRequest`, `onExitRequest`, `onCloseAll`, `onHaltRequest`, `onPauseRequest`, `onResumeRequest` | Operator commands, routed by the base class to stop / exit / close / pause / resume. |
| `onReport(what, ...)` | Text for `algo_status`, `algo_pfs`, `algo_orders`, `algo_counts`. |
| `onStop()` | Last call before the instance is destroyed. |

### 8.4 Host functions: strategy → algod

| Group | Functions |
|---|---|
| Contracts (answered by [ContractApi](cpp/host/contract_api.h) from the master) | `find(name)` (exact: token, symbol or full option name), `find_fut(underlying, expiry_index)`, `find_spot`, `find_opt(underlying, expiry, CE/PE, strike)`, `info(token)`, `expiries`, `strikes`, `nearest` (N strikes nearest a price), `moneyness` (ATM / OTM / ITM by steps), `step_strike` (next or previous strike) |
| Market data | `quote(token)` (lock-free read of the quote table). *Not wired yet:* `bars`, `day_bars`, `watch_quotes`. |
| Analytics | *Not wired yet:* `want`, `analytics`, `absolute`, `relative`, `basket`. |
| Book (portfolio per signal) | `track`, `assign` (pick the PF), `activate` (send [retire old] subscribe, pause, apply, unpause), `leg`, `mark`, `allowed`, `cooling` |
| Direct commands (single-order style) | `new_pf`, `subscribe`, `apply`, `pause`, `unpause`, `squareup`, `unsubscribe`, `pf_state` |
| Switches and lifecycle | `sending`, `send_on`, `stop_self(unsubscribe, pause)`, `close_done` |
| Utilities | `timer`, `log`, `event`, `set_var` (shown in status), `clock_ns`, `minute_of_day`, `seconds_of_day`, `today`, `user`, `name` |

Every command returns at once: `QUEUED` with a job id, or the reason it was refused (`OFF`, `BLOCKED`, `FULL`,
`NOT_ALLOWED`, `COOLING`, `INVALID`, `NOT_FOUND`, `NO_SERVICE`). The engine's answer arrives later in `onCommandResult`
(`OK`, `TIMEOUT`, `ENGINE_ERROR`, ...). A `TIMEOUT` is never re-sent automatically, because the engine may have acted.

### 8.5 StrategyHost: running strategies (`cpp/host/`)

**[strategy_host.h](cpp/host/strategy_host.h): `StrategyHost`** loads strategy `.so` files and runs the operator's
commands on them. It is the port of the session functions of `algo/strategies.py`.

| Command | What it does |
|---|---|
| `algoStart(name, overrides, send)` | Reads `[name]` from params.ini (+ `[engine]` + overrides), creates its book and send switch from `USER` / `STRATEGY` / `PF_START` / `ADD_QTY` / ..., builds the class, starts it, switches it ON (or leaves it OFF with `send=false`). A copy already running is stopped first. `algoStartList` starts several. |
| `algoStop(name)` / `algoStop()` | Stops one strategy (or all) the way its base class closes (section 8.2). |
| `algoReload` | Stop and start again with fresh params. |
| `algoExit(name, which)` | Close one position or all with the strategy's own exit; the strategy keeps running. |
| `algoPause` / `algoResume` | No new entries / entries allowed again (open positions are still managed). |
| `algoUnpause` | Unpause its portfolios on the engine. |
| `algoList`, `algoStatus`, `algoPfs`, `algoOrders`, `algoCounts`, `algoParams` | Read-only views: running strategies, status lines, portfolios, working orders, signal counters, effective params. |

How it runs: each strategy instance has its own worker thread and timer; a control thread carries out `stop_self`; a reap
thread waits for command replies and delivers them as `onCommandResult`; closed bars reach every strategy through
`deliverBars()`.

### 8.6 Example strategies (`cpp/sdk/examples/`)

| Example | What it shows |
|---|---|
| [NiftySmaCross](cpp/sdk/examples/NiftySmaCross/NiftySmaCross.cpp) | Port of `examples/05_nifty_sma_cross.py`. Fast/slow SMA cross on the NIFTY future → CALLs or PUTs on the N strikes nearest the money, through the book (`assign` + `activate`); the engine's Churning plugin works the orders. |
| [BasketRsiSingle](cpp/sdk/examples/BasketRsiSingle/BasketRsiSingle.cpp) | Port of `examples/07_basket_rsi_crossorder.py`. One-minute RSI on basket members filtered by % from open and VWAP; a new portfolio per trade with one subscribe (single-order style), its own target and stop. Needs analytics, which aren't wired yet. |
| [Lifecycle](cpp/sdk/examples/Lifecycle/LifecycleStrategies.cpp) | Three tiny strategies, one per base class (`demo_india`, `demo_self`, `demo_us`), used by the tests to check start, stop, exit, pause, resume and the time exit. |

[sdk/tests/mock_host.cpp](cpp/sdk/tests/mock_host.cpp) loads a strategy `.so` the way algod does, with a fake host, so a
strategy can be tested on its own. [tools/check_plugin.sh](cpp/tools/check_plugin.sh) checks that a plugin exports only
the factory symbols and has no writable global data.

---

## 9. Tools and tests

| Program | Purpose |
|---|---|
| [tools/candles_replay](cpp/tools/candles_replay.cpp) | Replays a recorded CSV of feed rows through the real feed path and writes the bars (and final quotes). |
| [tools/master_dump](cpp/tools/master_dump.cpp), [master_build](cpp/tools/master_build.cpp) | Load and print a day's contracts from `.db3` or Postgres. |
| [tools/params_dump](cpp/tools/params_dump.cpp) | Prints how C++ reads a params.ini section, as JSON. |
| [tests/test_core.cpp](cpp/tests/test_core.cpp) | Unit tests: INI, time zones, LTT, token index, rings, seqlock, state DB, limits, registry, book, bridge, NATS service, guard, totals, AlgoControl. |
| [tests/test_feed.cpp](cpp/tests/test_feed.cpp) | Ticks, the row adapter, quote table (with concurrent readers), pipeline. |
| [tests/test_strategies.cpp](cpp/tests/test_strategies.cpp) | End to end: params.ini → StrategyHost → the three demo strategies → the commands on a fake NATS wire, and every `algo_*` command. |
| [tests/parity/](cpp/tests/parity/) | Run the real Python code and the C++ on the same input and compare: candles (bar for bar), master (needs a real `.db3`), params.ini (every section plus a corpus of tricky literals). |

Main make targets: `make -C cpp` (build everything), `test`, `test-feed`, `test-strategies`, `tsan` / `tsan-feed`
(thread sanitizer), `sdk-test`, `parity`, `master-parity`, `params-parity`.

---

## 10. What is not built yet

The pieces above are built and tested against fakes and recorded data. What's missing before algod can trade live:

| Missing piece | Effect today |
|---|---|
| **An `algod` main program** | Only tests and tools have a `main`. Nothing yet wires master + feed + host + NATS into one running process. |
| **Real NATS transport** (nats.c) | Commands only reach the fake wire in tests. |
| **Real feeds:** `KafkaFeed` (librdkafka) or `DhFeed` (Deephaven C++ client) | Market data only comes from replayed CSVs. |
| **Fills reader** (orders_trade) | StrategyTotals and the Guard only get fills in tests, so limits aren't enforced live. |
| **Series and history (port plan Phase 4)** | `bars`, `day_bars`, `watch_quotes`, `want`/`analytics`/`absolute`/`relative`, `basket` return nothing. |
| **The real strategy scripts** | Only the examples are ported; the production strategies from `algo/` still need porting onto the base classes. |
| **API / UI publishing** | No HTTP or Deephaven tables for the console yet. |

---

## 11. Python → C++ quick map

| Python | C++ |
|---|---|
| `algo/core/app.py`, `plugin.py` | [core/app.h](cpp/core/app.h), [core/plugin.h](cpp/core/plugin.h), [core/event_bus.h](cpp/core/event_bus.h) |
| `algo/core/config.py` (Market) | [config/markets/*.ini](cpp/config/markets/) + [core/market.h](cpp/core/market.h) |
| `algo/core/statedb.py`, `limits.py`, `pfstate.py` | [core/statedb.h](cpp/core/statedb.h), [core/limits.h](cpp/core/limits.h), [core/pfstate.h](cpp/core/pfstate.h) |
| `algo/data/master.py` | [data/master.h](cpp/data/master.h), [data/master_service.h](cpp/data/master_service.h) |
| `algo/data/candles.py` | [data/candle_builder.h](cpp/data/candle_builder.h), [data/candle_aggregator.h](cpp/data/candle_aggregator.h) |
| the feed table (one row per token) | [data/quote_table.h](cpp/data/quote_table.h) |
| `algo/comms/nats_service.py` | [comms/nats_service.h](cpp/comms/nats_service.h) |
| `algo/strategy/registry.py`, `book.py`, `bridge.py`, `guard.py` | [strategy/registry.h](cpp/strategy/registry.h), [book.h](cpp/strategy/book.h), [bridge.h](cpp/strategy/bridge.h), [guard.h](cpp/strategy/guard.h) |
| `algo/strategy/monitor.py` + `tables.py` (limit side) | [strategy/totals.h](cpp/strategy/totals.h) |
| `algo/automation.py` | [strategy/algo_control.h](cpp/strategy/algo_control.h) |
| `algo/strategies.py` (classes) | [sdk/AlgoStrategies.h](cpp/sdk/AlgoStrategies.h) |
| `algo/strategies.py` (`algo_start`, `algo_stop`, ...) | [host/strategy_host.h](cpp/host/strategy_host.h) |
| `algo/lookup.py` | [host/contract_api.h](cpp/host/contract_api.h) |
| `algo/series/*` (straddle, absolute, relative) | not ported yet |
