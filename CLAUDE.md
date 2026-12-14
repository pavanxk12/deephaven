# Working in this repo

`algo` is one library serving two exchanges. The market is a **runtime switch**
(`install(ns, "NSE" | "US")`), never a build-time one. Two wheels exist for provenance and an
independent deploy cadence, not because the code differs — anything that must behave differently
per market is gated on `app.market.code` where it lives.

---

## Hard rules

**1. Never change a pinned `FROM ghcr.io/deephaven/server…` line.** Not while editing a Dockerfile
for a wheel, not in passing. Moving the pin is a separate, deliberately tested change. See
[DEPLOY.md](DEPLOY.md).

**2. Never run `docker build` or `docker compose build`.** DevOps does that, on the box. This repo's
job ends at the wheel in `deploy/ALGO/`.

**3. Spread / limit-order / chase work is US-only** — scripts `08`, `14`, `20`, `24`, `26`. Do not
port it to the India scripts. When touching shared code (`bridge.py`, `automation.py`, `strategies.py`), check the India side for side effects before shipping.

**4. Orders go out in LOTS. The unit fills come back in is NOT a constant — measure it.**
This has now bitten us three times, in every direction.

| | order `QTY` | `orders_trade.fill_quantity` |
|---|---|---|
| India (CrossOrder) | **lots** | **exchange qty** — 1 NIFTY lot = 65, consistently |
| US (LimitOrder) | **lots** | **lots** (owner, 2026-12-14; it was "either" on 2026-12-08, below) |

On 2026-12-08 the US engine on 150 gave both answers in the same tool, same `qty=1`, on **adjacent
SPXW strikes**:

```
token 11656   1 lot ordered -> original_volume 100   fill_quantity 100     counting QUANTITY
token 11655   1 lot ordered -> original_volume   1   fill_quantity   1     counting LOTS
```

Both have lot size 100, so **`master.opt["lot"]` cannot tell you which it is.** Assuming lots sent a
close for 100 lots against a 1-lot position; assuming quantity would size that second close at
`1 // 100 = 0` and leave it silently open.

**Owner, 2026-12-14: the US engine reports fills in LOTS (1 sent, 1 back); the 2026-12-08 behaviour below does not recur.** So US
money is lots × LotSize × price: `tables.with_lots` multiplies turnover, M2M and P&L by the contract's lot size, and the Monitor applies
it on the US market (India's fills are already exchange quantity, so no multiplier there). Scripts 24/27 still measure the factor
(it comes out as 1) and still clamp their closes; both are cheap and stay until removed on purpose.

The history, and why the scripts measure: **derive the factor per portfolio from the engine's own echo:** you ordered N lots,
`original_volume` is what the exchange received, `original_volume / N` is the factor, and
`fill_quantity` is in those units. That is `learn_unit()` in `24`/`26`; it runs on each portfolio's
first fill, before the fill is used. Default the factor to 1 when unknown — that under-states what is
open rather than multiplying an order — **and clamp every closing order to the lots ordered as well.**
Two guards, because one of them has already failed.

The lot size is still needed — for cash risk, and as a cross-check on the measured factor — but it is
**not** the divisor.

Lot sizes: NIFTY **65**, SPXW **100** — but **never hardcode them.** Read `LotSize` from
`master.opt["lot"]` (`CONTRACT_COLUMNS` in `algo/core/config.py`; US does not override the key).
Note `app.master` **is** the `MasterData`, not the `Master` plugin. Return `0`, not `1`, when the lot
size is unknown, so "unknown" stays distinguishable from "lot size 1".

**5. Never read a live table from inside a table listener.** `to_pandas`/snapshotting a refreshing
table from the update-processing thread raises `Previous values requested or inconsistent`, and
**Deephaven then drops the listener** — so every later update is silently lost. `exec_ctx` supplies
the query context but does not make it legal. Inside a listener use cached tick state, or the
values already in the update chunk. Wrap each row of a fill listener in `try/except` so one bad row
cannot kill it.

**6. Prices in `orders_trade` and the feed are raw.** Divide by the contract's own divisor
(`master.divisor_of`, 100 for NSE, 10000 for US options). `fill_price` is the real execution price;
a pre-trade `feed_price()` snapshot is only a guess and must not be used as the base of a
%-of-entry exit.

---

## No UI in this repo

The operator console lives in a **separate code base**. This repo has the functions and the live tables only: `algo.Monitor`
(`algo/strategy/monitor.py`, started by `day_auto`) publishes `strategy_limits`, `portfolio_states_log`, `pf_by_token` and
**feeds the turnover / M2M limit guard** — without it the limits are not enforced. Do not add `deephaven.ui` code here.
The live table `strategies` (latest row per params section: loaded / running / paused / stopped; history in
`strategies_log`) is written by `algo/strategies.py` itself.

---

## Strategies are classes

Every live strategy is a class on one of the bases in `algo/strategies.py` and is started with `algo_start("<params section>")`:

| base | closes by | scripts |
|---|---|---|
| `IndiaStrategy` | `algo_stop` squares up + unsubscribes the book | 11, 13, 21, 22 |
| `IndiaSelfClosing` | its own `leave()`, wait flat, unsubscribe with its payloads | 19, 23, 28 |
| `UsStrategy` | its own limit orders (`close_out`), never a squareup | 08, 14, 20, 24, 27 |

The base owns start, stop, the EXIT_AT time exit, exit-all, pause/resume and the status header; a
script's `build()` holds only its own logic and hands the base its hooks with `self.bind(...)`. **Write a new strategy the same
way — never its own stop/status/exit wiring.** Every entry must check `self.may_enter()` (that is what `algo_pause` switches).
**Ticks come only from the shared Hub** (`algo/strategy/hub.py`): `self.follow_ticks(on_tick, columns, feed, FEED_TABLE)` and
`sub.track(token, on)`. **Order tables likewise:** `self.follow_events("orders_trade" | "orders_ack" | "orders_error", fn, columns, table)`.
Never open a strategy's own listener, `input_table` or `where_in` on the feed or an order table; `algo_hub()` shows the timings.
`06`, `17` (plain scripts by design) and `25`, `26` (order-test tools) are not classes.

The engine's shared fields (server, account, algo id; on US also the plugin and MAX_TRIES) live once in the `[engine]` section
of each `params.ini`; a strategy's own `ENGINE` line adds only what is its own and wins on any key it repeats.

---

## Deploying a wheel

Full procedure in **[DEPLOY.md](DEPLOY.md)**. The short form:

```bash
python tools/build_wheels.py us            # or india -> deploy/ALGO/{wheel,VERSION,CHECKSUM}
cd deploy && zip -r ALGO.zip ALGO && cd ..
scp -P 2222 deploy/ALGO.zip ubuntu@192.168.1.150:/home/ubuntu/US/deephaven/
```

On the box, `algo`'s files live in `<stack>/deephaven/ALGO/`, newest wheel only. The Dockerfile
lines DevOps updates — and the **only** ones a wheel release touches:

```dockerfile
COPY ALGO/algo-<VERSION>-py3-none-any.whl /tmp/
RUN python3 -m pip uninstall -y algo \
 && python3 -m pip install --no-cache-dir --force-reinstall --no-deps \
      /tmp/algo-<VERSION>-py3-none-any.whl
```

`uninstall` first because the version scheme changed and an old install can leave files behind;
`--force-reinstall` because pip reads `20261208.1+us` as plain `20261208.1` and would call it
already satisfied; `--no-deps` because the layer above installed them and an image build must not
reach the network.

Then build and start. `--no-deps deephaven` is right only when the rest of the stack is already
running; on a fully stopped box use `docker compose up -d` for everything, and `restart` only when
the image has not changed.

```bash
docker compose build deephaven && docker compose up -d --no-deps deephaven
docker exec algofusion-deephaven python3 -c "import algo; print(algo.build_info())"
```

The market is **not** taken from `ALGO_MARKET` on these boxes: `init.py` calls
`algo.install(globals(), "US")` explicitly. 150 sets no `ALGO_MARKET` at all, and a comment in its
`init.py` claiming the image sets it is stale.

Versioning is `YYYYMMDD.<minor>.MARKET` (`VERSION` → `20261208.1.US`; the wheel carries the PEP 440
form `20261208.1+us`). `CHECKSUM` is the `cksum` line, for proving the wheel survived the transfer.

---

## The boxes

| box | market | stack | notes |
|---|---|---|---|
| 192.168.1.150 | US | `/home/ubuntu/US` (compose at `US/docker-compose.yml`) | pinned `server:43.0` by **tag**. Whole stack **stopped** as of 2026-12-08, and its compose build contexts are relative to a `US/docker/` dir that no longer exists. |
| 192.168.1.131 | US | `/home/ubuntu/Production_Shailendra_Sir/dev-setup` | |
| 192.168.1.130 | India | `/home/pavan/Documents/dev-setup` | pinned by **digest**. Live. |

Reach them with a paramiko script, not plain ssh. **Ask for credentials; never write them into the
repo or into memory files.**

On any box, work like a normal operator: plain temp filenames, cleaned up in the same session; no
`claude`/`anthropic` strings in filenames, comments, backup names or docker tags; no co-author or
"generated with" lines in anything written on a box. Never alter or delete a box's own logs, shell
history or audit records. **Do not change anything on a live box without asking first** — a compose
or Dockerfile edit is inert until a recreate, but it then takes effect on someone else's schedule.

---

## Deephaven versions

As of **2026-12-08** the latest published are `deephaven-server` / `deephaven-core` **43.1**
(2026-11-30) and `deephaven-plugin-ui` **0.44.2** (2026-12-02). The public release notes stop at
v42 (July 2026), so 43.x is newer than the blog documents.

Every Deephaven symbol `algo` uses was checked against both: **nothing in `algo` needs to change.**

| module | symbols | 43.1 |
|---|---|---|
| `deephaven` | `DynamicTableWriter`, `input_table`, `merge`, `new_table`, `agg`, `parquet`, `dtypes` | present |
| `deephaven.dtypes` | `bool_`, `int32`, `int64`, `double`, `string` | present |
| `deephaven.pandas` | `to_pandas`, `to_table` | present |
| `deephaven.table_listener` | `listen` | present |
| `deephaven.execution_context` | `get_exec_ctx` | present |
| `deephaven.time` | `to_j_instant`, `to_j_zdt` | present |
| `deephaven.constants` | `NULL_LONG`, `NULL_DOUBLE` | present |
| `deephaven.column` | `int_col` | present |
| `deephaven.stream.kafka.consumer` | `avro_spec`, `simple_spec`, `consume`, `TableType` | present |
| `deephaven.arrow` | `to_arrow` | present |
| `deephaven.ui` 0.44.2 | none any more (the UI moved to its own code base) | - |

That was a check of the package **source**, not an execution test — this PC has no Java, so
`deephaven-server` cannot boot here. A real test needs Docker: pull the image, install the wheel,
`import algo`.

---

## Tests

```bash
python -m pytest -q
```

**894 pass; 8 fail, and those 8 are pre-existing** — six `06`-era tests in `test_examples.py`, the
tick-exit test in `test_india_fut.py`, and one Postgres backup test. Treat any *other* failure as yours.

`tests/conftest.py` **fakes Deephaven**, so a green suite says nothing about compatibility with a
real Deephaven version. `tests/test_independence.py` enforces the layering: `series` may import
`core` and `data` only.

The live scripts in `examples/live/` are **pasted into a terminal**, not packaged — they are not in
the wheel. `19`, `23`, `24`, `25`, `26`, `27` and `28` have **no tests of their own**; the credit/debit P&L sign
and the roll accounting are the two places a mistake would be silent and expensive.
