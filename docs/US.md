# US — what runs, where, and what to watch

One `algo` library serves both exchanges; the market is a runtime switch, not a build.
See [INDIA.md](INDIA.md) for the other side and for what deliberately differs.

Last checked: 2026-12-03.

---

## Boxes

| box | role | access |
|---|---|---|
| **192.168.1.131** | the live US stack | ssh port **2222**, user `ubuntu`; stack at `/home/ubuntu/Production_Shailendra_Sir/dev-setup` |
| 192.168.1.200 | `OrmsBridge` | no credentials held |
| 192.168.1.135 | `InfraNatsBridge` | no credentials held |

## Containers on 131

```
algofusion-deephaven         :10000
algofusion-nats              :4222    :8222 monitoring
algofusion-kafka             :9092-9095
algofusion-schema-registry   :8081
algofusion-postgres          :5432
algofusion-papi              :8080
algofusion-ui-admin          :3001
algofusion-ui-operator       :3000
```

`ALGO_NATS_IP=192.168.1.131` is set on the Deephaven container — the US stack uses its **own** NATS, not 130's.
Its NATS currently shows **one** client (the Deephaven container) and **no** `cmd.hft.>` subscriber.

## Market settings (`algo/core/config.py`, `US`)

| | |
|---|---|
| session | 09:30 – 16:00 America/New_York (390 minutes) |
| trade window | 09:35 – 15:45 |
| day_auto defaults | master 09:15, candles 09:29:30, services with the candles, close 16:00 |
| price / strike / tick divisor | 10000 |
| expiry epoch | 1970-01-01 |
| feed `ltt` | text in **UTC**, `%Y-%m-%d %H:%M` |
| straddle at close | **none** — the straddle series is not started here |
| currency | $ |

`ALGO_MARKET=US` is set on the US image. Everything in the scripts runs on New York time.

## Strategies

`examples/live/us/`, parameters in that folder's `params.ini`. **Pasted into the terminal**, not in the wheel.

| script | section | window | exit |
|---|---|---|---|
| `08_us_basket_rsi_crossorder.py` | `[meanrevert]` | 10:00–15:00 | 15:45 |
| `14_us_directional_crossorder.py` | `[directional]` | 10:00–13:45 | 15:45 |
| `20_us_directional_1min_scalp_dryrun.py` | `[directional_1min_scalp]` | 09:35–10:00 | 15:45 |

Common: `MAX_PORTFOLIOS = 28`, `UNSUB_AFTER_S = 60`, `CLOSE_WAIT_S = 120`, `SPREAD_MAX = 0.30`,
`SPREAD_WAIT_S = 60`, `CHASE_TRIES = 3`, `CHASE_EVERY_S = 2` (3 for meanrevert).

`20_…_dryrun.py` is **not deployed on 131**.

## The order engine

```python
ENGINE = {"strategyname": "LimitOrder", "SERVERCODE": 15046, "ACCOUNT": "PRO", "ALGOID": "1", "MAX_TRIES": 5}
```

A trade is one `subscribe` carrying `TOKEN`, `SIDE`, `QTY` and `PRICE` (in cents — the engine logs
`PricePaise=… Divisor=100 PriceDollar=…`). Re-pricing is an `apply` with the **original** QTY; the plugin works
out the remainder itself. The only cancel path is the pause event.

## The US execution design — this is what differs

Every entry **and every exit** is a limit order. Nothing ever sends the engine's `squareup`.

- **Spread gate.** `|best_price(side) − ltp| / divisor ≤ SPREAD_MAX`, checked on every tick. An entry waits up to
  `SPREAD_WAIT_S`, then is dropped. An **exit** waits the same, then fires anyway (`forced=True`).
- **Chase.** `chase_check` re-prices a resting order at most every `CHASE_EVERY_S`, up to `CHASE_TRIES`, and only
  when the price actually moved. After that it cancels.
- **Exits open a new portfolio.** `fire_exit` calls `pf_assign` for a fresh portfolio on the opposite side, sized
  from **confirmed fills** (`filled[pf] − closed`), never from the quantity the entry asked for.
- **Per token, not per portfolio.** `position` is keyed by token; each symbol gets its own new portfolio, its own
  spread wait and its own chase, driven concurrently by `pump_pending()`.
- **`algo_on_close`.** Every US script registers it, so `algo_exit`, `algo_stop`, the 15:45 time exit and the
  console's button all converge on the same `close_out` — a limit order, never a squareup.
- **The console shows `Square up all`.** Because the scripts register that hook, `square_up_mode()` selects the
  strategy close: no pause first, and no subscribed portfolio needed. India shows the old button from the same
  build. `CLOSE_WAIT_S` is a **ceiling** — the loop returns as soon as the fills confirm.

## VT

Available but not in use here: NSE sets `straddle_at_close`, US does not, so there is no straddle series to
derive VT from. The spec covers SPX/SPY/QQQ 0DTE; the expiry-day cut-off for US is bar **380** (15:50 ET).

## Open items

| | severity |
|---|---|
| **Two `cmd.hft.>` subscribers** (.200 and .135) with no queue group. On 2026-12-01 this doubled a PANW order: one `BUY 12` print, two `INITIATED`, two fills, a long of 24. Our side logged a clean `ok (35 ms)` because NATS drops the second reply. | **high** |
| **An exit that never fills is left unmanaged.** `close_out` prints `STILL OPEN` after `CLOSE_WAIT_S`, then `stop()` stops the tick, candle and trade listeners — so the resting order sits with nothing re-pricing it. This is what left PANW long 24 on Dec 1. | **high** |
| `close_out` does not notice sending being switched OFF mid-close-out: every send is refused silently and you reach `STILL OPEN` 120 s later with no reason given. | medium |
| The forced-exit log line at `08:612` prints on **every tick** — it sits before the price-unchanged check. | low |
| `ABS_ZONE` refuses about 96.5% of signals on 131 (166 of 172 on the day measured) — `pct_open` must be mid-range while `pct_vwap` is in a tail, against the same 22 days. Params question, not a bug. | medium |
| The three scripts are **82–90% identical** — about 800 of 880 shared lines are the same execution machinery in triplicate. Every fix is a three-way edit. | medium |
| `20_…_dryrun.py` is absent from 131. | low |

## Checks worth running

```bash
curl -s http://127.0.0.1:8222/connz?subs=detail             # who is subscribed to cmd.hft.>
curl -s http://127.0.0.1:8081/subjects
docker logs algofusion-deephaven --since 1h 2>&1 | grep -aE 'STILL OPEN|chasing the forced exit|closing .* on NEW PF'
python -c "import algo; print(algo.build_info())"
```

In the engine's own logs (`infra/logs/<pf>_<time>.log`), one portfolio's whole life — `REQ-PLACE`, `Apply FILLED`,
`PAUSE`, `Terminate` — is the fastest way to tell a fill from an ack.
