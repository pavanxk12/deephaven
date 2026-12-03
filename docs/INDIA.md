# India (NSE) — what runs, where, and what to watch

One `algo` library serves both exchanges; the market is a runtime switch, not a build.
See [US.md](US.md) for the other side and for what deliberately differs.

Last checked: 2026-12-03.

---

## Boxes

| box | role | access |
|---|---|---|
| **192.168.1.130** | the live India stack | ssh port 22, user `pavan`; stack at `/home/pavan/Documents/dev-setup` |
| 192.168.1.104 | second India box | ssh port 22, user `root` — still on an older wheel |
| 192.168.1.200 | `OrmsBridge` | no credentials held |
| 192.168.1.135 | `InfraNatsBridge` | no credentials held |

## Containers on 130

```
algofusion-deephaven         :10000   the session: master, candles, straddle, registry, NATS, console
algofusion-nats              :4222    :8222 monitoring
algofusion-kafka             :9092-9095
algofusion-schema-registry   :8081
algofusion-postgres          :5432
algofusion-papi              :8080
algofusion-ui-admin          :3001
algofusion-ui-operator       :3000
```

Market data: `/home/pavan/Documents/dev-setup/deephaven/fo_market_data` — about 1 GB, 63 `candles_*.parquet`
and 87 `straddle_*.parquet` (2026-07-23 → 2026-12-02), plus `baskets.txt`, the contract `.db3` and `logo.png`.

## Market settings (`algo/core/config.py`, `NSE`)

| | |
|---|---|
| session | 09:15 – 15:30 Asia/Kolkata (375 minutes) |
| trade window | 09:20 – 15:00 |
| day_auto defaults | master 09:00, candles 09:14:30, services with the candles, close 15:30 |
| price / strike / tick divisor | 100 (prices on the wire are **paise**) |
| expiry epoch | 1980-01-01 |
| straddle at close | `straddle_start(0)` — the nearest expiry, built from the whole day's candles, then saved |
| currency | ₹ |

`ALGO_MARKET` is unset on 130, and the default is NSE.

## Strategies

`examples/live/india/`, parameters in that folder's `params.ini`. They are **pasted into the Deephaven
terminal**, not packaged in the wheel.

| script | section |
|---|---|
| `06_nifty_rsi_churning.py` | `[nifty_churning]` 09:20–15:20 |
| `11_india_fut_rsi_crossorder.py` | `[meanrevert]` 09:45–13:30, exit 15:10 |
| `13_india_directional_crossorder.py` | `[directional]` 09:45–13:30, exit 15:10 |
| `17_nifty_rsi_churning_adaptive.py` | `[nifty_churning_adaptive]` 09:20–15:20 |
| `19_dip_bounce_call_spread.py` | `[dipbounce]` 09:20–15:00, exit 15:10 |
| `21_nifty_500.py` | `[nifty_500_directional]` 09:20–10:00, exit 15:10 |
| `22_india_directional_1min.py` | `[directional_1min]` 09:20–09:45, exit 15:10 |

Common: `MAX_PORTFOLIOS = 32`, `UNSUB_AFTER_S = 60`.

## The order engine

```python
ENGINE = {"strategyname": "CrossOrder", "SERVERCODE": 26286, "ACCOUNT": "", "ALGOID": "34500"}
```

A trade is one `subscribe` carrying `TOKEN`, `SIDE` (1 buy / 2 sell) and `QTY` **in lots**. An exit is the
portfolio's `squareup`; the slot comes back on `unsubscribe`. `MAX_TRIES` is **not** an India field — it belongs
to the US `LimitOrder` plugin.

## What behaves differently from the US, on purpose

- **No spread gate, no chase, no limit-order exits.** That whole design is US-only. Do not port it here without
  deciding to; see the project memory note.
- **The console's square-up is the original.** `Square off all` requires every portfolio paused first and sends
  the engine's `squareup` to each subscribed one. The console chooses this automatically because no India script
  registers `algo_on_close` — see `square_up_mode()` in `algo/ui/controls.py`. A US box shows a different button
  from the same build.
- **VT is mainly an India feature.** `straddle_at_close=0` is set for NSE and not for US, so the straddle series
  — VT's input — exists here and not there.

## VT

Off until switched on. Then:

```python
vt_refresh()                 # before the open; ~60s on the weekly rho rebuild, ~1s otherwise
straddle_start(0, vt=True)   # or day_auto(..., vt=True) to wire both into the schedule
```

Writes `vt_shape_<date>.json`, `vt_rho.json`, `vt_steps.json` beside the saved days. Costs **+0.28 ms a minute**
against the straddle service's own ~39 ms, 0.56 MB resident, and reads no candle file during the session.
No saved day needs rewriting — VT is derived from `V`, `MinStrike`, `Synthetic` and `Expiry`.

`vt_holidays.json` is **empty**. Until it is filled, an NSE closure between today and an expiry costs one session
of `D`, which moves `w` by 3–4% on a near expiry.

## Open items

| | severity |
|---|---|
| **Two `cmd.hft.>` subscribers** (.200 and .135) with no queue group — one publish becomes two orders. Proven on 131 (PANW filled 24 instead of 12). No application change can detect it: NATS returns the first reply and drops the second. | **high** |
| **Schema Registry loses its subjects.** On 2026-12-03 `hft.orders.trade-value` / `-ack-value` were gone, `init.py` set the tables to `None`, and the console died with `'NoneType' object has no attribute 'last_by'` — ten retries, no alert. Fixed by running `avro-schemas/register_schemas.sh`, but **`docker-up.sh` does not run it**, so it will recur. | **high** |
| **`fo_market_data` ingester stops on a bad record.** `RecordDeserializationException` at offset 672260 killed the feed table, and everything listening to it cascaded (`TableAlreadyFailedException`). Not diagnosed. | **high** |
| Anonymous auth on `0.0.0.0:10000` — anyone on the LAN can trade. | high |
| Credentials for 130/131 are in git history (`7996eec`, `9c81655`) and need rotating. | high |
| `ui-admin` and `ui-operator` have been `unhealthy` for days. | medium |
| 104 still runs an older wheel. | medium |

## Checks worth running

```bash
curl -s http://127.0.0.1:8081/subjects                      # all four subjects must be there
curl -s http://127.0.0.1:8222/connz?subs=detail             # who is subscribed to cmd.hft.>
docker logs algofusion-deephaven --since 1h 2>&1 | grep -aE 'WARNING|console failed|Stopping due to errors'
python -c "import algo; print(algo.build_info())"           # which wheel this box has
```
