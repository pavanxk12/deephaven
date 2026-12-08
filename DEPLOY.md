# Deploying `algo` to a prod box

Who does what: **this repo builds the wheel. DevOps builds the image on the box.**
Nothing here ever runs `docker build` or `docker compose build`.

---

## The rule that comes before everything else

> ### Never change the pinned `FROM ghcr.io/deephaven/server…` line.

Not while editing the Dockerfile for a wheel, not "while you're in there", not to pick up a fix.
The Deephaven version and its plugin versions are matched to what the box has been tested against,
and `algo` is not the only thing in that image. Moving the pin is a separate, deliberate decision
with its own testing — see [Changing the Deephaven pin](#changing-the-deephaven-pin).

The only line a wheel release touches is the `COPY algo-…whl` line.

---

## Versioning, from 2026-12-08

`YYYYMMDD.<minor>.MARKET` — the day, a per-day counter, and the market.

| | example | where |
|---|---|---|
| human form | `20261208.1.US` | the `VERSION` file |
| wheel version | `20261208.1+us` | inside the wheel, and in its filename |

They are the same build. They differ only because PEP 440 cannot spell `.US`: a market is a *local
version label*, written `+us`, and pip normalises it to lower case.

**The market is in the filename on purpose.** DevOps updates one `COPY` line per release, and
"which wheel is in this image?" is answerable from the image alone — the same reason the base
image is pinned.

A second build on the same day is `20261208.2.US`; `build_wheels.py` picks the next unused minor
by itself.

---

## 1. Build (on the dev machine)

```bash
cd <repo>
python tools/build_wheels.py us          # or: india
```

Commit first if you can — a dirty tree is recorded in the wheel as `COMMIT = "<sha>+dirty"`, and
a box running code that is in no commit is a box you cannot reason about later.

It leaves exactly three files in `deploy/ALGO/`:

```
algo-20261208.1+us-py3-none-any.whl     the wheel DevOps copies into the image
VERSION                                 20261208.1.US
CHECKSUM                                2692352476 172865 algo-20261208.1+us-py3-none-any.whl
```

`CHECKSUM` is the `cksum` line — CRC and byte count. It exists to prove the wheel survived the zip
and the transfer, and it is computed in Python so the value is identical on Windows and on the box.

**`deploy/ALGO/` holds ONE market at a time**, because `VERSION` can only name one build. Build one
market, ship it, then build the other. The wheel is git-ignored; `VERSION` and `CHECKSUM` are
tracked, so git records what was shipped.

## 2. Package and transfer

```bash
cd deploy && zip -r ALGO.zip ALGO && cd ..
scp -P 2222 deploy/ALGO.zip ubuntu@192.168.1.150:/home/ubuntu/US/deephaven/
```

## 3. On the box — put ALGO in place

`algo`'s files live in **`<stack>/deephaven/ALGO/`**. Keep only the latest wheel there.

| box | market | stack | compose |
|---|---|---|---|
| 192.168.1.150 | US | `/home/ubuntu/US` | `/home/ubuntu/US/docker-compose.yml` |
| 192.168.1.130 | India | `/home/pavan/Documents/dev-setup` | `…/dev-setup/docker-compose.yml` |

```bash
cd /home/ubuntu/US/deephaven
unzip -o ALGO.zip && rm -f ALGO.zip

cat ALGO/VERSION                      # 20261208.1.US
cksum ALGO/*.whl                      # must match ALGO/CHECKSUM exactly
diff <(cksum ALGO/*.whl) ALGO/CHECKSUM && echo "checksum OK"
```

If the checksum does not match, stop: the wheel is corrupt and `pip install` may still "succeed".

## 4. On the box — the Dockerfile (DevOps)

Two lines change, and **only** these two:

```diff
- COPY algo-0.1.0-py3-none-any.whl /tmp/
- RUN python3 -m pip install --no-cache-dir /tmp/algo-0.1.0-py3-none-any.whl
+ COPY ALGO/algo-20261208.1+us-py3-none-any.whl /tmp/
+ RUN python3 -m pip uninstall -y algo \
+  && python3 -m pip install --no-cache-dir --force-reinstall --no-deps \
+       /tmp/algo-20261208.1+us-py3-none-any.whl
```

Why each part:

- **`pip uninstall -y algo` first.** Versions no longer sort predictably across this change
  (`0.1.0` → `20261208.1+us`), and an old install can leave files behind that a reinstall does not
  remove. Uninstall-then-install leaves exactly one `algo` on the box.
- **`--force-reinstall`.** pip treats `20261208.1+us` and `20261208.1+india` as the same release
  (`20261208.1`) and would report "already satisfied". It also matters for a rebuilt same-day wheel.
- **`--no-deps`.** The dependencies are already installed by the layer above. Never reach the
  network while building a trading image.
- **`FROM` is untouched.** See the rule at the top.

Then DevOps builds and brings the service up:

```bash
cd /home/ubuntu/US                            # the dir the compose file is IN -- see the warning below
docker compose build deephaven
docker compose up -d --no-deps deephaven      # only when the REST of the stack is already running
```

Pick the last line to match the state of the box:

| the stack is | use |
|---|---|
| running, and only the image changed | `docker compose up -d --no-deps deephaven` |
| running, and the image did **not** change | `docker compose restart deephaven` |
| **fully stopped** (150, as of 2026-12-08) | `docker compose up -d` — the whole stack. `--no-deps` would start Deephaven against a dead Kafka and Postgres, and `restart` has nothing to restart. `US/dockerup.sh` brings the services up in the right order. |

**`--no-deps` and `deephaven` alone** is the right default *when the rest is up*: nothing else in the
stack is affected by an `algo` wheel, so Kafka, Schema Registry and Postgres have no reason to be
bounced.

> **The build contexts in 150's compose are relative, and currently broken.** The file sits at
> `/home/ubuntu/US/docker-compose.yml` but still says `context: ../deephaven`, which resolves to
> `/home/ubuntu/deephaven` — a path that does not exist (the real one is `/home/ubuntu/US/deephaven`).
> The file was evidently moved up out of a `US/docker/` directory without the contexts being adjusted.
> `docker compose build --dry-run` does **not** catch this, because a dry run never reads the context.
> Check it before building, and fix the contexts or put the file back:
>
> ```bash
> cd /home/ubuntu/US && docker compose config | grep -A1 context
> ```

## 5. Verify

```bash
docker exec algofusion-deephaven python3 -c "import algo; print(algo.build_info())"
# algo 20261208.1+us (us from <sha>, built 2026-12-08T08:52:50Z)
```

Check three things: the **version** matches `ALGO/VERSION`, the **market** is right for the box
(`us` on 150/131, `india` on 130 — a wrong-market wheel is refused by `install()`), and the
**commit** is the one you meant and is not `+dirty`.

A restart drops everything pasted into the console — every strategy, listener, the straddle series
and its VT state. `init.py` re-runs; pasted scripts do not. Do it outside market hours, or be ready
to re-paste.

---

## Changing the Deephaven pin

A separate change from a wheel release. Never do both at once — if something breaks you will not
know which one did it.

Current pins, and they differ:

| box | pin | kind |
|---|---|---|
| 150 (US) | `ghcr.io/deephaven/server:43.0` | **tag** |
| 130 (India) | `ghcr.io/deephaven/server@sha256:77d7d5ad…` | **digest** |

A tag is mutable; a digest is not. 130's style is the stronger one.

As of 2026-12-08 the latest published are **`deephaven-server` 43.1** (2026-11-30) and
**`deephaven-plugin-ui` 0.44.2** (2026-12-02). Every Deephaven symbol `algo` uses was checked
against both and **nothing in `algo` needs to change** — see the table in `CLAUDE.md`. That check
was made against the package *source*; it is not a substitute for booting 43.1 with the wheel
installed and importing `algo`, which needs a box with Docker.

## Rolling back

The previous image is still on the box. Retag before building if you want a named way back:

```bash
docker tag us-deephaven:latest us-deephaven:bak_$(date +%Y%m%d_%H%M%S)
```

The previous wheel is in `ALGO/` only if you kept it — and the rule is to keep only the latest, so
rolling the *wheel* back means rebuilding from the repo at that commit. `VERSION` and `CHECKSUM` are
tracked in git precisely so that commit is findable.
