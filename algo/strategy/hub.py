"""The Hub: ONE shared listener per table for every strategy -- the price feed (Hub, below) and the order tables (EventHub).

Before, every strategy built its own input table of tokens, its own `feed.where_in(keys).where("ltp > 0").view(...)` over the whole feed,
its own listener and its own key-editing thread. Now one Hub per feed owns all of that:

    sub = hub_of(app, "fo_market_data", feed).subscribe("dipput_us", on_tick, ["token", "ltp", "b0p", "a0p"])
    sub.track(token)  /  sub.track(tokens, False)  /  sub.stop()
    hub.price(token)  -> Tick(ltp, bid, ask, ts, seq) or None        the latest price, readable from any thread

* One input table holds the UNION of the tokens every subscriber follows (counted, so a token stays while anybody needs it); the
  engine filters the feed with it, so only followed tokens reach Python. Its edits run on one worker thread ("hub-tick-keys"):
  Deephaven refuses an input-table edit made from inside a listener.
* The listener decodes each update ONCE and hands every subscriber an object with the same `added(cols)` / `modified(cols)` interface
  a Deephaven update has, holding only that subscriber's tokens, so a strategy's `on_tick(update, is_replay)` is unchanged.
* Callbacks run on the listener (update) thread, as each strategy's own listener did, one after the other; an exception in one is
  printed and does not reach the others. Never read a live table from a callback (CLAUDE.md rule 5).
* A subscriber that starts following a token somebody else already follows gets that token's cached last tick with the next update,
  as an added row, so it is not left without a price until the token ticks again.
* Timing: the decode and every subscriber's callback are timed (perf_counter_ns); `stats()` gives p50 / p95 / p99 / max.
"""
from __future__ import annotations

import queue
import threading
import time
from collections import deque
from contextlib import nullcontext
from typing import Callable, Iterable, NamedTuple

BASE_COLUMNS = ("token", "ltp")
SAMPLES = 2048


class Tick(NamedTuple):
    ltp: float
    bid: float
    ask: float
    ts: float                          # time.time() when the hub saw it
    seq: int                           # rises on every tick of any token: "has it changed since I looked?"


class _Rows:
    """One subscriber's share of an update: the same added() / modified() a Deephaven update offers."""

    __slots__ = ("_added", "_modified")

    def __init__(self, added: "dict | None", modified: "dict | None"):
        self._added, self._modified = added, modified

    @staticmethod
    def _take(chunk, cols):
        if chunk is None:
            return None
        return {c: chunk[c] for c in cols}

    def added(self, cols):
        return self._take(self._added, cols)

    def modified(self, cols):
        return self._take(self._modified, cols)


def _num(col, i) -> float:
    v = None if col is None else col[i]
    return 0.0 if v is None else float(v)


def _timing(samples) -> dict:
    a = sorted(samples)
    if not a:
        return {"n": 0}

    def p(q):
        return a[min(len(a) - 1, int(round(q / 100 * (len(a) - 1))))] / 1e6
    return {"n": len(a), "p50_ms": p(50), "p95_ms": p(95), "p99_ms": p(99), "max_ms": a[-1] / 1e6}


class TickSubscription:
    """One strategy's interest in the feed. `track` adds or removes tokens; `stop` drops all of them."""

    def __init__(self, hub: "Hub", name: str, fn: Callable, columns: tuple):
        self.hub, self.name, self.fn, self.columns = hub, name, fn, columns
        self.tokens: set[int] = set()
        self.calls = deque(maxlen=SAMPLES)                 # callback time per update, ns
        self.errors = 0
        self.stopped = False

    def track(self, tokens, on: bool = True) -> None:
        if self.stopped:
            return
        many = hasattr(tokens, "__iter__") and not isinstance(tokens, (str, bytes))
        self.hub._track(self, [int(t) for t in tokens] if many else [int(tokens)], on)

    def stop(self) -> None:
        if not self.stopped:
            self.hub._unsubscribe(self)
            self.stopped = True


class Hub:
    def __init__(self, feed_name: str, feed, exec_ctx=None):
        self.feed_name, self.feed = feed_name, feed
        self.exec_ctx = exec_ctx if exec_ctx is not None else nullcontext()
        self.columns: tuple = BASE_COLUMNS
        self._lock = threading.Lock()
        self._subs: dict[str, TickSubscription] = {}
        self._owners: dict[int, tuple] = {}                # token -> the subscriptions that follow it (replaced, never mutated)
        self._replay: list[tuple[TickSubscription, int]] = []
        self._cache: dict[int, Tick] = {}
        self._seq = 0
        self._keys = None
        self._handle = None
        self._jobs: "queue.Queue | None" = None
        self.decode = deque(maxlen=SAMPLES)                # listener decode + routing time per update, ns
        self.updates = 0
        self.rows = 0

    # ---- subscribing -----------------------------------------------------------------------------------------------------------
    def subscribe(self, name: str, fn: Callable, columns: Iterable[str] = BASE_COLUMNS) -> TickSubscription:
        """Follow ticks for strategy `name`: fn(update, is_replay) is called with only this subscriber's tokens. Subscribing again under the
        same name (a re-pasted script) replaces the old subscription and drops its tokens."""
        columns = tuple(dict.fromkeys(("token",) + tuple(columns)))
        old = self._subs.get(name)
        if old is not None:
            old.stop()
        sub = TickSubscription(self, name, fn, columns)
        with self._lock:
            self._subs[name] = sub
            need = tuple(dict.fromkeys(self.columns + columns))
        if self._handle is None or need != self.columns:
            self.columns = need
            self._listen()
        return sub

    def _listen(self) -> None:
        """(Re)build the one filtered view and its listener with the union of the columns every subscriber asked for."""
        if self.feed is None:
            raise RuntimeError(f"no table {self.feed_name!r} in this session")
        from deephaven import dtypes, input_table
        from deephaven.table_listener import listen
        if self._keys is None:
            self._keys = input_table(col_defs={"token": dtypes.int32}, key_cols="token")
            self._jobs = queue.Queue()
            threading.Thread(target=self._key_worker, name="hub-tick-keys", daemon=True).start()
        try:
            from deephaven.liveness_scope import LivenessScope
            scope = LivenessScope()
        except ImportError:                                # no Deephaven (tests)
            scope = None
        with (scope.open() if scope is not None else nullcontext()):
            ticks = self.feed.where_in(self._keys, "token").where("ltp > 0").view(list(self.columns))
        if self._handle is not None:
            self._handle.stop()
        self._handle = listen(ticks, self._on_update)
        self._view = ticks                                 # keep the view alive
        old, self._view_scope = getattr(self, "_view_scope", None), scope
        if old is not None:                                # the view of the previous column set: no listener left on it, so let it go
            try:
                old.release()
            except Exception:
                pass

    def _track(self, sub: TickSubscription, tokens: list[int], on: bool) -> None:
        jobs = []
        with self._lock:
            owners = dict(self._owners)
            for tok in tokens:
                held = owners.get(tok, ())
                if on and tok not in sub.tokens:
                    sub.tokens.add(tok)
                    owners[tok] = held + (sub,)
                    if held:
                        if tok in self._cache:
                            self._replay.append((sub, tok))     # already followed: hand over its last tick with the next update
                    else:
                        jobs.append((tok, True))
                elif not on and tok in sub.tokens:
                    sub.tokens.discard(tok)
                    rest = tuple(s for s in held if s is not sub)
                    if rest:
                        owners[tok] = rest
                    else:
                        owners.pop(tok, None)
                        jobs.append((tok, False))
            self._owners = owners
        if self._jobs is not None:
            for job in jobs:
                self._jobs.put(job)

    def _unsubscribe(self, sub: TickSubscription) -> None:
        self._track(sub, list(sub.tokens), False)
        with self._lock:
            if self._subs.get(sub.name) is sub:
                self._subs.pop(sub.name, None)
            self._replay = [(s, t) for s, t in self._replay if s is not sub]

    def _key_worker(self) -> None:
        """Adds / removes tokens of the shared filter, one at a time and in order, outside any listener."""
        while True:
            item = self._jobs.get()
            if item is None:
                return
            token, on = item
            try:
                from deephaven import new_table
                from deephaven.column import int_col
                try:
                    from deephaven.liveness_scope import liveness_scope
                    scope = liveness_scope()
                except ImportError:                                   # no Deephaven (tests)
                    scope = nullcontext()
                with self.exec_ctx, scope:                            # the one-row table is released once the filter has it
                    (self._keys.add if on else self._keys.delete)(new_table([int_col("token", [token])]))
            except Exception as e:
                print(f"hub: token {token} could not be {'added to' if on else 'removed from'} the tick filter ({e})")

    # ---- the listener ----------------------------------------------------------------------------------------------------------
    def _on_update(self, update, is_replay) -> None:
        t0 = time.perf_counter_ns()
        owners = self._owners
        with self._lock:
            replay, self._replay = self._replay, []
        parts: dict[TickSubscription, list] = {}
        for sub, tok in replay:                                     # cached ticks owed to a new follower, as added rows
            tick = self._cache.get(tok)
            if tick is not None and not sub.stopped:
                parts.setdefault(sub, [None, None])
                row = {"token": tok, "ltp": tick.ltp, "b0p": tick.bid, "a0p": tick.ask}
                acc = parts[sub][0] if parts[sub][0] is not None else {c: [] for c in sub.columns}
                for c in sub.columns:
                    acc[c].append(row.get(c))
                parts[sub][0] = acc
        for k, kind in ((0, "added"), (1, "modified")):
            try:
                ch = getattr(update, kind)(list(self.columns))
            except Exception:
                ch = None
            if ch is None:
                continue
            toks = ch["token"]
            n = len(toks)
            self.rows += n
            ltp, bid, ask = ch.get("ltp"), ch.get("b0p"), ch.get("a0p")
            now = time.time()
            for i in range(n):
                tok = int(toks[i])
                self._seq += 1
                self._cache[tok] = Tick(_num(ltp, i), _num(bid, i), _num(ask, i), now, self._seq)
                for sub in owners.get(tok, ()):
                    acc = parts.setdefault(sub, [None, None])
                    if acc[k] is None:
                        acc[k] = {c: [] for c in sub.columns}
                    for c in sub.columns:
                        acc[k][c].append(ch[c][i])
        self.updates += 1
        self.decode.append(time.perf_counter_ns() - t0)
        for sub, (added, modified) in parts.items():
            if sub.stopped:
                continue
            t1 = time.perf_counter_ns()
            try:
                sub.fn(_Rows(added, modified), False)
            except Exception as e:
                sub.errors += 1
                print(f"hub: {sub.name}'s tick callback failed ({e!r}); the other subscribers are not affected")
            sub.calls.append(time.perf_counter_ns() - t1)

    # ---- reading -----------------------------------------------------------------------------------------------------------------
    def price(self, token: int) -> "Tick | None":
        return self._cache.get(int(token))

    def stats(self) -> dict:
        return {"feed": self.feed_name, "columns": list(self.columns), "updates": self.updates, "rows": self.rows,
                "tokens_followed": len(self._owners), "decode": _timing(self.decode),
                "subscribers": {name: {"tokens": len(s.tokens), "errors": s.errors, "callback": _timing(s.calls)}
                                for name, s in self._subs.items()}}

    def stop(self) -> None:
        if self._handle is not None:
            self._handle.stop()
            self._handle = None
        if self._jobs is not None:
            self._jobs.put(None)


# ---- the order tables ---------------------------------------------------------------------------------------------------------------
ORDER_TABLES = ("orders_trade", "orders_ack", "orders_error")


class EventSubscription:
    """One strategy's interest in an order table: every row, with the columns it asked for."""

    def __init__(self, hub: "EventHub", name: str, fn: Callable, columns: tuple):
        self.hub, self.name, self.fn, self.columns = hub, name, fn, columns
        self.calls = deque(maxlen=SAMPLES)
        self.errors = 0
        self.stopped = False

    def stop(self) -> None:
        if not self.stopped:
            self.stopped = True
            self.hub._unsubscribe(self)


class EventHub:
    """ONE listener on an order table (orders_trade, orders_ack, orders_error) for every strategy, made on the first subscribe.

    Each update is decoded once, with the union of the columns the subscribers asked for, and every subscriber gets ALL its rows
    through the same added(cols) / modified(cols) a Deephaven update has -- exactly what its own listener used to see, so a strategy
    still filters its own portfolios and nets its own fills. Nothing is dropped or merged. Callbacks run on the listener thread, as
    before; one strategy's exception (or a column it asked for that the table does not have) is printed and does not reach the others.
    Like the strategies' own listeners it starts with the next update (no replay of the rows already there)."""

    def __init__(self, table_name: str, table):
        self.table_name, self.table = table_name, table
        self.columns: tuple = ()
        self._subs: dict[str, EventSubscription] = {}
        self._lock = threading.Lock()
        self._handle = None
        self.decode = deque(maxlen=SAMPLES)
        self.updates = 0
        self.rows = 0

    def subscribe(self, name: str, fn: Callable, columns: Iterable[str]) -> EventSubscription:
        """Follow the table for strategy `name`: fn(update, is_replay) gets every row. Subscribing again under the same name (a re-pasted
        script) replaces the old subscription."""
        if self.table is None:
            raise RuntimeError(f"no table {self.table_name!r} in this session")
        columns = tuple(dict.fromkeys(columns))
        old = self._subs.get(name)
        if old is not None:
            old.stop()
        sub = EventSubscription(self, name, fn, columns)
        with self._lock:
            self._subs[name] = sub
            self.columns = tuple(dict.fromkeys(self.columns + columns))
        if self._handle is None:
            from deephaven.table_listener import listen
            self._handle = listen(self.table, self._on_update, do_replay=False)
        return sub

    def _unsubscribe(self, sub: EventSubscription) -> None:
        with self._lock:
            if self._subs.get(sub.name) is sub:
                self._subs.pop(sub.name, None)

    def _on_update(self, update, is_replay) -> None:
        t0 = time.perf_counter_ns()
        subs = [s for s in list(self._subs.values()) if not s.stopped]
        chunks = {}
        for kind in ("added", "modified"):
            try:
                chunks[kind] = getattr(update, kind)(list(self.columns))
            except Exception:
                chunks[kind] = _PER_SUBSCRIBER                    # a column somebody asked for is missing: each takes its own below
        n = sum(len(next(iter(c.values()), ())) for c in chunks.values() if isinstance(c, dict))
        self.rows += n
        self.updates += 1
        self.decode.append(time.perf_counter_ns() - t0)
        for sub in subs:
            t1 = time.perf_counter_ns()
            try:
                parts = []
                for kind in ("added", "modified"):
                    ch = chunks[kind]
                    parts.append(getattr(update, kind)(list(sub.columns)) if ch is _PER_SUBSCRIBER else ch)
                sub.fn(_Rows(parts[0], parts[1]), False)
            except Exception as e:
                sub.errors += 1
                print(f"hub: {sub.name}'s {self.table_name} callback failed ({e!r}); the other subscribers are not affected")
            sub.calls.append(time.perf_counter_ns() - t1)

    def stats(self) -> dict:
        return {"table": self.table_name, "columns": list(self.columns), "updates": self.updates, "rows": self.rows,
                "decode": _timing(self.decode),
                "subscribers": {name: {"errors": s.errors, "callback": _timing(s.calls)} for name, s in self._subs.items()}}

    def stop(self) -> None:
        if self._handle is not None:
            self._handle.stop()
            self._handle = None


_PER_SUBSCRIBER = object()


def events_of(app, table_name: str, table=None) -> EventHub:
    """The one EventHub of an order table in this session, made on first use. `table` is the table when the caller already holds it
    (orders_trade is a bare session global that the app may not list); otherwise it is looked up in the app."""
    hubs = app.shared.setdefault("event_hubs", {})
    hub = hubs.get(table_name)
    if table is None:
        table = app.tables.get(table_name, app.ns.get(table_name))
    if hub is None:
        hub = hubs[table_name] = EventHub(table_name, table)
    elif hub.table is None and table is not None:
        hub.table = table
    return hub


def hub_of(app, feed_name: str, feed=None) -> Hub:
    """The one Hub of `feed_name` in this session, made on first use. `feed` is the table when the caller already holds it (a pasted
    script sees the feed as a session global); otherwise it is looked up in the app."""
    hubs = app.shared.setdefault("hubs", {})
    hub = hubs.get(feed_name)
    if hub is None:
        if feed is None:
            feed = app.tables.get(feed_name, app.ns.get(feed_name))
        try:
            from deephaven.execution_context import get_exec_ctx
            ctx = get_exec_ctx()
        except Exception:
            ctx = None
        hub = hubs[feed_name] = Hub(feed_name, feed, ctx)
    elif hub.feed is None and feed is not None:
        hub.feed = feed
    return hub
