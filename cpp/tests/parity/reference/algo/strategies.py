"""Strategies as classes: one shared lifecycle, so every strategy starts, stops, exits, pauses and reports the same way.

    @strategy("dipput", market="india")
    class DipPut(IndiaSelfClosing):
        EXPORT = "dipput"                    # also dipput_status() / dipput_exit_all() / dipput_stop() in the terminal
        def build(self):
            P = self.P                       # this strategy's params.ini section (with algo_start overrides)
            ...                              # its own signal and order logic, then:
            self.bind(positions=..., leave=..., report=...)
            self.on_teardown(listener.stop)

    algo_start("dipput")                     # read [dipput], build it, start it, switch it ON

How a strategy closes is the one thing that differs, so it is the base it picks:
    IndiaStrategy     the plugin manages the position; algo_stop squares up and unsubscribes every portfolio of the book.
    IndiaSelfClosing  India, but the script subscribed its portfolios itself: it squares up through leave(), waits to be flat, then
                      unsubscribes each portfolio with its own payload (algo_closes_itself).
    UsStrategy        closes with its OWN limit orders, never the engine's squareup (algo_on_close); algo_stop then runs with
                      unsubscribe=False.
"""
from __future__ import annotations

import ast
import configparser
import os
import threading
import time
from datetime import datetime, time as dtime
from typing import Callable
from zoneinfo import ZoneInfo

from algo import automation as _auto
from algo.core.app import current

PARAMS_FILE = "params.ini"
TIMEZONES = {"india": "Asia/Kolkata", "us": "America/New_York"}

REGISTRY: dict[str, type] = {}                   # params section -> class (filled by @strategy when a script is pasted)


def strategy(name: str, market: str):
    """Class decorator: register a strategy under its params.ini section name."""
    market = market.lower()
    if market not in TIMEZONES:
        raise ValueError(f"market must be one of {sorted(TIMEZONES)}, got {market!r}")

    def wrap(cls):
        cls.NAME, cls.MARKET = name, market
        REGISTRY[name] = cls
        record(name, "loaded", cls=cls)
        return cls
    return wrap


def record(section: str, status: str, cls=None, strategy: str = "", user: "int | None" = None) -> None:
    """One row in the live tables `strategies_log` (every change) and `strategies` (the latest row per params section): which strategy
    classes are loaded, running, paused or stopped. Silent where there is no Deephaven session (a test, a plain import)."""
    try:
        app = current()
        w = app.shared.get("strategies_writer")
        if w is None:
            from deephaven import DynamicTableWriter, dtypes as dht
            w = DynamicTableWriter({"Section": dht.string, "Strategy": dht.string, "Market": dht.string, "Class": dht.string,
                                    "User": dht.int64, "Status": dht.string, "Changed": dht.string})
            app.shared["strategies_writer"] = w
            app.publish("strategies_log", w.table)
            app.publish("strategies", w.table.last_by("Section"))
        cls = cls or REGISTRY.get(section)
        market = getattr(cls, "MARKET", "")
        when = datetime.now(ZoneInfo(TIMEZONES[market])) if market in TIMEZONES else datetime.now()
        w.write_row(section, strategy or section, market, getattr(cls, "__name__", ""), int(user or 0), status, when.strftime("%Y-%m-%d %H:%M:%S"))
    except Exception:
        pass


# ---- params.ini ---------------------------------------------------------------------------------------------------------------
def _value_of(n):
    if isinstance(n, ast.Constant):
        return n.value
    if isinstance(n, ast.Dict):
        return {_value_of(k): _value_of(v) for k, v in zip(n.keys, n.values)}
    if isinstance(n, ast.List):
        return [_value_of(x) for x in n.elts]
    if isinstance(n, ast.Tuple):
        return tuple(_value_of(x) for x in n.elts)
    if isinstance(n, ast.Set):
        return {_value_of(x) for x in n.elts}
    if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
        v = _value_of(n.operand)
        return -v if isinstance(n.op, ast.USub) else +v
    if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "dict" and not n.args:
        return {kw.arg: _value_of(kw.value) for kw in n.keywords}
    raise ValueError(f"not a literal: {ast.dump(n)[:60]}")


def params_path(market: str, hint: "str | None" = None) -> str:
    """Where params.ini is: $ALGO_PARAMS, the hint (a file or its folder), the container's strategies folder, examples/live/<market>/,
    the working directory."""
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidates = [os.environ.get("ALGO_PARAMS", "")]
    if hint:
        candidates.append(os.path.join(hint, PARAMS_FILE) if os.path.isdir(hint) else hint)
    candidates += ["/app/scripts/strategies/" + PARAMS_FILE, os.path.join(repo, "examples", "live", market, PARAMS_FILE), PARAMS_FILE]
    for path in candidates:
        if path and os.path.isfile(path):
            return path
    raise FileNotFoundError(f"{PARAMS_FILE} not found: looked at {[c for c in candidates if c]}")


def load_params(section: str, market: str, path: "str | None" = None) -> dict:
    """Section [section] of params.ini as Python values. Only literals (and dict(a=1)) are accepted, so a params.ini can never run
    anything; a value that is not a literal (a time like 15:45) is kept as text. '#' is not an inline comment."""
    path = params_path(market, path)
    cfg = configparser.ConfigParser(inline_comment_prefixes=None, interpolation=None)
    cfg.optionxform = str
    with open(path, encoding="utf-8") as fh:
        cfg.read_file(fh)
    if not cfg.has_section(section):
        raise KeyError(f"{path}: no section [{section}]; it has {cfg.sections()}")
    out = _section(cfg, section)
    if cfg.has_section(ENGINE_SECTION):
        out["ENGINE"] = merge_engine(_section(cfg, ENGINE_SECTION), out.get("ENGINE"))
    print(f"{section}: {len(out)} parameters from {path}")
    return out


ENGINE_SECTION = "engine"


def _section(cfg, section: str) -> dict:
    out = {}
    for key, text in cfg.items(section):
        try:
            out[key] = _value_of(ast.parse(text.strip(), mode="eval").body)
        except (ValueError, SyntaxError, TypeError):
            out[key] = text.strip()
    return out


def merge_engine(shared: dict, own: "dict | None") -> dict:
    """The [engine] section (server, account, algo id ... shared by every strategy of the market) under a strategy's own ENGINE,
    whose keys win. The strategy's own keys come first, so "strategyname" stays the first field of the payload."""
    own = dict(own or {})
    return {**own, **{k: v for k, v in shared.items() if k not in own}}


def as_time(value) -> dtime:
    """HH:MM or HH:MM:SS as a datetime.time (a time already is one)."""
    if isinstance(value, dtime):
        return value
    parts = [int(x) for x in str(value).strip().split(":")]
    if not 2 <= len(parts) <= 3:
        raise ValueError(f"{value!r} is not HH:MM")
    return dtime(*parts)


def ptime(P: dict, key: str) -> dtime:
    """P[key] as a datetime.time."""
    try:
        return as_time(P[key])
    except ValueError:
        raise ValueError(f"params.ini: {key} = {P[key]!r} is not HH:MM") from None


# ---- the base class -----------------------------------------------------------------------------------------------------------
class Strategy:
    """What every strategy shares. A subclass writes build() -- its own signal and order logic -- and hands the base what it needs
    with bind(): positions(), leave(key, why), report(), and the listeners to stop with on_teardown()."""

    NAME: str = ""
    MARKET: str = ""
    EXPORT: "str | None" = None                   # terminal names <EXPORT>_status / _exit_all / _stop
    PARAMS_FILE: "str | None" = None
    CLOSE_WAIT_S = 120.0
    HOOKS = ("positions", "leave", "label", "report", "headline", "portfolios", "orders", "release_all", "drop", "before_close",
             "pending_exits", "pump", "release_remaining", "close_all", "exit")

    def __init__(self, params: "dict | None" = None):
        self.P: dict = {}
        self.user: "int | None" = None
        self.strategy = self.NAME
        self.window: "tuple[dtime, dtime] | None" = None
        self.exit_at: "dtime | None" = None
        self.tz = ZoneInfo(TIMEZONES[self.MARKET])
        self.entries_paused = False
        self.stopping = False
        self.started = False
        self.send_on_start = True
        self._stop_started = False
        self._stop_lock = threading.Lock()
        self._timers: set = set()
        self._timer_sets: list = [self._timers]
        self._teardown: list[Callable[[], None]] = []
        self._app = self._run = None
        self._ns: dict = {}
        self.use(params or {}, add=True)

    # ---- set up by build() --------------------------------------------------------------------------------------------------
    def use(self, values: dict, add: bool = False) -> None:
        """Take the strategy's parameter values (build() passes locals() after its USER INPUT block, so an edited value wins).
        Only keys already in P are taken unless `add`."""
        for k, v in values.items():
            if isinstance(k, str) and k.isupper() and len(k) > 1 and (add or k in self.P or k in ("WINDOW", "EXIT_AT")):
                self.P[k] = v
        if "USER" in self.P:
            self.user = int(self.P["USER"])
        self.strategy = str(self.P.get("STRATEGY", self.NAME))
        if isinstance(self.P.get("WINDOW"), (tuple, list)) and len(self.P["WINDOW"]) == 2:
            self.window = (as_time(self.P["WINDOW"][0]), as_time(self.P["WINDOW"][1]))
        elif "WINDOW_START" in self.P and "WINDOW_END" in self.P:
            self.window = (as_time(self.P["WINDOW_START"]), as_time(self.P["WINDOW_END"]))
        if self.P.get("EXIT_AT") is not None:
            self.exit_at = as_time(self.P["EXIT_AT"])

    def bind(self, **hooks) -> None:
        """Hand the base this strategy's own functions (see HOOKS)."""
        for k, fn in hooks.items():
            if k not in self.HOOKS:
                raise ValueError(f"bind: unknown hook {k!r}; one of {self.HOOKS}")
            setattr(self, k, fn)

    def on_teardown(self, fn: Callable[[], None]) -> None:
        """Run fn at the stop, after the positions are closed (listeners, worker threads). In the order given."""
        self._teardown.append(fn)

    def adopt_timers(self, timers: set) -> None:
        """A set of threading.Timer the script keeps itself: the stop cancels them too."""
        self._timer_sets.append(timers)

    def follow_events(self, table_name: str, fn: Callable, columns, table=None):
        """Follow an order table (orders_trade, orders_ack, orders_error) through the shared EventHub, never with a listener of this strategy's
        own: fn(update, is_replay) gets every row, as its own listener did. Stopped with the strategy."""
        from algo.strategy.hub import events_of
        sub = events_of(current(), table_name, table).subscribe(self.strategy, fn, columns)
        self.on_teardown(sub.stop)
        return sub

    def follow_ticks(self, fn: Callable, columns, feed=None, feed_name: "str | None" = None):
        """Follow the price feed through the shared Hub, never with a listener of this strategy's own: fn(update, is_replay) gets only the
        tokens this strategy tracks (`sub.track(token)`), with the added() / modified() a Deephaven update has. Stopped with the strategy."""
        from algo.strategy.hub import hub_of
        sub = hub_of(current(), feed_name or self.P.get("FEED_TABLE", "fo_market_data"), feed).subscribe(self.strategy, fn, columns)
        self.on_teardown(sub.stop)
        return sub

    def build(self) -> None:
        raise NotImplementedError

    # ---- the hooks (bind() replaces them) -----------------------------------------------------------------------------------
    def positions(self) -> dict:
        """key -> open position."""
        return {}

    def leave(self, key, why: str) -> None:
        raise NotImplementedError(f"{type(self).__name__}: bind(leave=...) in build()")

    def label(self, key) -> str:
        return str(key)

    def report(self) -> None:
        """The strategy's own detail lines for status()."""

    def headline(self) -> str:
        """Extra text on the status line (entries today, baskets ...)."""
        return ""

    def portfolios(self) -> list[dict]:
        rows = []
        for k, pos in self.positions().items():
            p = pos if isinstance(pos, dict) else {}
            rows.append({"position": self.label(k), "pf": p.get("pf"), "qty": p.get("qty"), "state": p.get("state")})
        return rows

    def orders(self) -> list[dict]:
        return [{"position": self.label(k), **{f: v for f, v in (px.items() if isinstance(px, dict) else ())
                                                 if isinstance(v, (int, float, str))}}
                for k, px in self.pending_exits().items()]

    def pending_exits(self) -> dict:
        return {}

    # ---- shared helpers -----------------------------------------------------------------------------------------------------
    def now(self) -> datetime:
        return datetime.now(self.tz)

    def in_window(self) -> bool:
        t = self.now().time()
        if self.window is not None and not self.window[0] <= t <= self.window[1]:
            return False
        return self.exit_at is None or t < self.exit_at

    def past_exit(self) -> bool:
        return self.exit_at is not None and self.now().time() >= self.exit_at

    @property
    def sending(self) -> bool:
        return _auto.algo_sending(self.strategy)

    def may_enter(self) -> bool:
        """False while paused (algo_pause) or stopping. Each entry checks this before it sends."""
        return not self.entries_paused and not self.stopping

    def alive(self) -> bool:
        """Still the live instance: the session and the automation it started are the ones running now (a re-paste replaces both)."""
        try:
            return self._app is not None and current() is self._app and self._app.get(self.strategy) is self._run
        except Exception:
            return False

    def later(self, seconds: float, fn: Callable, *args) -> threading.Timer:
        """fn(*args) after `seconds`, on a daemon timer that the stop cancels."""
        def run():
            self._timers.discard(timer)
            fn(*args)
        timer = threading.Timer(seconds, run)
        timer.daemon = True
        self._timers.add(timer)
        timer.start()
        return timer

    def cancel_timers(self) -> None:
        for timers in self._timer_sets:
            for t in list(timers):
                t.cancel()
            timers.clear()

    def _run_teardown(self) -> None:
        for fn in self._teardown:
            try:
                fn()
            except Exception as e:
                print(f"{self.strategy}: a listener did not stop cleanly ({e!r})")
        self._teardown.clear()

    def _fn(self, name: str):
        """A session function as the script sees it (its own namespace first, so a test's stand-in is used too)."""
        fn = self._ns.get(name)
        if fn is None:
            import algo.api as api
            fn = getattr(api, name)
        return fn

    # ---- the lifecycle ------------------------------------------------------------------------------------------------------
    def start(self, send: bool = True) -> "Strategy":
        self._ns = type(self).build.__globals__
        self.build()
        self._app = current()
        self._run = self._app.get(self.strategy)
        self._wire()
        self._schedule_time_exit()
        running()[self.strategy] = self
        self._record("running" if send and self.send_on_start else "running, sending OFF")
        if self.EXPORT:
            self._ns[f"{self.EXPORT}_status"] = self.status
            self._ns[f"{self.EXPORT}_exit_all"] = self.exit
            self._ns[f"{self.EXPORT}_stop"] = self.stop
        self.started = True
        if send and self.send_on_start:
            self._fn("nats_send")(True, client=self.strategy)
        elif self.send_on_start:
            print(f"{self.strategy}: started with sending OFF; algo_resume({self.strategy!r}) switches it on")
        return self

    def _wire(self) -> None:
        """Connect the console's square-up-all and algo_stop to this strategy's close (market-specific)."""

    def _schedule_time_exit(self) -> None:
        if self.exit_at is None:
            return
        now = self.now()
        at = now.replace(hour=self.exit_at.hour, minute=self.exit_at.minute, second=self.exit_at.second, microsecond=0)
        if at > now:
            self.later((at - now).total_seconds(), self.time_exit)

    def time_exit(self) -> None:
        """EXIT_AT: close everything and stop, once, in its own thread (the stop waits for its commands)."""
        if self._stop_started or not self.alive():
            return
        print(f"{self.strategy}: time exit {self.exit_at:%H:%M}: closing every position, then stopping" if self.exit_at else
              f"{self.strategy}: time exit: closing every position, then stopping")

        def run():
            try:
                self.stop()
            except Exception as e:
                print(f"{self.strategy}: the time exit could not stop the automation ({e!r}); run algo_stop({self.strategy!r}) by hand")
        threading.Thread(target=run, name=f"{self.strategy}-time-exit", daemon=True).start()

    def stop(self) -> None:
        """Close every position with this strategy's own exit, stop its timers and listeners, stop the automation. Runs once."""
        with self._stop_lock:
            if self._stop_started:
                return
            self._stop_started = True
        self.stopping = True
        try:
            self._stop()
        finally:
            # whatever _stop did (an automation stop refuses with sending OFF, an exception), the listeners and timers go now: a
            # strategy forgotten here with them still attached kept getting every tick, with nothing left that could stop them
            self.cancel_timers()
            self._run_teardown()
            self._forget()
            self._record("stopped")

    def _stop(self) -> None:
        raise NotImplementedError

    def _record(self, status: str) -> None:
        record(self.NAME, status, type(self), self.strategy, self.user)

    def _forget(self) -> None:
        try:
            reg = current().shared.get("strategies", {})
        except Exception:
            return
        if reg.get(self.strategy) is self:
            reg.pop(self.strategy, None)

    # ---- what the algo_* functions and the console call ----------------------------------------------------------------------
    def exit(self, underlying=None) -> None:
        """Close open positions with this strategy's own exit (all, or one); the strategy keeps running."""
        open_now = self.positions()
        keys = list(open_now)
        if underlying is not None:
            keys = [k for k in keys if k == underlying or self.label(k) == str(underlying)]
            if not keys:
                print(f"{self.strategy}: no open position {underlying!r}")
                return
        for k in keys:
            pos = open_now.get(k)
            if isinstance(pos, dict) and "roll" in pos:
                pos["roll"] = False                                # a hand exit never re-opens
            self.leave(k, "exit_all")

    def pause(self) -> None:
        self.entries_paused = True
        self._record("paused")
        print(f"{self.strategy}: PAUSED -- no new entries; open positions are still managed and exited. algo_resume({self.strategy!r})")

    def resume(self) -> None:
        self.entries_paused = False
        self._record("running")
        if not self.sending and self.send_on_start:
            self._fn("nats_send")(True, client=self.strategy)
        print(f"{self.strategy}: entries allowed again")

    def summary(self) -> str:
        flags = [f for f, on in (("PAUSED", self.entries_paused), ("STOPPING", self.stopping)) if on]
        extra = self.headline()
        return (f"{self.strategy}: sending {'ON' if self.sending else 'OFF'}, {len(self.positions())} open position(s)"
                + (f", {extra}" if extra else "") + (f"  [{' '.join(flags)}]" if flags else ""))

    def status(self) -> None:
        print(self.summary())
        self.report()
        counts = getattr(self, "counts", None) or {}
        print("   signals: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none yet"))


class IndiaStrategy(Strategy):
    """The plugin manages the position and the book knows every portfolio: algo_stop squares up and unsubscribes them all."""

    MARKET = "india"

    def _stop(self) -> None:
        self.cancel_timers()
        self._run_teardown()
        _auto.algo_stop(self.strategy, pause=False)


class IndiaSelfClosing(IndiaStrategy):
    """India, with portfolios the script subscribed itself: leave() squares up each position, the base waits for them to be seen
    flat (CLOSE_WAIT_S), then release_all() unsubscribes each with the payload it was subscribed with."""

    def drop(self, key) -> None:
        """Forget a position that never showed flat (it is unsubscribed anyway)."""

    def release_all(self) -> None:
        """Unsubscribe every portfolio this run still holds."""

    def close_all(self, halted: bool) -> None:
        for key in list(self.positions()):
            pos = self.positions().get(key)
            if isinstance(pos, dict) and "roll" in pos:
                pos["roll"] = False
            self.leave(key, "stop")
        wait = float(self.P.get("CLOSE_WAIT_S", self.CLOSE_WAIT_S))
        deadline = time.time() + wait
        while time.time() < deadline and self.positions():
            time.sleep(1.0)
        still = list(self.positions())
        if still:
            print(f"{self.strategy}: {', '.join(self.label(k) for k in still)} not seen flat after {wait:g}s -- CHECK THE ENGINE; "
                  f"unsubscribing anyway")
        for key in still:
            self.drop(key)
        self.release_all()
        time.sleep(2.0)
        if halted:
            self.cancel_timers()
            self._run_teardown()

    def _wire(self) -> None:
        def halt():
            self.stopping = True
        _auto.algo_closes_itself(self.strategy, lambda halted: self.close_all(halted), halt)

    def _stop(self) -> None:
        _auto.algo_stop(self.strategy)


class UsStrategy(Strategy):
    """Closes with its OWN limit orders, never the engine's squareup. close_out() arms the exits and drives them (the spread gate and
    the chase, through pump()) until flat or CLOSE_WAIT_S; release_remaining() lets go of every portfolio no longer working an order."""

    MARKET = "us"

    def before_close(self, why: str) -> None:
        """Drop what is half-done before a close-out (a pending entry, an unsold second leg)."""

    def pump(self) -> None:
        """One pass of the spread gate and the chase, so a close-out never waits on a tick."""

    def release_remaining(self) -> None:
        """Unsubscribe every portfolio no longer working an order."""

    def close_out(self, why: str) -> list[str]:
        self.before_close(why)
        if not self.positions():
            return []
        wait = float(self.P.get("CLOSE_WAIT_S", self.CLOSE_WAIT_S))
        print(f"{self.strategy}: {why}: closing {len(self.positions())} position(s) with limit orders (waiting up to {wait:g}s for the fills)")
        for key in list(self.positions()):
            pos = self.positions().get(key)
            if isinstance(pos, dict) and "roll" in pos:
                pos["roll"] = False
            self.leave(key, why)
        spread_wait = min(float(self.P.get("SPREAD_WAIT_S", wait)), wait / 2.0)   # the spread gets its chance, not the whole wait
        for px in self.pending_exits().values():
            if isinstance(px, dict) and "deadline" in px:
                px["deadline"] = min(px["deadline"], time.time() + spread_wait)
        deadline = time.time() + wait
        while time.time() < deadline and (self.positions() or self.pending_exits()) and self.alive():
            self.pump()
            time.sleep(1.0)
        left = [self.label(k) for k in self.positions()]
        if left:
            print(f"{self.strategy}: STILL OPEN after {wait:g}s: {', '.join(left)}. Nothing was squared up (this strategy only exits "
                  f"with limit orders): close them from the console, or run algo_exit({self.strategy!r}) again")
        return left

    def _wire(self) -> None:
        _auto.algo_on_close(self.strategy, lambda: self.close_out("square up all"))

    def _stop(self) -> None:
        self.close_out("stop")                                     # FIRST, with the listeners running: the exits need the ticks to chase
        self.cancel_timers()
        self.release_remaining()
        self._run_teardown()
        _auto.algo_stop(self.strategy, unsubscribe=False)          # every position was closed above with a limit order


# ---- the session functions --------------------------------------------------------------------------------------------------
def running() -> dict:
    """strategy name -> the running Strategy object."""
    try:
        return current().shared.setdefault("strategies", {})
    except Exception:
        return {}


def _find(name) -> "Strategy | None":
    if not isinstance(name, str) or not name:
        return None
    reg = running()
    if name in reg:
        return reg[name]
    return next((s for s in reg.values() if s.NAME == name), None)


def algo_start(name=None, *args, send: bool = True, params: "str | None" = None, **overrides):
    """Build and start a strategy: algo_start("nifty_bull_put_spread"). Reads its params.ini section, applies keyword overrides (USER=4 ...), starts it
    and switches it ON (send=False starts it OFF). A running copy is stopped first. algo_start() lists the strategies that can be started.
    The low-level form algo_start(user, "name", pf_start=...) still registers a bare automation."""
    if name is None:
        if not REGISTRY:
            print("no strategy loaded: paste a strategy script first")
        for n, cls in sorted(REGISTRY.items()):
            print(f"  {n:24} {cls.MARKET:5} {cls.__name__}" + ("  RUNNING" if _find(n) else ""))
        return None
    if not isinstance(name, str):
        return _auto.algo_start(name, *args, **overrides)
    cls = REGISTRY.get(name)
    if cls is None:
        raise KeyError(f"no strategy {name!r}; loaded: {sorted(REGISTRY)}")
    hint = params or cls.PARAMS_FILE or os.path.dirname(os.path.abspath(cls.build.__code__.co_filename))
    P = load_params(name, cls.MARKET, hint)
    P.update(overrides)
    old = _find(str(P.get("STRATEGY", name))) or _find(name)
    if old is not None:
        print(f"{old.strategy}: already running; stopping it first")
        old.stop()
    return cls(P).start(send=send)


def algo_stop(name: "str | None" = None, unsubscribe: bool = True, wait_s: float = 10.0, pause: bool = True) -> None:
    """Stop a strategy with its own close (algo_stop("nifty_bull_put_spread")), or every running strategy (algo_stop()). A bare automation (not a
    strategy class) is stopped as before: pause, square up, unsubscribe, stop."""
    if name is None:
        for s in list(running().values()):
            s.stop()
        return
    s = _find(name)
    if s is not None:
        s.stop()
        return
    _auto.algo_stop(name, unsubscribe=unsubscribe, wait_s=wait_s, pause=pause)


def algo_reload(name: str, **overrides) -> "Strategy | None":
    """Stop a strategy (closing its positions), read params.ini again and start it again; keyword overrides apply on top."""
    s = _find(name)
    if s is None:
        print(f"algo_reload: {name!r} is not running")
        return None
    return algo_start(s.NAME, **overrides)


def algo_exit(name: str, underlying=None, pause: bool = True) -> None:
    """Close positions with the strategy's own exit (all, or one underlying); it keeps running. A bare automation squares up every
    portfolio as before."""
    s = _find(name)
    if s is not None and underlying is not None:
        s.exit(underlying)
        return
    _auto.algo_exit(s.strategy if s is not None else name, pause)    # the console's square-up-all: the strategy's own close where it has one


def algo_pause(name: str) -> None:
    """A strategy: no new entries, open positions still managed. A bare automation: pause every portfolio on the engine."""
    s = _find(name)
    if s is not None:
        s.pause()
        return
    _auto.algo_pause(name)


def algo_resume(name: str) -> None:
    """Let a paused strategy enter again (and switch it ON). A bare automation: unpause every portfolio."""
    s = _find(name)
    if s is not None:
        s.resume()
        return
    _auto.algo_unpause(name)


def algo_unpause(name: str) -> None:
    """Same as algo_resume."""
    algo_resume(name)


def algo_list() -> list:
    """One line per running strategy."""
    reg = running()
    if not reg:
        print("no strategy running" + (f"; loaded: {', '.join(sorted(REGISTRY))}" if REGISTRY else ""))
    for s in reg.values():
        print(s.summary())
    return list(reg)


def algo_status(name: "str | None" = None) -> None:
    """What is running (services and strategies), or one strategy in detail: algo_status("nifty_bull_put_spread")."""
    if name is None:
        current().status()
        reg = running()
        if reg:
            print("strategies:")
            for s in reg.values():
                print("  " + s.summary())
        return
    s = _find(name)
    if s is None:
        print(f"algo_status: no strategy {name!r} running")
        return
    s.status()


def _table(rows: list, empty: str):
    import pandas as pd
    df = pd.DataFrame(rows)
    print(df.to_string(index=False) if len(df) else empty)
    return df


def algo_pfs(name: "str | None" = None):
    """The portfolios a strategy holds, or those of every running strategy. A bare automation: its book's portfolios."""
    if name is None:
        return _table([{"strategy": s.strategy, **r} for s in running().values() for r in s.portfolios()],
                      "no portfolios held by any running strategy")
    s = _find(name)
    if s is None:
        return _auto.algo_portfolios(name)
    return _table(s.portfolios(), f"{s.strategy}: no portfolios")


def algo_orders(name: str):
    """Orders a strategy still has working (US: exits waiting on the spread or being chased)."""
    s = _find(name)
    if s is None:
        print(f"algo_orders: no strategy {name!r} running")
        return None
    return _table(s.orders(), f"{s.strategy}: no working orders")


def algo_counts(name: str) -> "dict | None":
    """A strategy's signal counters: why entries were taken or skipped."""
    s = _find(name)
    if s is None:
        print(f"algo_counts: no strategy {name!r} running")
        return None
    counts = dict(getattr(s, "counts", None) or {})
    for k, v in sorted(counts.items()):
        print(f"  {k:30} {v}")
    return counts


def algo_params(name: str, **changes) -> "dict | Strategy | None":
    """Show a strategy's parameters: algo_params("nifty_bull_put_spread"). With changes, it is restarted with them -- only while it is flat, because a
    restart closes what is open: algo_params("nifty_bull_put_spread", MAX_ENTRIES_PER_DAY=2)."""
    s = _find(name)
    if s is None:
        print(f"algo_params: no strategy {name!r} running")
        return None
    if not changes:
        for k, v in s.P.items():
            print(f"  {k:24} {v!r}")
        return dict(s.P)
    unknown = [k for k in changes if k not in s.P]
    if unknown:
        print(f"algo_params: {s.strategy} has no parameter {', '.join(unknown)}")
        return None
    if s.positions():
        print(f"algo_params: {s.strategy} has {len(s.positions())} open position(s); a change restarts it, which would close them. "
              f"Exit them first (algo_exit) or edit params.ini and algo_reload later.")
        return None
    return algo_start(s.NAME, **{**{k: v for k, v in s.P.items() if k in changes}, **changes})


def algo_hub(feed_name: str = "fo_market_data") -> "dict | None":
    """The shared hubs: the price feed (who follows how many tokens) and the order tables (who follows them), with the timings
    (p50 / p95 / p99 / max ms) of each one's decode and of every strategy's callback."""
    shared = current().shared
    hub, events = shared.get("hubs", {}).get(feed_name), shared.get("event_hubs", {})
    if hub is None and not events:
        print("no hub yet: no strategy follows the feed or an order table")
        return None

    def t(x):
        return "-" if not x.get("n") else f"p50 {x['p50_ms']:.3f}  p95 {x['p95_ms']:.3f}  p99 {x['p99_ms']:.3f}  max {x['max_ms']:.3f} ms  (n {x['n']})"
    out = {}
    if hub is not None:
        st = out[feed_name] = hub.stats()
        print(f"{st['feed']}: {st['tokens_followed']} token(s) followed, {st['updates']} update(s), {st['rows']} row(s); columns {st['columns']}")
        print(f"   decode    {t(st['decode'])}")
        for name, sub in st["subscribers"].items():
            print(f"   {name:14} {sub['tokens']:4d} token(s)  errors {sub['errors']}  callback {t(sub['callback'])}")
    for name, eh in events.items():
        st = out[name] = eh.stats()
        print(f"{name}: {st['updates']} update(s), {st['rows']} row(s); columns {st['columns']}")
        print(f"   decode    {t(st['decode'])}")
        for sname, sub in st["subscribers"].items():
            print(f"   {sname:14} errors {sub['errors']}  callback {t(sub['callback'])}")
    return out


def algo_get(name: str) -> "Strategy | None":
    """The running strategy object itself."""
    s = _find(name)
    if s is None:
        print(f"algo_get: no strategy {name!r} running")
    return s


FUNCTIONS = (algo_start, algo_stop, algo_reload, algo_exit, algo_pause, algo_resume, algo_unpause, algo_list, algo_status, algo_pfs,
             algo_orders, algo_counts, algo_params, algo_get, algo_hub)
