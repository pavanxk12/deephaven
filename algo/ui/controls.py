"""The ON / OFF button of the console, without any Deephaven in it (so it can be tested).

    the all-strategies console   flips the service's MASTER switch: nothing is sent for anyone (nats_send(False) / nats_send(True))
    a strategy's own window      flips THAT strategy's switch only (nats_send(False, client="name")): the other strategies are not touched

A command goes out only when the master switch and its strategy's switch are both on, so a strategy window shows ON only when both are. Its own switch can be set
while the master is off (it then takes effect when the master comes on); the window says that the master is off.
"""
from __future__ import annotations


def own_switch(app, strategy: "str | None"):
    """The running automation of that strategy, if it can switch itself (algo_start made it), else None."""
    run = app.get(strategy) if strategy else None
    return run if run is not None and hasattr(run, "send_on") and hasattr(run, "send_off") else None


def is_sending(svc, strategy: "str | None") -> bool:
    """What the button shows. For a strategy: its own switch AND the master are on; for everyone: the master is on and the service is up."""
    if strategy:
        return bool(svc.allowed(strategy))
    return bool(svc.sending and svc.state != "service_down")


def master_is_off(svc) -> bool:
    return svc.state == "service_down" or not svc.sending


NATS_LABEL = {"on": "CONNECTED", "off": "CONNECTED", "dry": "DRY RUN", "disconnected": "DISCONNECTED", "service_down": "NOT RUNNING"}
NATS_OK = {"on", "off", "dry"}                                      # states where the NATS link itself is fine (sending may still be OFF)


def nats_status(svc) -> tuple[str, bool]:
    """(label, ok) for a NATS-link indicator, separate from the SENDING switch: a strategy can be switched OFF while NATS is perfectly connected.
    ok is True for on / off / dry (the link itself is fine), False for disconnected or service_down (red)."""
    state = svc.state
    return NATS_LABEL.get(state, state.upper()), state in NATS_OK


def exit_targets(app, strategies: "list[str]", strategy: "str | None") -> list:
    """(name, automation) for everything a Square up all click must close: just this strategy on its own window, every running one on the
    all-strategies console. Only automations algo_start made are listed -- a name the registry remembers whose automation is not running now
    cannot be told to close anything."""
    names = [strategy] if strategy else list(strategies)
    return [(n, own_switch(app, n)) for n in names if own_switch(app, n) is not None]


def closes_itself(run) -> bool:
    """Does this automation close its own positions (it registered algo_on_close)? Every US script does; no India
    script does."""
    bridge = getattr(getattr(run, "nats", None), "bridge", None)
    return bool(getattr(bridge, "closes_itself", False))


def square_up_mode(app, strategies: "list[str]", strategy: "str | None") -> str:
    """Which square-up button this window should show.

        "strategy"  something here closes its own positions -> one button, no pause, no need for a subscribed
                    portfolio: the automation is told to close and does it its own way (a limit order on a new
                    portfolio for the US scripts, with their spread gate and chase).
        "engine"    nothing here does -> the button the console has always had: pause everything first, then send
                    the engine's squareup to each SUBSCRIBED portfolio.

    Deciding on behaviour rather than on the market is what keeps an India console exactly as it was while the US
    one gets the button it needs, out of one build -- and an India script that adopts the limit-order model later
    picks up the new button by registering the hook, with nothing here to change."""
    return "strategy" if any(closes_itself(run) for _, run in exit_targets(app, strategies, strategy)) else "engine"


def exit_all(app, strategies: "list[str]", strategy: "str | None", spawn) -> str:
    """Square up what the automation holds, by telling the AUTOMATION to do it rather than sending the engine's squareup to each portfolio
    from here. It reaches the strategy's own on_close hook, so a script that closes with a LIMIT order on a new portfolio (every US script)
    keeps doing exactly that; a script with no hook falls back to the squareup the bridge has always sent.

    Two things it deliberately does not do, both of which the old per-portfolio button did:

      * it does not pause first. The LimitOrder plugin's un-pause is a no-op ("staying paused until params are sent again"), so a paused
        portfolio could never be re-priced, and re-pricing is how these scripts fill an exit.
      * it does not need a SUBSCRIBED portfolio. The US scripts unsubscribe each portfolio a minute after its entry, so by the time an
        operator wants out there is usually nothing subscribed left to act on while the POSITION is still wide open. That is the point.

    The hook runs in the caller's thread and a close-out waits for its fills (up to the script's CLOSE_WAIT_S), so `spawn` is handed the work
    to run OFF the UI thread -- it is given [(name, automation)] and calls `automation.nats.bridge.exit_all(False)` on each.
    Returns "" when the work was handed over, else why it was not."""
    if not strategies and strategy is None:
        return "no strategy has portfolios yet"
    targets = exit_targets(app, strategies, strategy)
    if not targets:
        return (f"{strategy!r} is not running (algo_start)" if strategy
                else "no automation is running (algo_start): nothing can be told to close its positions")
    spawn(targets)
    return ""


def set_sending(app, svc, strategy: "str | None", on: bool) -> str:
    """Do what the button says. Returns "" when it worked, else the reason it did not (to show under the button)."""
    if svc.state == "service_down":
        return "the NATS service is not running"
    if not strategy:
        (svc.send_on if on else svc.send_off)()
        return ""
    run = own_switch(app, strategy)
    if run is None:
        return f"{strategy!r} is not running (algo_start)"
    if on:
        limits = app.shared.get("limits")
        why = limits.blocked(strategy) if limits is not None else ""
        if why:
            return f"cannot switch ON: {why}"
        if not run.send_on():                                       # refused: there is no NATS connection (a dry run, or it is down)
            return "cannot switch ON: no NATS connection (dry run, or the connection is down)"
    else:
        run.send_off()
    return ""


# ---- a strategy class's own buttons (Status / Start / Stop / Exit / Pause / Resume) --------------------------------------------------
# The running strategy objects and the algo_* functions are found in app.shared, so the console never imports algo.strategies.
STRATEGY_ACTIONS = ("start", "stop", "exit", "pause", "resume")


def strategy_line(app, strategy: "str | None") -> "str | None":
    """The one-line summary of a strategy class for its window; "<name>: stopped" once stopped; None when it is not a strategy class
    (a plain script's window shows no strategy row)."""
    if not strategy:
        return None
    s = app.shared.get("strategies", {}).get(strategy)
    if s is not None:
        try:
            return s.summary()
        except Exception as e:
            return f"{strategy}: status not available ({e!r})"
    return f"{strategy}: stopped" if strategy in app.shared.get("strategy_known", {}) else None


def strategy_paused(app, strategy: "str | None") -> bool:
    s = app.shared.get("strategies", {}).get(strategy) if strategy else None
    return bool(getattr(s, "entries_paused", False))


def strategy_status(app, strategy: str) -> str:
    """What algo_status(name) prints, as text for the window."""
    import contextlib
    import io
    api = app.shared.get("strategy_api")
    if api is None:
        return "no strategy class is loaded"
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        api.algo_status(strategy)
    return buf.getvalue().rstrip()


def strategy_action(app, strategy: "str | None", action: str, spawn) -> str:
    """Run algo_start / algo_stop / algo_exit / algo_pause / algo_resume for this window's strategy. `spawn(fn)` runs it OFF the UI
    thread: a stop and an exit wait for the fills. Returns "" when handed over, else why not."""
    if action not in STRATEGY_ACTIONS:
        return f"unknown action {action!r}"
    api = app.shared.get("strategy_api")
    known = app.shared.get("strategy_known", {})
    if api is None or not strategy or strategy not in known:
        return f"{strategy!r} is not a strategy class started in this session"
    running = strategy in app.shared.get("strategies", {})
    if action == "start":
        if running:
            return f"{strategy} is already running"
        spawn(lambda: api.algo_start(known[strategy]))
        return ""
    if not running:
        return f"{strategy} is not running (Start it)"
    fn = {"stop": api.algo_stop, "exit": api.algo_exit, "pause": api.algo_pause, "resume": api.algo_resume}[action]
    spawn(lambda: fn(strategy))
    return ""
