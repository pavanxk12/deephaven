# ruff: noqa: F811
"""The ON / OFF button: the all-strategies console flips the master switch, a strategy's own window flips only that strategy (algo/ui/controls.py)."""
import types

from algo.automation import algo_on_close, algo_start
from algo.core.pfstate import pf_states
from algo.ui.controls import exit_all, exit_targets, is_sending, master_is_off, set_sending, square_up_mode
from tests.test_automation import console, on  # noqa: F401  (the fixture)


def test_a_strategy_window_switches_only_its_own_strategy(console):
    app, svc, wire = console
    algo_start(3, "a")
    algo_start(4, "b")
    assert not is_sending(svc, "a") and not is_sending(svc, "b")                        # both start OFF
    assert set_sending(app, svc, "a", True) == ""
    assert is_sending(svc, "a") and not is_sending(svc, "b") and svc.sending            # b is untouched, the master is still on
    assert set_sending(app, svc, "a", False) == "" and not is_sending(svc, "a")
    assert svc.sending                                                                    # switching a strategy off never touches the master


def test_the_all_strategies_window_switches_the_master_for_everyone(console):
    app, svc, wire = console
    algo_start(3, "a")
    on("a")
    assert is_sending(svc, None) and is_sending(svc, "a")
    assert set_sending(app, svc, None, False) == "" and not is_sending(svc, None) and not is_sending(svc, "a")          # nothing goes out for anyone
    assert master_is_off(svc)
    assert set_sending(app, svc, None, True) == "" and is_sending(svc, None) and is_sending(svc, "a")                    # the strategy's own switch was kept


def test_a_strategy_switched_on_while_the_master_is_off_waits_for_the_master(console):
    app, svc, wire = console
    algo_start(3, "a")
    set_sending(app, svc, None, False)
    assert set_sending(app, svc, "a", True) == "" and svc.is_on(client="a")                 # its own switch is on ...
    assert not is_sending(svc, "a") and master_is_off(svc)                                 # ... but the button shows OFF and the window says the master is off
    set_sending(app, svc, None, True)
    assert is_sending(svc, "a")                                                            # it takes effect as soon as the master comes on


def test_no_connection_says_so(console):
    app, svc, wire = console
    algo_start(3, "a")
    svc.transport = None                                                                   # a dry run, or the connection is down
    assert "no NATS connection" in set_sending(app, svc, "a", True)


def test_an_unknown_strategy_or_a_stopped_service_says_so(console):
    app, svc, wire = console
    assert "not running (algo_start)" in set_sending(app, svc, "nobody", True)
    app.plugins["notanalgo"] = types.SimpleNamespace()                                    # a plugin of that name that cannot switch itself
    assert "not running" in set_sending(app, svc, "notanalgo", True)
    svc.on_stop()
    from algo.comms.nats_service import NO_SERVICE
    assert set_sending(app, NO_SERVICE, None, True) == "the NATS service is not running" and not is_sending(NO_SERVICE, None) and not is_sending(NO_SERVICE, "a")


def test_starting_a_strategy_again_for_another_user_says_it_replaced_the_first(console, capsys):
    app, svc, wire = console
    algo_start(3, "a")
    capsys.readouterr()
    algo_start(3, "a")                                                                     # the same user again: a plain restart, nothing to warn about
    assert "replaced" not in capsys.readouterr().out
    algo_start(4, "a")
    out = capsys.readouterr().out
    assert "was running for user 3" in out and "now runs for user 4" in out and "give each its own strategy name" in out
    assert app["a"].user == 4


def test_a_stopped_strategy_reads_off_and_a_restart_begins_off(console):
    from algo.automation import algo_stop
    app, svc, wire = console
    algo_start(3, "a")
    on("a")
    assert is_sending(svc, "a")
    algo_stop("a")
    assert not is_sending(svc, "a") and not svc.is_on(client="a")                         # the button no longer shows ON for a strategy that is not running
    assert "not running (algo_start)" in set_sending(app, svc, "a", True)               # and it cannot be switched on from the window
    algo_start(3, "a")
    assert not is_sending(svc, "a")                                                     # started again: OFF until it says so


def test_redraw_batches_a_burst_into_one_and_stops_when_the_window_is_closed():
    import time
    from algo.ui.redraw import Redraw
    calls = []
    r = Redraw(lambda: calls.append(1), gap=0.05)
    for _ in range(40):                                        # forty portfolio changes in a row (a stop of forty portfolios)
        r.soon()
    r()                                                        # a click is redrawn at once, and does not wait for the batch
    assert calls == [1]
    time.sleep(0.2)
    assert calls == [1, 1]                                     # ... and the burst came out as ONE redraw
    r.soon()
    time.sleep(0.2)
    assert len(calls) == 3                                     # the next change is shown again
    r.soon()
    r.close()                                                  # the window is closed with a redraw on its way
    time.sleep(0.2)
    r.soon()
    r()
    time.sleep(0.2)
    assert len(calls) == 3                                     # nothing reaches a closed window
    boom = Redraw(lambda: 1 / 0, gap=0.01)
    boom.soon()
    time.sleep(0.1)                                            # an error inside a redraw does not kill the timer thread's work for the next one
    boom.soon()


def test_turnover_is_shown_in_lakhs():
    from algo.ui.filters import LAKH, in_lakh
    assert LAKH == 100_000
    assert in_lakh(12_345_678.9) == "123.46" and in_lakh(0) == "0.00" and in_lakh(50_000) == "0.50" and in_lakh(1e9) == "10,000.00"


def test_the_turnover_box_is_typed_in_lakhs_and_stored_in_rupees():
    import pytest
    from algo.ui.filters import LAKH, limit_text, limit_value
    assert limit_value("50", LAKH) == 5_000_000.0 and limit_value("0.5", LAKH) == 50_000.0 and limit_value("12.34", LAKH) == 1_234_000.0
    assert limit_value("", LAKH) is None and limit_value("1,50", LAKH) == 15_000_000.0                 # (a comma is ignored, as before)
    assert limit_text(5_000_000, LAKH) == "50" and limit_text(1_234_000, LAKH) == "12.34" and limit_text(None, LAKH) == "" and limit_text(0, LAKH) == ""
    assert limit_value("-10000", 1) == -10000.0 and limit_text(-10000, 1) == "-10000"                  # the M2M box and the dollar market are unchanged
    with pytest.raises(ValueError):
        limit_value("abc", LAKH)


# ---- the NATS-link indicator (separate from the SENDING switch) --------------------------------------------------------------------------------
def test_nats_status_is_connected_whatever_the_sending_switch_shows(console):
    from algo.ui.controls import nats_status
    app, svc, wire = console
    algo_start(3, "a")
    assert nats_status(svc) == ("CONNECTED", True)                  # sending is OFF by default, the link is still up
    on("a")
    assert nats_status(svc) == ("CONNECTED", True)                  # sending ON: still just "connected"


def test_nats_status_says_disconnected_or_not_running(console):
    from algo.ui.controls import nats_status
    app, svc, wire = console
    svc.transport = None
    assert nats_status(svc) == ("DISCONNECTED", False)
    svc.on_stop()
    assert nats_status(svc) == ("NOT RUNNING", False)
    from algo.comms.nats_service import NO_SERVICE
    assert nats_status(NO_SERVICE) == ("NOT RUNNING", False)


def test_nats_status_says_dry_run(console):
    from algo.ui.controls import nats_status
    app, svc, wire = console
    svc.cfg = type(svc.cfg)(**{**svc.cfg.__dict__, "dry_run": True})
    assert nats_status(svc) == ("DRY RUN", True)


# ---- Square up all --------------------------------------------------------------------------------------------------------
# The US scripts unsubscribe each portfolio a minute after its entry, so the old per-portfolio squareup (which acted on the SUBSCRIBED
# portfolios, and only once they are all paused) has nothing left to click on while the position is still open. Square up all
# goes to the automation instead, and must therefore ignore both of those conditions.


def test_exit_all_on_a_strategy_window_closes_only_that_strategy(console):
    app, svc, wire = console
    algo_start(3, "a")
    algo_start(4, "b")
    got = []
    assert exit_all(app, ["a", "b"], "a", got.append) == ""
    assert [n for n, _ in got[0]] == ["a"]                                                                  # b is not touched


def test_exit_all_on_the_all_strategies_console_closes_every_running_automation(console):
    app, svc, wire = console
    algo_start(3, "a")
    algo_start(4, "b")
    got = []
    assert exit_all(app, ["a", "b"], None, got.append) == ""
    assert [n for n, _ in got[0]] == ["a", "b"]


def test_exit_all_needs_no_subscribed_portfolio_and_no_pause(console):
    """The whole point: nothing is subscribed (every portfolio was unsubscribed after its entry) and nothing is paused,
    and the button still works -- the open POSITION is what it is for."""
    app, svc, wire = console
    algo_start(3, "a")
    assert not list(pf_states(app.shared).items())                                         # no portfolio state at all
    got = []
    assert exit_all(app, ["a"], "a", got.append) == "" and [n for n, _ in got[0]] == ["a"]


def test_exit_all_lists_only_automations_that_are_running(console):
    app, svc, wire = console
    algo_start(3, "a")
    app.plugins["notanalgo"] = types.SimpleNamespace()                                     # in the registry, but cannot be told to exit
    assert [n for n, _ in exit_targets(app, ["a", "notanalgo"], None)] == ["a"]
    got = []
    assert "not running (algo_start)" in exit_all(app, ["a"], "nobody", got.append)
    assert got == []                                                                       # nothing was handed over
    assert "no automation is running" in exit_all(app, ["notanalgo"], None, got.append)


# ---- which square-up the window shows ---------------------------------------------------------------------------------
# One build runs both markets, so the console cannot assume either. It asks what is actually running: a strategy that
# closes its own positions (algo_on_close -- every US script) is told to do it; one that does not keeps the button the
# console has always had, pause-first interlock and all. That is what leaves an India console untouched.


def test_a_strategy_that_does_not_close_itself_keeps_the_old_square_off(console):
    app, svc, wire = console
    algo_start(3, "a")
    assert square_up_mode(app, ["a"], "a") == "engine"
    assert square_up_mode(app, ["a"], None) == "engine"


def test_a_strategy_that_closes_itself_gets_the_square_up_all_button(console):
    app, svc, wire = console
    algo_start(3, "a")
    algo_on_close("a", lambda: None)
    assert square_up_mode(app, ["a"], "a") == "strategy"


def test_the_all_strategies_window_follows_whichever_strategy_closes_itself(console):
    """A box running one of each: the combined console offers the strategy close, because the engine squareup would
    bypass the spread gate and the exact-quantity logic of the one that has a hook."""
    app, svc, wire = console
    algo_start(3, "a")
    algo_start(4, "b")
    algo_on_close("b", lambda: None)
    assert square_up_mode(app, ["a", "b"], "a") == "engine"            # a's own window is unchanged
    assert square_up_mode(app, ["a", "b"], "b") == "strategy"
    assert square_up_mode(app, ["a", "b"], None) == "strategy"


def test_with_nothing_running_the_window_falls_back_to_the_old_button(console):
    app, svc, wire = console
    assert square_up_mode(app, [], None) == "engine"
