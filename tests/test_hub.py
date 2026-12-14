"""The shared tick Hub (algo/strategy/hub.py): one filter and one listener on the feed for every strategy."""
import time
import types

from algo.strategy.hub import hub_of
from tests.test_examples import Rows
from tests.test_plugins_wiring import FakeTable, fake_dh  # noqa: F401  (a pytest fixture)


def wait_for(cond, seconds=3.0):
    end = time.time() + seconds
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return cond()


def drain(hub):
    """Let the key worker finish while the fake Deephaven is still in place, then stop the hub."""
    wait_for(lambda: hub._jobs is None or hub._jobs.empty())
    time.sleep(0.05)
    hub.stop()


def app_with_feed():
    feed = FakeTable("fo_market_data")
    return types.SimpleNamespace(shared={}, tables={}, ns={"fo_market_data": feed}), feed


def collector():
    got = []

    def fn(update, is_replay):
        for kind in ("added", "modified"):
            ch = getattr(update, kind)(["token", "ltp"])
            if ch is not None:
                got.extend((kind, int(t), float(p)) for t, p in zip(ch["token"], ch["ltp"]))
    return got, fn


def test_two_strategies_share_one_listener_and_each_sees_only_its_own_tokens(fake_dh):
    app, feed = app_with_feed()
    hub = hub_of(app, "fo_market_data")
    a_got, a_fn = collector()
    b_got, b_fn = collector()
    a = hub.subscribe("a", a_fn, ["token", "ltp"])
    b = hub.subscribe("b", b_fn, ["token", "ltp"])
    a.track(1)
    b.track([2, 3])
    feed_listeners = [h for h in fake_dh if getattr(h.table, "name", None) == "fo_market_data"]
    assert len(feed_listeners) == 1                                                    # one listener for both, not one each
    feed_listeners[0].fn(Rows(token=[1, 2, 9], ltp=[10.0, 20.0, 90.0], modified=True), False)
    assert a_got == [("modified", 1, 10.0)] and b_got == [("modified", 2, 20.0)]      # 9 is followed by nobody
    assert hub.price(9).ltp == 90.0 and hub.price(1).seq < hub.price(2).seq
    drain(hub)


def test_the_shared_filter_keeps_a_token_while_anybody_follows_it_and_edits_it_off_the_listener_thread(fake_dh):
    app, feed = app_with_feed()
    hub = hub_of(app, "fo_market_data")
    a = hub.subscribe("a", lambda u, r: None)
    b = hub.subscribe("b", lambda u, r: None)
    a.track(5)
    b.track(5)
    a.track(5, False)
    keys = hub._keys
    assert wait_for(lambda: len(keys.added) == 1)                                      # added once, for both
    time.sleep(0.05)
    assert keys.deleted == []                                                          # b still follows it
    b.stop()
    assert wait_for(lambda: len(keys.deleted) == 1)
    drain(hub)


def test_a_late_follower_gets_the_cached_tick_with_the_next_update(fake_dh):
    app, feed = app_with_feed()
    hub = hub_of(app, "fo_market_data")
    a_got, a_fn = collector()
    b_got, b_fn = collector()
    hub.subscribe("a", a_fn).track(7)
    listener = [h for h in fake_dh if getattr(h.table, "name", None) == "fo_market_data"][0]
    listener.fn(Rows(token=[7], ltp=[70.0], modified=True), False)
    hub.subscribe("b", b_fn).track(7)                                                  # 7 is already in the filter: no new row
    listener.fn(Rows(token=[1], ltp=[1.0], modified=True), False)                     # any next update delivers it
    assert b_got == [("added", 7, 70.0)]
    drain(hub)


def test_a_failing_strategy_does_not_stop_the_others_and_is_counted(fake_dh, capsys):
    app, feed = app_with_feed()
    hub = hub_of(app, "fo_market_data")
    ok_got, ok_fn = collector()
    hub.subscribe("bad", lambda u, r: 1 / 0).track(1)
    hub.subscribe("ok", ok_fn).track(1)
    listener = [h for h in fake_dh if getattr(h.table, "name", None) == "fo_market_data"][0]
    listener.fn(Rows(token=[1], ltp=[5.0], modified=True), False)
    assert ok_got == [("modified", 1, 5.0)] and hub.stats()["subscribers"]["bad"]["errors"] == 1
    assert "the other subscribers are not affected" in capsys.readouterr().out
    drain(hub)


def test_subscribing_again_replaces_the_old_subscription_and_more_columns_rebuild_the_view(fake_dh):
    app, feed = app_with_feed()
    hub = hub_of(app, "fo_market_data")
    old_got, old_fn = collector()
    new_got, new_fn = collector()
    hub.subscribe("s", old_fn).track(1)
    hub.subscribe("s", new_fn, ["token", "ltp", "b0p", "a0p"]).track(1)               # a re-pasted script, wanting the quotes too
    live = [h for h in fake_dh if getattr(h.table, "name", None) == "fo_market_data" and not h.stopped]
    assert len(live) == 1 and hub.columns == ("token", "ltp", "b0p", "a0p")
    live[0].fn(Rows(token=[1], ltp=[3.0], b0p=[2.9], a0p=[3.1], modified=True), False)
    assert old_got == [] and new_got == [("modified", 1, 3.0)] and hub.price(1).bid == 2.9
    s = hub.stats()
    assert s["updates"] == 1 and s["subscribers"]["s"]["callback"]["n"] == 1 and s["decode"]["n"] == 1
    drain(hub)


def test_one_hub_per_feed_per_session(fake_dh):
    app, feed = app_with_feed()
    assert hub_of(app, "fo_market_data") is hub_of(app, "fo_market_data", feed)


# ---- the order tables ----------------------------------------------------------------------------------------------------------------
from algo.strategy.hub import events_of  # noqa: E402


def app_with_trades():
    trades = FakeTable("orders_trade")
    return types.SimpleNamespace(shared={}, tables={}, ns={"orders_trade": trades}), trades


def test_every_strategy_gets_every_order_row_from_one_listener_with_its_own_columns(fake_dh):
    app, trades = app_with_trades()
    hub = events_of(app, "orders_trade")
    a_rows, b_rows = [], []
    hub.subscribe("a", lambda u, r: a_rows.append(u.added(["PF", "fill_quantity"])), ["PF", "fill_quantity"])
    hub.subscribe("b", lambda u, r: b_rows.append(u.added(["PF", "fill_price"])), ["PF", "fill_price"])
    listeners = [h for h in fake_dh if getattr(h.table, "name", None) == "orders_trade"]
    assert len(listeners) == 1 and listeners[0].replay is False                        # one listener, no replay (as before)
    listeners[0].fn(Rows(PF=[31001, 41002], fill_quantity=[65, 1], fill_price=[100.5, 2.0]), False)
    assert a_rows == [{"PF": [31001, 41002], "fill_quantity": [65, 1]}]                # ALL rows: each strategy filters its own PFs
    assert b_rows == [{"PF": [31001, 41002], "fill_price": [100.5, 2.0]}]
    assert hub.stats()["rows"] == 2 and hub.columns == ("PF", "fill_quantity", "fill_price")


def test_a_failing_strategy_does_not_lose_another_strategys_fills(fake_dh, capsys):
    app, trades = app_with_trades()
    hub = events_of(app, "orders_trade")
    got = []
    hub.subscribe("bad", lambda u, r: 1 / 0, ["PF"])
    hub.subscribe("ok", lambda u, r: got.append(u.added(["PF"])), ["PF"])
    [h for h in fake_dh if getattr(h.table, "name", None) == "orders_trade"][0].fn(Rows(PF=[1]), False)
    assert got == [{"PF": [1]}] and hub.stats()["subscribers"]["bad"]["errors"] == 1
    assert "the other subscribers are not affected" in capsys.readouterr().out


def test_a_column_the_table_lacks_only_breaks_the_strategy_that_asked_for_it(fake_dh):
    app, trades = app_with_trades()
    hub = events_of(app, "orders_trade")

    class Strict:
        def added(self, cols):
            if "nope" in cols:
                raise KeyError("nope")
            return {c: [7] for c in cols}

        def modified(self, cols):
            return None
    got = []
    hub.subscribe("typo", lambda u, r: None, ["PF", "nope"])
    hub.subscribe("ok", lambda u, r: got.append(u.added(["PF"])), ["PF"])
    hub._on_update(Strict(), False)
    assert got == [{"PF": [7]}] and hub.stats()["subscribers"]["typo"]["errors"] == 1


def test_resubscribing_replaces_and_a_missing_table_is_refused(fake_dh):
    app, trades = app_with_trades()
    hub = events_of(app, "orders_trade")
    old, new = [], []
    hub.subscribe("s", lambda u, r: old.append(1), ["PF"])
    hub.subscribe("s", lambda u, r: new.append(1), ["PF"])
    [h for h in fake_dh if getattr(h.table, "name", None) == "orders_trade"][0].fn(Rows(PF=[1]), False)
    assert old == [] and new == [1]
    empty = types.SimpleNamespace(shared={}, tables={}, ns={})
    import pytest
    with pytest.raises(RuntimeError, match="no table 'orders_ack'"):
        events_of(empty, "orders_ack").subscribe("s", lambda u, r: None, ["PF"])
