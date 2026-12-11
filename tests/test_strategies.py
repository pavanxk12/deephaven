"""The strategy base classes (algo.strategies)."""
import types

import pytest

from algo import strategies as st


def test_the_shared_engine_section_sits_under_a_strategys_own_engine_keys():
    merged = st.merge_engine({"SERVERCODE": 1, "ACCOUNT": "A", "strategyname": "LimitOrder"}, {"strategyname": "MultiCross", "MAX_TRIES": 3})
    assert merged == {"strategyname": "MultiCross", "MAX_TRIES": 3, "SERVERCODE": 1, "ACCOUNT": "A"}
    assert list(merged)[0] == "strategyname"                                  # the plugin name stays the first payload field
    assert st.merge_engine({"SERVERCODE": 1}, None) == {"SERVERCODE": 1}


def test_load_params_merges_the_engine_section(tmp_path):
    ini = tmp_path / "params.ini"
    ini.write_text('[engine]\nSERVERCODE = 9\nACCOUNT = "X"\n\n[a]\nUSER = 3\nEXIT_AT = 15:10\nENGINE = {"strategyname": "CrossOrder"}\n\n'
                   '[b]\nUSER = 4\n', encoding="utf-8")
    a = st.load_params("a", "india", str(ini))
    assert a["ENGINE"] == {"strategyname": "CrossOrder", "SERVERCODE": 9, "ACCOUNT": "X"} and a["EXIT_AT"] == "15:10"
    assert st.load_params("b", "india", str(ini))["ENGINE"] == {"SERVERCODE": 9, "ACCOUNT": "X"}     # nothing of its own: all shared


class Demo(st.IndiaStrategy):
    NAME, MARKET = "demo", "india"

    def build(self):
        pass


def demo(**p):
    s = Demo({"USER": 3, "STRATEGY": "demo", "WINDOW_START": "09:30", "WINDOW_END": "15:00", "EXIT_AT": "15:10", **p})
    open_ = {"A": {"state": "open", "roll": True}, "B": {"state": "open"}}
    left = []
    s.bind(positions=lambda: open_, leave=lambda k, why: left.append((k, why)))
    return s, open_, left


def test_the_values_build_passes_win_and_set_the_identity_and_the_time_window():
    s, _, _ = demo()
    assert (s.user, s.strategy, str(s.exit_at), s.window[0].hour) == (3, "demo", "15:10:00", 9)
    s.use({"USER": 4, "EXIT_AT": st.as_time("14:00"), "NOT_A_PARAM": 1, "P": {}})
    assert s.user == 4 and str(s.exit_at) == "14:00:00" and "NOT_A_PARAM" not in s.P and "P" not in s.P


def test_exit_leaves_every_open_position_or_one_and_never_rolls():
    s, open_, left = demo()
    s.exit("B")
    assert left == [("B", "exit_all")]
    s.exit()
    assert left[1:] == [("A", "exit_all"), ("B", "exit_all")] and open_["A"]["roll"] is False


def test_pause_stops_new_entries_only_and_the_stop_runs_once(monkeypatch):
    s, _, _ = demo()
    assert s.may_enter()
    s.pause()
    assert not s.may_enter()
    s.entries_paused = False
    calls = []
    monkeypatch.setattr(st._auto, "algo_stop", lambda name, **k: calls.append((name, k)))
    monkeypatch.setattr(st, "current", lambda: types.SimpleNamespace(shared={}))
    torn = []
    s.on_teardown(lambda: torn.append(1))
    s.stop()
    s.stop()
    assert calls == [("demo", {"pause": False})] and torn == [1] and s.stopping and not s.may_enter()


def test_bind_refuses_an_unknown_hook():
    s, _, _ = demo()
    with pytest.raises(ValueError, match="unknown hook"):
        s.bind(levae=print)


def test_the_strategies_table_gets_a_row_per_change_and_shows_the_latest_per_section(monkeypatch):
    import sys
    rows, published = [], {}

    class Writer:
        def __init__(self, cols):
            self.table = types.SimpleNamespace(last_by=lambda by: ("last_by", by))

        def write_row(self, *r):
            rows.append(r)

    dh = types.ModuleType("deephaven")
    dh.DynamicTableWriter = Writer
    dh.dtypes = types.SimpleNamespace(string="s", int64="i")
    monkeypatch.setitem(sys.modules, "deephaven", dh)
    app = types.SimpleNamespace(shared={}, publish=lambda name, t: published.__setitem__(name, t))
    monkeypatch.setattr(st, "current", lambda: app)
    st.record("demo", "loaded", cls=Demo)
    s, _, _ = demo()
    s.pause()
    s.resume.__func__                                                     # (resume would switch sending on: not called here)
    assert published["strategies"] == ("last_by", "Section") and "strategies_log" in published
    assert [(r[0], r[1], r[2], r[3], r[5]) for r in rows] == [("demo", "demo", "india", "Demo", "loaded"), ("demo", "demo", "india", "Demo", "paused")]
    assert rows[1][4] == 3


def test_no_session_means_no_table_and_no_error(monkeypatch):
    monkeypatch.setattr(st, "current", lambda: (_ for _ in ()).throw(RuntimeError("no app")))
    st.record("demo", "loaded")
