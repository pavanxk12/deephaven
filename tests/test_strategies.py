"""The strategy base classes (algo.strategies) and the console's strategy buttons (algo.ui.controls)."""
import types

import pytest

from algo import strategies as st
from algo.ui import controls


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


# ---- the console's strategy buttons ----------------------------------------------------------------------------------------------
def console_app(running=True):
    seen = []
    api = types.SimpleNamespace(**{f"algo_{a}": (lambda *x, _a=a: seen.append((_a, x))) for a in ("start", "stop", "exit", "pause", "resume")})
    api.algo_status = lambda name: print(f"{name}: detail")
    obj = types.SimpleNamespace(summary=lambda: "demo: sending ON, 0 open position(s)", entries_paused=True)
    shared = {"strategy_api": api, "strategy_known": {"demo": "demo_section"}, "strategies": {"demo": obj} if running else {}}
    return types.SimpleNamespace(shared=shared), seen


def test_a_window_shows_the_strategy_line_only_for_a_strategy_class():
    app, _ = console_app()
    assert controls.strategy_line(app, "demo").startswith("demo: sending ON") and controls.strategy_paused(app, "demo")
    assert controls.strategy_line(app, "plain_script") is None and controls.strategy_line(app, None) is None
    assert controls.strategy_line(console_app(running=False)[0], "demo") == "demo: stopped"
    assert controls.strategy_status(app, "demo") == "demo: detail"


def test_the_buttons_run_the_algo_functions_off_the_ui_thread():
    app, seen = console_app()
    jobs = []
    for action in ("stop", "exit", "pause", "resume"):
        assert controls.strategy_action(app, "demo", action, jobs.append) == ""
    assert controls.strategy_action(app, "demo", "start", jobs.append) == "demo is already running"
    for job in jobs:
        job()
    assert seen == [("stop", ("demo",)), ("exit", ("demo",)), ("pause", ("demo",)), ("resume", ("demo",))]


def test_start_needs_a_stopped_known_strategy_and_starts_it_by_its_section():
    app, seen = console_app(running=False)
    jobs = []
    assert controls.strategy_action(app, "demo", "stop", jobs.append) == "demo is not running (Start it)"
    assert controls.strategy_action(app, "demo", "start", jobs.append) == ""
    jobs[0]()
    assert seen == [("start", ("demo_section",))]
    assert "not a strategy class" in controls.strategy_action(app, "other", "start", jobs.append)
