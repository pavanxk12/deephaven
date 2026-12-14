"""Live check of the Hub on a running Deephaven server. Read-only: it sends no orders and changes no strategy.

    python tools/hub_check.py 192.168.1.130            # stats + a 15 s probe on the NIFTY future
    python tools/hub_check.py 192.168.1.130 --secs 30 --token 58875

What it does, inside the server session:
1. Prints stats() of every price Hub (app.shared["hubs"]) and order EventHub (app.shared["event_hubs"]):
   updates, rows, tokens followed, decode and per-subscriber callback p50/p95/p99/max, errors.
2. Probe: subscribes a dummy subscriber "hub_probe" to the fo_market_data Hub, tracks one token, counts ticks for --secs,
   then compares hub.price(token) with the feed's own row (read OUTSIDE the listener), and stops the probe.
   PASS = ticks arrived, the cached price is close to the feed, the probe had no callback errors, and after stop()
   the token is no longer followed by the probe (other strategies' tokens are untouched).
"""
import argparse
import json
import time

from pydeephaven import Session

SETUP = r'''
import json as _hj, time as _ht
from algo.core.app import current as _hc
from algo.strategy.hub import hub_of as _hub_of
_happ = _hc()
_hprobe = {"ticks": 0, "rows": 0, "first": None, "last": None}
def _hon_tick(update, is_replay):
    for kind in ("added", "modified"):
        ch = getattr(update, kind)(["token", "ltp"])
        if ch:
            n = len(ch["token"]); _hprobe["rows"] += n
            if n:
                _hprobe["last"] = float(ch["ltp"][-1]); _hprobe["first"] = _hprobe["first"] or _hprobe["last"]
    _hprobe["ticks"] += 1
_hhub = _hub_of(_happ, "fo_market_data")
_hhub_tokens_before = len(_hhub._owners)
_hsub = _hhub.subscribe("hub_probe", _hon_tick, ["token", "ltp"])
_hsub.track(TOKEN)
'''

REPORT = r'''
_hr = {}
_hr["hubs"] = {n: h.stats() for n, h in _happ.shared.get("hubs", {}).items()}
_hr["event_hubs"] = {n: h.stats() for n, h in _happ.shared.get("event_hubs", {}).items()}
_hr["probe"] = dict(_hprobe, errors=_hsub.errors)
_px = _hhub.price(TOKEN)
_hr["hub_price"] = _px._asdict() if _px else None
try:
    from deephaven.pandas import to_pandas as _tp
    _df = _tp(_happ.table("fo_market_data").where(f"token == {TOKEN}").view(["ltp"]))
    _hr["feed_ltp"] = float(_df["ltp"].iloc[-1]) if len(_df) else None
except Exception as e:
    _hr["feed_ltp_err"] = repr(e)
_hsub.stop()
_ht.sleep(1)
_hr["probe_after_stop"] = {"in_subs": "hub_probe" in _hhub._subs,
                           "token_owners": [s.name for s in _hhub._owners.get(TOKEN, ())]}
_hr["tokens_followed_before"] = _hhub_tokens_before
_hr["tokens_followed_after"] = len(_hhub._owners)
from deephaven import new_table as _hnt
from deephaven.column import string_col as _hsc
hub_check_out = _hnt([_hsc("J", [_hj.dumps(_hr, default=str)])])
'''

CLEAN = "for _x in [k for k in list(globals()) if k.startswith('_h') or k == 'hub_check_out']:\n    globals().pop(_x, None)"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("host")
    ap.add_argument("--port", type=int, default=10000)
    ap.add_argument("--token", type=int, default=58875, help="a token that ticks (default: NIFTY future)")
    ap.add_argument("--secs", type=float, default=15)
    a = ap.parse_args()

    s = Session(host=a.host, port=a.port)
    try:
        s.run_script(SETUP.replace("TOKEN", str(a.token)))
        time.sleep(a.secs)
        s.run_script(REPORT.replace("TOKEN", str(a.token)))
        r = json.loads(s.open_table("hub_check_out").to_arrow().to_pydict()["J"][0])
    finally:
        try:
            s.run_script("try:\n    _hsub.stop()\nexcept Exception:\n    pass\n" + CLEAN)
        finally:
            s.close()

    print(json.dumps(r, indent=1))
    p, hp, fl = r["probe"], r.get("hub_price"), r.get("feed_ltp")
    checks = {
        "ticks arrived": p["ticks"] > 0 and p["rows"] > 0,
        "no probe callback errors": p["errors"] == 0,
        "hub price matches feed (0.5%)": bool(hp and fl) and abs(hp["ltp"] - fl) <= 0.005 * abs(fl),
        "probe gone after stop": not r["probe_after_stop"]["in_subs"]
                                 and "hub_probe" not in r["probe_after_stop"]["token_owners"],
        "no subscriber errors in any hub": all(sub["errors"] == 0 for h in list(r["hubs"].values()) + list(r["event_hubs"].values())
                                               for sub in h["subscribers"].values()),
    }
    print()
    for k, ok in checks.items():
        print(("PASS " if ok else "FAIL ") + k)
    raise SystemExit(0 if all(checks.values()) else 1)


if __name__ == "__main__":
    main()
