"""Parity: the C++ params.ini reader (core/params.cpp) must read every section exactly as algo/strategies.py load_params.

    python3 cpp/tests/parity/params_parity.py --bin cpp/build/params_dump

Runs the real load_params (reference/algo/strategies.py; the Deephaven-only modules it imports are stubbed) on the India and
US params.ini of algo-refactor-strategies (reference/params/), section by section, and a corpus of tricky values through
the same literal rules (_value_of, else the stripped text). Floats compare by value, sets as sorted members.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import subprocess
import sys
import tempfile
import types

HERE = os.path.dirname(os.path.abspath(__file__))
REF = os.path.join(HERE, "reference")
sys.path.insert(0, REF)
for name in ("algo.automation", "algo.core.app"):                 # strategies.py imports these; load_params needs neither
    mod = types.ModuleType(name)
    mod.current = lambda: (_ for _ in ()).throw(RuntimeError("no session"))
    sys.modules[name] = mod
import algo  # noqa: E402
algo.automation = sys.modules["algo.automation"]
from algo import strategies as S  # noqa: E402


def tag(v):
    if v is None:
        return {"t": "none"}
    if isinstance(v, bool):
        return {"t": "bool", "v": v}
    if isinstance(v, int):
        return {"t": "int", "v": v}
    if isinstance(v, float):
        return {"t": "float", "v": v}
    if isinstance(v, str):
        return {"t": "str", "v": v}
    if isinstance(v, list):
        return {"t": "list", "v": [tag(x) for x in v]}
    if isinstance(v, tuple):
        return {"t": "tuple", "v": [tag(x) for x in v]}
    if isinstance(v, (set, frozenset)):
        return {"t": "set", "v": [tag(x) for x in sorted(v, key=repr)]}
    if isinstance(v, dict):
        return {"t": "dict", "v": [[tag(k), tag(x)] for k, x in v.items()]}
    return {"t": "other", "v": repr(v)}


def literal(text):
    """One value as _section stores it."""
    try:
        return S._value_of(ast.parse(text.strip(), mode="eval").body)
    except (ValueError, SyntaxError, TypeError):
        return text.strip()


CORPUS = [
    "1", "-1", "+1", "--2", "0", "00", "09", "1_000", "0x1F", "0o17", "0b101", "0x_ff", "1.", ".5", "1.5e3", "1E-3", "1_0.5",
    "09.5", "1e400", "-0.0", "1j", "True", "False", "None", "+True", "-True", "-False", "not True", "~1",
    "'a'", '"a"', "'it''s'", '"a" "b"', "'a' 'b' \"c\"", r"r'\d+'", "u'x'", "b'x'", "f'x'", r"'tab\there'", r"'\x41\u00e9'",
    "'''tri\nple'''", r"'\q'", r"'\101'", "\"q'uote\"", "'d\"q'", r"'a\'b'", r"'\\'", r"'line\
cont'",
    "[]", "[1, 2]", "[1, 2,]", "[1, [2, 3]]", "()", "(1)", "(1,)", "(1, 2)", "1, 2", "1, 2,", "{}", "{1, 2, 2}", "{'a': 1, 'b': 2}",
    "{'a': 1, 'a': 2}", "{1: 'x', 1.0: 'y', True: 'z'}", "{(1, 2): 3}", "{[1]: 2}", "dict()", "dict(a=1, b='x')", "dict(a=1, a=2)",
    "dict(1)", "dict(**x)", "{**x}", "09:20", "15:20:30", "HH:MM", "foo", "a.b", "1 + 2", "-2**2", "[1][0]", "{'a': 1}  # note",
    "[1,\n 2,\n 3]", "1,\n2", "-'a'", "-[1]", "-None", "...", "'unterminated", "[1, 2", "lambda: 1", "1 if 2 else 3",
    "{'k': {'n': [1, (2, 3), {4, 5}], 'f': 1.25}}", "  spaced  ", "'#notacomment'", "dict(ival_pct=0.01, range_pct=0.2,\n  jqty1=1)",
    "9223372036854775807", "-9223372036854775808", "9223372036854775808", "-1, 9223372036854775808", "+-9223372036854775808", "1.7976931348623157e308", "5e-324", "0.1", "1e16", "123456789012345678.0",
]


def has_big_int(v):
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return not -2**63 <= v < 2**63
    if isinstance(v, (list, tuple, set, frozenset)):
        return any(has_big_int(x) for x in v)
    if isinstance(v, dict):
        return any(has_big_int(k) or has_big_int(x) for k, x in v.items())
    return False


def norm(x):
    """JSON from either side -> a comparable structure (floats by value, NaN equal to NaN)."""
    if isinstance(x, dict):
        return tuple(sorted((k, norm(v)) for k, v in x.items()))
    if isinstance(x, list):
        return tuple(norm(v) for v in x)
    if isinstance(x, float) and x != x:
        return "NaN"
    return x


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=os.path.join(HERE, "..", "..", "build", "params_dump"))
    a = ap.parse_args()
    failures = 0
    for market, fname in (("india", "india_params.ini"), ("us", "us_params.ini")):
        path = os.path.join(REF, "params", fname)
        import configparser
        cfg = configparser.ConfigParser(inline_comment_prefixes=None, interpolation=None)
        cfg.optionxform = str
        cfg.read(path, encoding="utf-8")
        for section in cfg.sections():
            if section == S.ENGINE_SECTION:
                continue
            want = [[k, tag(v)] for k, v in S.load_params(section, market, path).items()]
            r = subprocess.run([a.bin, path, section], capture_output=True, text=True)
            if r.returncode:
                print(f"{market}/{section}: C++ failed: {r.stderr.strip()}")
                failures += 1
                continue
            got = json.loads(r.stdout)["items"]
            ok = norm(want) == norm(got)
            failures += not ok
            print(f"{market:5} [{section}] {len(want)} keys {'OK' if ok else 'MISMATCH'}")
            if not ok:
                wk, gk = [k for k, _ in want], [k for k, _ in got]
                if wk != gk:
                    print("   keys python:", wk, "\n   keys c++:   ", gk)
                for (k, w), (_, g) in zip(want, got):
                    if norm(w) != norm(g):
                        print(f"   {k}: python {w}\n   {' ' * len(k)}  c++    {g}")
    with tempfile.NamedTemporaryFile("w", suffix=".hex", delete=False) as f:
        for text in CORPUS:
            f.write(text.encode("utf-8").hex() + "\n")
        corpus = f.name
    try:
        r = subprocess.run([a.bin, "--literals", corpus], capture_output=True, text=True, check=True)
    finally:
        os.unlink(corpus)
    lines = r.stdout.splitlines()
    bad = 0
    for text, line in zip(CORPUS, lines):
        w, g = tag(literal(text)), json.loads(line)
        if w["t"] == "other" and g == {"t": "str", "v": text.strip()}:
            print(f"   known: {text!r} is a Python {type(literal(text)).__name__}; C++ has no such value and keeps the text")
            continue
        if has_big_int(literal(text)) and g == {"t": "str", "v": text.strip()}:
            print(f"   known: {text!r} holds an int beyond int64; C++ keeps the text")
            continue
        if norm(w) != norm(g):
            bad += 1
            print(f"   literal {text!r}: python {w}  c++ {g}")
    failures += bad + (len(lines) != len(CORPUS))
    print(f"literals: {len(CORPUS) - bad}/{len(CORPUS)} identical")
    print("ALL IDENTICAL" if not failures else f"{failures} MISMATCHES")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
