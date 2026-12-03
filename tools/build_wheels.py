"""Build one wheel per market: algo-0.1.0+us and algo-0.1.0+india.

    python tools/build_wheels.py              both
    python tools/build_wheels.py us           just one

Be clear about what this does and does not do. The `algo` package is ONE library with the market as a runtime
switch (install(ns, "NSE" | "US")), and both wheels contain exactly the same modules. What two wheels buy is:

  * provenance -- `algo.build_info()` on a box says which market's wheel it is, when it was built, and from
    which commit, so "what is actually running on 130" stops being a question;
  * an independent deploy cadence -- the US boxes can take a change the India boxes have not taken yet, because
    the two are different files with different versions, rather than "the wheel";
  * a guard -- install() refuses to start a wheel built for the other market.

It does NOT make the code differ. A change to shared code (the console, the bridge, the straddle series) is in
BOTH wheels. Anything that must behave differently per market has to be gated on app.market.code where it lives;
packaging cannot do it for you.
"""
import argparse
import datetime as dt
import os
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILD_PY = os.path.join(ROOT, "algo", "_build.py")
DIST = os.path.join(ROOT, "dist")
BASE = "0.1.0"
MARKETS = ("us", "india")


def commit() -> str:
    try:
        out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT,
                             capture_output=True, text=True, timeout=20)
        head = out.stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT,
                               capture_output=True, text=True, timeout=20).stdout.strip()
        return head + ("+dirty" if dirty else "")
    except Exception:
        return ""


def write_build(market: str, built: str, sha: str) -> None:
    original = open(BUILD_PY, encoding="utf-8").read()
    head = original.split('VERSION = ')[0]
    version = BASE if market == "any" else f"{BASE}+{market}"
    with open(BUILD_PY, "w", encoding="utf-8") as f:
        f.write(f'{head}VERSION = "{version}"\nMARKET = "{market}"\nBUILT = "{built}"\nCOMMIT = "{sha}"\n')


def build_one(market: str, built: str, sha: str) -> str:
    write_build(market, built, sha)
    before = set(os.listdir(DIST)) if os.path.isdir(DIST) else set()
    r = subprocess.run([sys.executable, "-m", "build", "--wheel"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode:
        print(r.stdout[-3000:], r.stderr[-3000:])
        raise SystemExit(f"build failed for {market}")
    made = sorted(set(os.listdir(DIST)) - before)
    if not made:
        raise SystemExit(f"build produced no new wheel for {market} (is dist/ stale?)")
    return made[-1]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("markets", nargs="*", choices=list(MARKETS), help="default: both")
    args = ap.parse_args()
    markets = args.markets or list(MARKETS)

    built = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sha = commit()
    if sha.endswith("+dirty"):
        print(f"WARNING: building from a dirty tree ({sha}). The wheel will say so, but commit first if you can.")
    keep = open(BUILD_PY, encoding="utf-8").read()
    shutil.rmtree(os.path.join(ROOT, "build"), ignore_errors=True)
    os.makedirs(DIST, exist_ok=True)
    made = []
    try:
        for m in markets:
            shutil.rmtree(os.path.join(ROOT, "build"), ignore_errors=True)   # setuptools caches the package tree
            made.append((m, build_one(m, built, sha)))
    finally:
        with open(BUILD_PY, "w", encoding="utf-8") as f:                     # never leave a market in the tree
            f.write(keep)

    print(f"\nbuilt from {sha or 'an unknown commit'} at {built}")
    for m, name in made:
        p = os.path.join(DIST, name)
        import hashlib
        md5 = hashlib.md5(open(p, "rb").read()).hexdigest()
        print(f"  {m:6} {name}\n         {os.path.getsize(p):,} bytes  md5 {md5}")
    print("\nOn the box:  pip install --force-reinstall <file>       (pip sees 0.1.0+us and 0.1.0+india as the\n"
          "             same base version, so an upgrade between them needs the flag)\n"
          "Then:        python -c 'import algo; print(algo.build_info())'")


if __name__ == "__main__":
    main()
