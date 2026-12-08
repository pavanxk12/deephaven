"""Build the deployable wheel for one market and stage it in deploy/ALGO/.

    python tools/build_wheels.py india            today's build for India
    python tools/build_wheels.py us               ... for the US
    python tools/build_wheels.py india --minor 2   a second build on the same day
    python tools/build_wheels.py both             both markets (staged one after the other -- see below)

WHAT IT PRODUCES, in deploy/ALGO/ (git-ignored, see .gitignore):

    algo-<YYYYMMDD>.<minor>+<market>-py3-none-any.whl     the wheel DevOps copies into the prod image
    VERSION                                               e.g. 20261208.1.INDIA
    CHECKSUM                                              the `cksum` line of that wheel
    clear_pf.sh                                           the beginning-of-day PF / registry / limits reset.
                                                          Market-neutral and hand-maintained: a build never
                                                          overwrites it, and warns if it has gone missing.

VERSIONING, from 2026-12-08: YYYYMMDD.<minor>.MARKET.

  * `VERSION` holds the human form, uppercase market: 20261208.1.INDIA
  * the WHEEL carries the PEP 440 form of the same thing: 20261208.1+india
    They differ only because PEP 440 has no way to spell ".INDIA" -- a market is a local version
    label, which is written "+india" and is normalised to lower case by pip. Same build, same number.
  * the market is IN the filename on purpose. DevOps updates one COPY line per release, and
    "which wheel is in this image" is then answerable from the image alone -- the same reason the
    Deephaven base image is pinned by digest.

deploy/ALGO/ holds ONE market at a time: it is the staging area for the box you are about to ship to.
Building the other market REPLACES it, because VERSION can only name one build. `both` therefore
leaves only the second market staged, and says so; build one market, ship it, then build the other.

This script does NOT build a Docker image and never should: `docker build` / `docker compose build`
are DevOps's, on the prod box. See DEPLOY.md.
"""
import argparse
import datetime as dt
import glob
import os
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILD_PY = os.path.join(ROOT, "algo", "_build.py")
DIST = os.path.join(ROOT, "dist")
STAGE = os.path.join(ROOT, "deploy", "ALGO")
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


def posix_cksum(path: str) -> str:
    """The same line `cksum <file>` prints: "<crc> <bytes> <name>".

    Computed here rather than shelled out so the value is identical on Windows and on the box --
    CHECKSUM is compared across that boundary, so it must not depend on which cksum is installed.
    CRC-32/CKSUM: poly 0x04C11DB7, init 0, not reflected, and the file's LENGTH is fed in after the
    data (that length suffix is what makes cksum differ from a plain CRC-32)."""
    table = []
    for i in range(256):
        c = i << 24
        for _ in range(8):
            c = ((c << 1) ^ 0x04C11DB7) & 0xFFFFFFFF if c & 0x80000000 else (c << 1) & 0xFFFFFFFF
        table.append(c)

    crc, n = 0, 0
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 20):
            n += len(chunk)
            for b in chunk:
                crc = ((crc << 8) & 0xFFFFFFFF) ^ table[((crc >> 24) ^ b) & 0xFF]
    length = n
    while length:                                     # then the file's length, least significant byte first
        crc = ((crc << 8) & 0xFFFFFFFF) ^ table[((crc >> 24) ^ (length & 0xFF)) & 0xFF]
        length >>= 8
    crc = (~crc) & 0xFFFFFFFF
    return f"{crc} {n} {os.path.basename(path)}"


def next_minor(day: str, market: str) -> int:
    """1, or one past the highest minor already staged or built for this day and market."""
    seen = []
    for pat in (os.path.join(STAGE, f"algo-{day}.*+{market}-*.whl"),
                os.path.join(DIST, f"algo-{day}.*+{market}-*.whl")):
        for p in glob.glob(pat):
            try:
                seen.append(int(os.path.basename(p).split("-")[1].split("+")[0].split(".")[1]))
            except Exception:
                pass
    return max(seen) + 1 if seen else 1


def write_build(version: str, market: str, built: str, sha: str) -> None:
    original = open(BUILD_PY, encoding="utf-8").read()
    head = original.split("VERSION = ")[0]
    with open(BUILD_PY, "w", encoding="utf-8") as f:
        f.write(f'{head}VERSION = "{version}"\nMARKET = "{market}"\nBUILT = "{built}"\nCOMMIT = "{sha}"\n')


def build_one(market: str, day: str, minor: int, built: str, sha: str) -> tuple[str, str]:
    """Build the wheel and stage it. Returns (wheel path in deploy/ALGO, VERSION text)."""
    version = f"{day}.{minor}+{market}"                      # PEP 440: the market is a local label
    human = f"{day}.{minor}.{market.upper()}"                # what VERSION holds
    write_build(version, market, built, sha)
    before = set(os.listdir(DIST)) if os.path.isdir(DIST) else set()
    shutil.rmtree(os.path.join(ROOT, "build"), ignore_errors=True)    # setuptools caches the package tree
    r = subprocess.run([sys.executable, "-m", "build", "--wheel"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode:
        print(r.stdout[-3000:], r.stderr[-3000:])
        raise SystemExit(f"build failed for {market}")
    made = sorted(set(os.listdir(DIST)) - before)
    if not made:
        raise SystemExit(f"build produced no new wheel for {market} (is dist/ stale?)")
    name = made[-1]

    os.makedirs(STAGE, exist_ok=True)
    for old in glob.glob(os.path.join(STAGE, "*.whl")):      # ONE market staged at a time
        os.remove(old)
    staged = os.path.join(STAGE, name)
    shutil.copyfile(os.path.join(DIST, name), staged)
    with open(os.path.join(STAGE, "VERSION"), "w", encoding="utf-8", newline="\n") as f:
        f.write(human + "\n")
    with open(os.path.join(STAGE, "CHECKSUM"), "w", encoding="utf-8", newline="\n") as f:
        f.write(posix_cksum(staged) + "\n")
    return staged, human


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("markets", nargs="*", default=["india"],
                    help="india | us | both  (default: india)")
    ap.add_argument("--minor", type=int, default=None, help="override the minor; default is the next unused one")
    ap.add_argument("--day", default=None, help="override YYYYMMDD (for a rebuild of an earlier day)")
    args = ap.parse_args()

    markets = list(MARKETS) if args.markets == ["both"] else [m.lower() for m in args.markets]
    for m in markets:
        if m not in MARKETS:
            raise SystemExit(f"unknown market {m!r}; use india, us or both")

    now = dt.datetime.now(dt.timezone.utc)
    day = args.day or now.strftime("%Y%m%d")
    built = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    sha = commit()
    if sha.endswith("+dirty"):
        print(f"WARNING: building from a dirty tree ({sha}). The wheel records it, but commit first if you can.\n")

    keep = open(BUILD_PY, encoding="utf-8").read()
    os.makedirs(DIST, exist_ok=True)
    made = []
    try:
        for m in markets:
            minor = args.minor if args.minor is not None else next_minor(day, m)
            made.append((m,) + build_one(m, day, minor, built, sha))
    finally:
        with open(BUILD_PY, "w", encoding="utf-8") as f:                 # never leave a market in the tree
            f.write(keep)

    print(f"built from {sha or 'an unknown commit'} at {built}")
    for m, path, human in made:
        print(f"\n  {m}: {human}")
        print(f"    wheel    deploy/ALGO/{os.path.basename(path)}  ({os.path.getsize(path):,} bytes)")
        print(f"    VERSION  {human}")
        print(f"    CHECKSUM {posix_cksum(path)}")
    if len(made) > 1:
        print(f"\nNOTE: deploy/ALGO/ now holds ONLY {made[-1][0]} -- VERSION names one build. Build one market,")
        print("      ship it, then build the other. See DEPLOY.md.")
    print("\nNext: DEPLOY.md. This script never builds a Docker image -- that is DevOps's, on the box.")


if __name__ == "__main__":
    main()
