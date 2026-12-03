"""Which wheel this is. Rewritten by tools/build_wheels.py for each market, and restored afterwards.

The source tree always holds the neutral values below, so a plain `pip install -e .` and the tests behave as
they always did. A wheel built for a market carries its own copy, which is how a box can be asked what it is
running -- `algo.build_info()` -- and how install() can refuse to start an India wheel against a US market.

The code in `algo` is the same either way: the market is a runtime switch (install(ns, "NSE" | "US")) and always
has been. Two wheels buy provenance and an independent deploy cadence, NOT two different libraries. Anything
that must actually behave differently per market has to be gated on `app.market.code` in the code itself.
"""
VERSION = "0.1.0"
MARKET = "any"          # "us" or "india" in a wheel built by tools/build_wheels.py
BUILT = ""              # UTC timestamp of that build
COMMIT = ""             # the commit it was built from
