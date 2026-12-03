"""algo - plugin framework for the Deephaven trading stack.

    import algo; algo.install(globals(), "NSE")      # once per session (or from init.py)
    master_build()
    candles_start()
    straddle_start(0)

Every component is a `Plugin` with start() / stop(); `app.run` replaces a running plugin of the same name.
Pure logic (aggregation, straddle maths) is separate from the Deephaven wiring and unit tested.
"""
from algo._build import BUILT, COMMIT, MARKET, VERSION
from algo.api import install
from algo.core.app import App, MissingDependency, connect, current, reload
from algo.core.config import MARKETS, NSE, US, Market, Paths
from algo.comms.nats_service import NatsConfig, NatsService, Reply
from algo.core.plugin import Plugin
from algo.data.candles import Candles
from algo.data.master import Master
from algo.data.store import Eod, History
from algo.series.straddle import Straddle, StraddleConfig
from algo.strategy.book import Book
from algo.strategy.registry import Claim, PortfolioRegistry, Registry
from algo.strategy.bridge import Bridge
from algo.strategy.config import BridgeConfig

def build_info() -> str:
    """Which wheel this is, in one line. The first question to ask of a box that is not behaving."""
    where = f" from {COMMIT}" if COMMIT else ""
    when = f", built {BUILT}" if BUILT else ""
    return f"algo {VERSION} ({'market-neutral build' if MARKET == 'any' else MARKET}{where}{when})"


def __getattr__(name):                      # the console needs deephaven.ui, so it is imported on first use
    if name in ("Console", "ConsoleConfig"):
        from algo import ui
        return getattr(ui, name)
    raise AttributeError(f"module 'algo' has no attribute {name!r}")


__all__ = [
    "install",
    "App", "MissingDependency", "connect", "current", "reload", "MARKETS", "NSE", "US", "Market", "Paths", "Plugin",
    "Master", "Candles", "Eod", "History", "Straddle", "StraddleConfig",
    "NatsService", "NatsConfig", "Reply", "PortfolioRegistry", "Registry", "Claim", "Book", "Bridge", "BridgeConfig", "Console", "ConsoleConfig",
]
