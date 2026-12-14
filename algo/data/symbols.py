"""token -> Symbol lookup as a small static table, joined into big ticking tables instead of storing a text per row."""
from __future__ import annotations

import pandas as pd


def symbol_table(symbol_of: dict, tokens=None):
    """Static table (token, Symbol). With `tokens`, only those instruments, so the join table stays small."""
    from deephaven.pandas import to_table
    if tokens is None:
        keys, names = list(symbol_of), list(symbol_of.values())
    else:
        keys = [int(t) for t in tokens if int(t) in symbol_of]
        names = [symbol_of[t] for t in keys]
    return to_table(pd.DataFrame({"token": pd.Series(keys, dtype="int64"), "Symbol": pd.Series(names, dtype="object")}))


def kind_of_tokens(master) -> dict:
    """token -> "OPT" / "FUT" / "EQ", from the contract master's own option, future and equity lists (not from the symbol text)."""
    out: dict = {}
    for frame, col, kind in ((master.eqs, "eq_token", "EQ"), (master.futs, "fut_token", "FUT"), (master.opt, "Token", "OPT")):
        if frame is not None and col in frame.columns:
            for tok in frame[col].dropna().astype("int64"):
                out[int(tok)] = kind
    return out


def kind_table(master):
    """Static table (token, Kind) for the console's expense and its Futures / Options / Equity filter."""
    from deephaven.pandas import to_table
    kinds = kind_of_tokens(master)
    return to_table(pd.DataFrame({"token": pd.Series(list(kinds), dtype="int64"), "Kind": pd.Series(list(kinds.values()), dtype="object")}))


def divisors_of_tokens(master) -> dict:
    """token -> the contract file's own Divisor (US equities 100, US options 10000, NSE 100): how many raw price units make one currency unit."""
    return {int(t): float(d) for t, d in master.divisor_of.items() if d}


def divisor_table(master):
    """Static table (token, Divisor) so the console divides every price by ITS contract's divisor, not one number for the whole market."""
    from deephaven.pandas import to_table
    d = divisors_of_tokens(master)
    return to_table(pd.DataFrame({"token": pd.Series(list(d), dtype="int64"), "Divisor": pd.Series(list(d.values()), dtype="float64")}))


def lots_of_tokens(master) -> dict:
    """token -> lot size, from the master's options and futures (the contract file's LotSize). Tokens with no usable lot size are left out."""
    out: dict = {}
    for frame, col in ((master.opt, "Token"), (master.futs, "fut_token")):
        if frame is not None and col in frame.columns and "lot" in frame.columns:
            for tok, lot in zip(frame[col], frame["lot"]):
                if tok == tok and lot == lot and lot >= 1:
                    out[int(tok)] = float(lot)
    return out


def lot_table(master):
    """Static table (token, Lot). On a market whose fills come back in LOTS (the US), money is lots x Lot x price, so the position and
    limit queries multiply by it; a token it does not hold (an equity, lot 1) counts as 1."""
    from deephaven.pandas import to_table
    lots = lots_of_tokens(master)
    return to_table(pd.DataFrame({"token": pd.Series(list(lots), dtype="int64"), "Lot": pd.Series(list(lots.values()), dtype="float64")}))
