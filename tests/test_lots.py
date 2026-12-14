"""The lot sizes the US money figures are multiplied by (algo/data/symbols.py)."""
import types

import pandas as pd

from algo.data.symbols import lots_of_tokens


def test_lot_sizes_come_from_the_master_options_and_futures_and_unknown_ones_are_left_out():
    master = types.SimpleNamespace(
        opt=pd.DataFrame({"Token": [11655, 11656, 11657], "lot": [100.0, 100.0, float("nan")]}),
        futs=pd.DataFrame({"fut_token": [500, 501], "lot": [50.0, 0.0]}))
    assert lots_of_tokens(master) == {11655: 100.0, 11656: 100.0, 500: 50.0}      # NaN and 0 are "not known": the query then counts 1


def test_a_master_without_lot_columns_gives_no_lot_sizes():
    master = types.SimpleNamespace(opt=pd.DataFrame({"Token": [1]}), futs=None)
    assert lots_of_tokens(master) == {}
