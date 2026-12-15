from zoneinfo import ZoneInfo

from algo.data.candles import CandleAggregator, LttParser

IST = ZoneInfo("Asia/Kolkata")


def test_ltt_nse_format():
    p = LttParser("%d-%m-%Y %H:%M", IST)
    a = p("14-10-2026 10:15:30")
    assert a is not None and p("14-10-2026 10:15:31") == a + 1
    assert p("14-10-2026 10:16:00") == a + 30


def test_ltt_us_format_with_milliseconds():
    p = LttParser("%Y-%m-%dT%H:%M", IST)
    assert p("2026-10-14T10:15:30.123") == p("2026-10-14T10:15:30")
    assert p("2026-10-14T10:15:30.123") is not None


def test_ltt_rejects_garbage():
    p = LttParser("%d-%m-%Y %H:%M", IST)
    for bad in ("", "abc", "14-10-2026 10:15", "xx-yy-zzzz 10:15:30", "14-10-2026 10:15:ab"):
        assert p(bad) is None


def collect():
    out = []
    return out, (lambda *c: out.append(c))


def test_candle_ohlc_and_volume_delta():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0)
    for sec, price, vol in ((60, 10, 100), (70, 12, 110), (80, 9, 130), (119, 11, 140), (125, 20, 150)):
        agg.tick(1, price, vol, sec)
    # first tick of the minute starts the candle; the next minute closes it
    assert out == [(1, 60, 10, 12, 9, 11, 40, 0.0)]          # volume 140 - first_vol 100
    agg.flush(180)
    assert out[1] == (1, 120, 20, 20, 20, 20, 10, 0.0)  # 150 - 140 carried from the previous candle; di 0.0: no depth given


def test_di_is_summed_per_bar_and_resets_at_the_next_bar():
    """Each tick's di is added to its bar; a depth-only update (add_di) goes to the open bar; a new bar starts from 0."""
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0)
    agg.tick(1, 10, 100, 60, 0.5)
    agg.tick(1, 12, 110, 70, -0.25)
    agg.add_di(1, 0.25)                                 # the book moved, no trade
    agg.add_di(2, 0.9)                                  # no open bar for token 2: dropped
    agg.flush(120)
    assert out[0][:7] == (1, 60, 10, 12, 10, 12, 10) and out[0][7] == 0.5

    agg.tick(1, 11, 140, 125, 0.1)
    agg.flush(180)
    assert out[1][7] == 0.1
    assert len(out) == 2


def test_di_of_a_feed_batch_is_the_five_level_imbalance():
    import numpy as np
    from algo.data.candles import Candles
    NULL = -2147483648                                  # Deephaven's null int
    ch = {"b0q": [30, 0, NULL], "b1q": [10, 0, 5], "b2q": [0, 0, 0], "b3q": [0, 0, 0], "b4q": [0, 0, 0],
          "a0q": [10, 0, 5], "a1q": [10, 0, 0], "a2q": [0, 0, 0], "a3q": [0, 0, 0], "a4q": [0, 0, 0]}
    di = Candles._di(ch, 3)
    assert np.allclose(di, [(40 - 20) / 60, 0.0, 0.0])   # empty book -> 0; a null level counts as 0


def test_ticks_before_start_build_nothing_but_track_volume():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=120)
    agg.tick(1, 10, 500, 61)
    agg.tick(1, 11, 520, 130)
    agg.flush(1000)
    assert out == [(1, 120, 11, 11, 11, 11, 20, 0.0)]        # 520 - 500 seen before the start


def test_late_tick_is_ignored():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0)
    agg.tick(1, 10, 100, 130)
    agg.tick(1, 99, 100, 70)                            # older minute
    agg.flush(1000)
    assert out[0][2:6] == (10, 10, 10, 10)


def test_flush_only_closes_finished_minutes():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0)
    agg.tick(1, 10, 1, 60)
    agg.tick(2, 10, 1, 125)
    agg.flush(120)
    assert [c[0] for c in out] == [1]


def test_duplicate_trades_are_detected():
    agg = CandleAggregator(lambda *c: None, 0)
    assert agg.is_new(1, "t", 5)
    agg.mark(1, "t", 5)
    assert not agg.is_new(1, "t", 5) and agg.is_new(1, "t", 6)


def test_30_second_candles():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0, bucket=30)
    for sec, price, vol in ((60, 10, 100), (75, 12, 110), (91, 9, 130), (130, 11, 140)):
        agg.tick(1, price, vol, sec)
    # bars start at 60, 90, 120: the first two are closed by the arrival of later bars
    assert [(c[1], c[2], c[3], c[4], c[5]) for c in out] == [(60, 10, 12, 10, 12), (90, 9, 9, 9, 9)]
    agg.flush(150)
    assert out[2][1] == 120


def test_5_minute_candles_align_to_the_epoch():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0, bucket=300)
    for sec, price in ((299, 1), (300, 2), (450, 5), (599, 3), (600, 7)):
        agg.tick(1, price, 10, sec)
    assert [(c[1], c[2], c[3], c[4], c[5]) for c in out] == [(0, 1, 1, 1, 1), (300, 2, 5, 2, 3)]


def test_flush_uses_the_bar_start():
    out, emit = collect()
    agg = CandleAggregator(emit, start_min=0, bucket=300)
    agg.tick(1, 1, 1, 310)
    agg.flush(300)                                     # the bar starting at 300 is not before 300
    assert out == []
    agg.flush(600)
    assert len(out) == 1
