import datetime as dt

from extract.windows import EPOCH, compute_window


def midnight(day: dt.date) -> dt.datetime:
    return dt.datetime.combine(day, dt.time.min)


D1, D2, D3 = dt.date(2026, 12, 1), dt.date(2026, 12, 2), dt.date(2026, 12, 3)


def test_first_run_starts_at_epoch():
    (low, high), rerun = compute_window({}, D1)
    assert (low, high, rerun) == (EPOCH, midnight(D2), False)


def test_next_day_starts_at_the_watermark():
    history = {D1: (EPOCH, midnight(D2))}
    (low, high), rerun = compute_window(history, D2)
    assert (low, high, rerun) == (midnight(D2), midnight(D3), False)


def test_rerun_reuses_the_recorded_window():
    history = {D1: (EPOCH, midnight(D2)), D2: (midnight(D2), midnight(D3))}
    window, rerun = compute_window(history, D1)
    assert window == (EPOCH, midnight(D2)) and rerun


def test_skipped_day_is_covered_by_the_next_run():
    history = {D1: (EPOCH, midnight(D2))}
    (low, high), _ = compute_window(history, D3)  # D2 never ran
    assert low == midnight(D2) and high == midnight(D3 + dt.timedelta(days=1))
