"""Watermark logic for the extract, kept free of database and file code so it can be unit tested."""

from __future__ import annotations

import datetime as dt

EPOCH = dt.datetime(1970, 1, 1)

Window = tuple[dt.datetime, dt.datetime]  # [low, high): low inclusive, high exclusive


def compute_window(history: dict[dt.date, Window], run_date: dt.date) -> tuple[Window, bool]:
    """The time window a table's extract for `run_date` should pull.

    history: windows already used for this table, keyed by run date (from etl_watermarks).

    - A date that already ran reuses its recorded window, so a rerun pulls the same rows.
    - A new date starts where the latest earlier run stopped (the watermark) and ends at
      midnight after the run date. If days were skipped, this window covers them too,
      so nothing is lost.
    - The first run starts at the epoch and picks up all history.

    Returns (window, is_rerun).
    """
    if run_date in history:
        return history[run_date], True
    earlier_highs = [high for day, (_, high) in history.items() if day < run_date]
    low = max(earlier_highs) if earlier_highs else EPOCH
    high = dt.datetime.combine(run_date + dt.timedelta(days=1), dt.time.min)
    return (low, high), False
