"""Translate completed UTC signals into next-close model positions."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone


def execution_dates(signal_date: date) -> tuple[date, date]:
    """Closing trade date and first close at which that trade earned a return."""
    return signal_date + timedelta(days=1), signal_date + timedelta(days=2)


def signal_weight(row: dict) -> float | None:
    # Older records store an ungated volatility multiplier even during CASH.
    if row["regime"] == "CASH":
        return 0.0
    return row.get("overlay_weight_pct") if row["regime"] == "LONG" else None


def snapshot(rows: list[dict], now: datetime) -> dict | None:
    """Rows are newest first. A signal alone cannot establish a prior position."""
    if not rows:
        return None
    signal = rows[0]
    day = signal["date"]
    execution, first_return = execution_dates(day)
    previous = rows[1] if len(rows) > 1 else None
    if previous and (previous["date"] != day - timedelta(days=1)
                     or previous["ma_n"] != signal["ma_n"]):
        previous = None

    # The first scheduled check is half an hour after the UTC day ends.
    due = (now.astimezone(timezone.utc) - timedelta(minutes=30)).date() - timedelta(days=1)
    return {
        **signal,
        "overlay_weight_pct": signal_weight(signal),
        "position_at_close": previous["regime"] if previous else None,
        "position_weight_pct": signal_weight(previous) if previous else None,
        "execution_close": execution,
        "first_return_close": first_return,
        "expected_date": due,
        "stale": day < due,
    }
