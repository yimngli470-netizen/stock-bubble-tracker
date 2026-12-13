from datetime import date, datetime, timedelta, timezone
import unittest
from unittest.mock import patch

import pandas as pd
from fastapi import Response

from app import api, collector, notify
from app.crypto import execution_dates, snapshot


NOW = datetime(2026, 12, 13, 0, 30, tzinfo=timezone.utc)
LAST = date(2026, 12, 12)


def row(day, regime, weight=65.0):
    return dict(date=day, asset="ETH-USD", regime=regime, overlay_weight_pct=weight,
                ma_n=130, ma_value=105.0, close=110.0 if regime == "LONG" else 100.0)


class CryptoTests(unittest.TestCase):
    def test_cross_changes_position_only_at_following_close(self):
        day = date(2026, 12, 31)
        entered = row(day, "LONG", 60)
        now = datetime(2027, 1, 1, 1, tzinfo=timezone.utc)
        view = snapshot([entered, row(day - timedelta(days=1), "CASH")], now)
        self.assertEqual((view["position_at_close"], view["position_weight_pct"]), ("CASH", 0))
        self.assertEqual(view["overlay_weight_pct"], 60)
        self.assertEqual(view["execution_close"], date(2027, 1, 1))
        self.assertEqual(view["first_return_close"], date(2027, 1, 2))
        next_day = snapshot([row(view["execution_close"], "CASH"), entered], now + timedelta(days=1))
        self.assertEqual((next_day["position_at_close"], next_day["position_weight_pct"]), ("LONG", 60))
        self.assertEqual(next_day["overlay_weight_pct"], 0)

    def test_position_unknown_without_consecutive_signals(self):
        self.assertIsNone(snapshot([], NOW))
        for earlier in ([], [row(LAST - timedelta(days=2), "LONG")],
                        [dict(row(LAST - timedelta(days=1), "CASH"), ma_n=120)]):
            view = snapshot([row(LAST, "LONG", None), *earlier], NOW)
            self.assertIsNone(view["position_at_close"])
            self.assertIsNone(view["position_weight_pct"])
            self.assertIsNone(view["overlay_weight_pct"])

    def test_delayed_after_utc_collection_deadline(self):
        rows = [row(LAST - timedelta(days=1), "CASH")]
        self.assertFalse(snapshot(rows, NOW - timedelta(minutes=1))["stale"])
        self.assertTrue(snapshot(rows, NOW)["stale"])
        self.assertEqual(snapshot(rows, NOW)["expected_date"], LAST)
        self.assertFalse(snapshot([row(LAST, "LONG")], NOW)["stale"])

    @patch("app.api.fetch_all")
    def test_raw_legacy_cash_multiplier_is_never_exposure(self, fetch):
        rows = [row(LAST, "CASH"), row(LAST - timedelta(days=1), "CASH")]
        fetch.return_value = rows
        response = Response()
        latest = api.crypto_latest(response)["ETH-USD"]
        self.assertEqual(latest["overlay_weight_pct"], 0)
        self.assertEqual(latest["position_weight_pct"], 0)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.assertEqual(api.crypto_history("ETH-USD")[0]["overlay_weight_pct"], 0)
        self.assertEqual(rows[0]["overlay_weight_pct"], 65)

    @patch("app.collector.notify_crypto_signals")
    @patch("app.collector.get_conn")
    @patch("app.collector.yf.Ticker")
    @patch("app.collector.datetime")
    def test_collection_uses_utc_bounds_and_excludes_partial_bar(self, clock, ticker, connect, send):
        # At 00:30 UTC the host's Pacific calendar is still one day behind.
        clock.now.side_effect = lambda tz=None: NOW if tz else datetime(2026, 12, 12, 16, 30)
        days = pd.date_range(end=NOW.date(), periods=140, tz="UTC")
        ticker.return_value.history.return_value = pd.DataFrame(
            {"Close": list(range(150, 11, -1)) + [10000]}, index=days)
        collector.run_crypto()
        self.assertEqual(ticker.return_value.history.call_args.kwargs["end"], date(2026, 12, 14))
        writes = connect.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.executemany
        self.assertEqual(writes.call_count, 2)
        for call in writes.call_args_list:
            last = call.args[1][-1]
            self.assertEqual(last[0], LAST)
            self.assertEqual(last[4], collector.CRYPTO_MA_N[last[1]])
            self.assertEqual(last[-2:], ("CASH", 0.0))
        send.assert_called_once()

    def test_notification_uses_same_dates_and_weight(self):
        signal = dict(row(LAST, "CASH"), prev="LONG")
        subject, message = notify.format_signal(signal)
        self.assertIn("CASH", subject)
        self.assertIn("0.0%", message)
        self.assertNotIn("65.0%", message)
        for day in execution_dates(LAST):
            self.assertIn(day.isoformat(), message)
        for claim in ("HOW TO ACT", "Sharpe", "BUY /", "SELL /"):
            self.assertNotIn(claim, message)
