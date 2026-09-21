from datetime import date, timedelta
import unittest
from unittest.mock import patch

from app.composite import DISCONNECT_SIGNALS, SIGNALS, compute, history, latest_values
from app.evidence import evidence_snapshot


class EvidenceTests(unittest.TestCase):
    def test_missing_is_not_zero(self):
        result = compute({"vix": None})
        self.assertIsNone(result["score"])
        self.assertEqual(result["coverage_pct"], 0)

    def test_nonfinite_and_booleans_are_missing(self):
        for value in (float("nan"), float("inf"), True, "", "1"):
            self.assertEqual(compute({"vix": value})["coverage_pct"], 0)

    def test_one_available_fundamental_cannot_define_index(self):
        result = compute({"cape": 99}, DISCONNECT_SIGNALS)
        self.assertIsNone(result["score"])
        self.assertEqual(result["coverage_pct"], 20)

    def test_full_coverage_scores(self):
        result = compute({sig["key"]: sig["calm"] for sig in SIGNALS})
        self.assertEqual(result["score"], 0)
        self.assertEqual(result["status"], "experimental")
        self.assertEqual(result["coverage_pct"], 100)

    def test_empty_definitions(self):
        self.assertEqual(compute({}, [])["signals"], [])

    @patch("app.composite.fetch_all")
    def test_stale_and_future_live_values_excluded(self, fetch):
        today = date(2026, 9, 19)
        for offset in (8, -1):
            fetch.return_value = [{"date": today - timedelta(days=offset), "v": 10.0}]
            values, dates = latest_values([SIGNALS[0]], today)
            self.assertEqual(values, {})
            self.assertIn("deviation", dates)
        fetch.return_value = [{"date": today - timedelta(days=7), "v": 10.0}]
        self.assertEqual(latest_values([SIGNALS[0]], today)[0], {"deviation": 10.0})

    @patch("app.composite.fetch_all")
    def test_monthly_cadence(self, fetch):
        today = date(2026, 9, 19)
        fetch.return_value = [{"date": today - timedelta(days=60), "v": 10.0}]
        margin = next(sig for sig in SIGNALS if sig["key"] == "margin_debt")
        self.assertEqual(latest_values([margin], today)[0], {"margin_debt": 10.0})

    @patch("app.composite.fetch_all")
    def test_history_keeps_missing_gaps(self, fetch):
        today = date(2026, 9, 19)
        fetch.side_effect = [[] for _ in SIGNALS] + [[{"date": today}]]
        self.assertEqual(history(), [{"date": today.isoformat(), "score": None, "coverage_pct": 0}])

    @patch("app.evidence.fetch_all")
    def test_missing_sources_do_not_become_recent(self, fetch):
        fetch.return_value = []
        snapshot = evidence_snapshot(date(2026, 9, 19))
        self.assertTrue(all(row["status"] == "missing" for group in snapshot["groups"] for row in group["records"]))
        self.assertTrue(all(group["score"] is None for group in snapshot["groups"]))

    @patch("app.evidence.fetch_all")
    def test_quarterly_source_vintage_not_invented(self, fetch):
        fetch.return_value = [{"date": date(2026, 9, 19), "value": 12.0}]
        snapshot = evidence_snapshot(date(2026, 9, 19))
        record = next(row for group in snapshot["groups"] for row in group["records"] if row["key"] == "margins")
        self.assertEqual(record["status"], "period_unverified")
        self.assertIsNone(record["publication_date"])
        self.assertIsNone(record["retrieved_at"])


if __name__ == "__main__":
    unittest.main()
