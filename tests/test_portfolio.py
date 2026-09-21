import os
from datetime import date, timedelta
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fastapi import HTTPException
from pydantic import ValidationError

from app.portfolio import Portfolio, PortfolioUpdate, access_key, require_access, save_portfolio


class PortfolioTests(unittest.TestCase):
    def payload(self):
        return {"as_of": date.today(), "holdings": [
            {"symbol": "QQQ + SPY", "weight_pct": 37, "asset_class": "core_equity"},
            {"symbol": "Example", "weight_pct": 11, "asset_class": "equity"},
        ]}

    def test_outside_employer_and_zero_floor(self):
        p = Portfolio(**self.payload(), employer={"vested_usd": 1000000}, equity_floor_pct=0)
        self.assertEqual(sum(h.weight_pct for h in p.holdings), 48)
        self.assertEqual(p.equity_floor_pct, 0)

    def test_no_implicit_tax_status_or_cash(self):
        p = Portfolio(**self.payload())
        self.assertEqual(p.account_type, "unknown")
        self.assertIsNone(p.value_usd)
        self.assertFalse(any(h.asset_class == "cash" for h in p.holdings))

    def test_overallocation_rejected(self):
        payload = self.payload()
        payload["holdings"][0]["weight_pct"] = 99
        with self.assertRaises(ValidationError):
            Portfolio(**payload)

    def test_duplicate_names_rejected(self):
        payload = self.payload()
        payload["holdings"][1]["symbol"] = "qqq + spy"
        with self.assertRaises(ValidationError):
            Portfolio(**payload)

    def test_invalid_numeric_values_rejected(self):
        for value in (float("nan"), float("inf"), -1, 101):
            payload = self.payload()
            payload["holdings"][0]["weight_pct"] = value
            with self.subTest(value=value), self.assertRaises(ValidationError):
                Portfolio(**payload)

    def test_future_date_rejected(self):
        payload = self.payload()
        payload["as_of"] = date.today() + timedelta(days=1)
        with self.assertRaises(ValidationError):
            Portfolio(**payload)

    def test_unexpected_fields_rejected(self):
        with self.assertRaises(ValidationError):
            Portfolio(**self.payload(), execute_trades=True)

    def test_key_is_persistent_and_required(self):
        with TemporaryDirectory() as temp, patch.dict(os.environ, {"PORTFOLIO_KEY_FILE": temp + "/key"}):
            key = access_key()
            self.assertEqual(key, access_key())
            require_access("Bearer " + key)
            for value in (None, "Bearer wrong", "Bearer \u00e9"):
                with self.subTest(value=value), self.assertRaises(HTTPException) as error:
                    require_access(value)
                self.assertEqual(error.exception.status_code, 401)

    @patch("app.portfolio.get_conn")
    def test_revision_conflict(self, connection):
        cursor = connection.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = None
        with self.assertRaises(HTTPException) as error:
            save_portfolio(PortfolioUpdate(revision=2, portfolio=Portfolio(**self.payload())))
        self.assertEqual(error.exception.status_code, 409)
        connection.return_value.__enter__.return_value.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
