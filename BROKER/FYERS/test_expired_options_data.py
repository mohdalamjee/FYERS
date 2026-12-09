import unittest
from unittest.mock import Mock

import pandas as pd

from BROKER.FYERS.expired_options_data import (
    FyersExpiredOptionsData,
    FyersExpiredOptionsError,
)


class TestFyersExpiredOptionsData(unittest.TestCase):

    def setUp(self):

        self.client = Mock()

        self.api = FyersExpiredOptionsData(
            client=self.client
        )

    # --------------------------------------------------
    # UNDERLYING VALIDATION
    # --------------------------------------------------

    def test_nifty_symbol(self):

        symbol = self.api._validate_underlying("NIFTY")

        self.assertEqual(
            symbol,
            "NSE:NIFTY50-INDEX",
        )

    def test_banknifty_symbol(self):

        symbol = self.api._validate_underlying("BANKNIFTY")

        self.assertEqual(
            symbol,
            "NSE:NIFTYBANK-INDEX",
        )

    def test_invalid_underlying_rejected(self):

        with self.assertRaises(ValueError):
            self.api._validate_underlying("SENSEX")

    # --------------------------------------------------
    # RESOLUTION VALIDATION
    # --------------------------------------------------

    def test_supported_resolution(self):

        self.assertEqual(
            self.api._validate_resolution("5"),
            "5",
        )

    def test_invalid_resolution_rejected(self):

        with self.assertRaises(ValueError):
            self.api._validate_resolution("999")

    # --------------------------------------------------
    # EXPIRY DATES
    # --------------------------------------------------

    def test_expiry_dates_retrieval(self):

        self.client.expiry_dates.return_value = {
            "s": "ok",
            "data": {
                "expiry_dates": {
                    "options": [
                        "2025-01-30",
                        "2025-02-27",
                    ],
                    "futures": [],
                }
            },
        }

        result = self.api.get_expiry_dates(
            "NIFTY",
            "2025-01-01",
            "2025-03-31",
        )

        self.assertEqual(
            result,
            [
                "2025-01-30",
                "2025-02-27",
            ],
        )

        self.client.expiry_dates.assert_called_once()

    def test_expiry_dates_are_chunked(self):

        self.client.expiry_dates.side_effect = [
            {
                "s": "ok",
                "data": {
                    "expiry_dates": {
                        "options": ["2024-01-25"],
                    }
                },
            },
            {
                "s": "ok",
                "data": {
                    "expiry_dates": {
                        "options": ["2025-01-30"],
                    }
                },
            },
        ]

        result = self.api.get_expiry_dates(
            "NIFTY",
            "2024-01-01",
            "2025-01-02",
        )

        self.assertEqual(
            result,
            ["2024-01-25", "2025-01-30"],
        )

        self.assertEqual(
            self.client.expiry_dates.call_count,
            2,
        )

    def test_invalid_expiry_date_range(self):

        with self.assertRaises(ValueError):

            self.api.get_expiry_dates(
                "NIFTY",
                "2025-03-31",
                "2025-01-01",
            )

    # --------------------------------------------------
    # CONTRACT DISCOVERY
    # --------------------------------------------------

    def test_expired_option_contracts(self):

        self.client.history_underlying_symbols.return_value = {
            "s": "ok",
            "data": {
                "contracts": {
                    "futures": [
                        "NSE:NIFTY25MARFUT",
                    ],
                    "options": [
                        "NSE:NIFTY25MAR23000CE",
                        "NSE:NIFTY25MAR23000PE",
                    ],
                }
            },
        }

        result = self.api.get_expired_option_contracts(
            "NIFTY",
            "2025-03-27",
        )

        self.assertEqual(
            result,
            [
                "NSE:NIFTY25MAR23000CE",
                "NSE:NIFTY25MAR23000PE",
            ],
        )

    def test_duplicate_contracts_removed(self):

        self.client.history_underlying_symbols.return_value = {
            "s": "ok",
            "data": {
                "contracts": {
                    "options": [
                        "NSE:NIFTY25MAR23000CE",
                        "NSE:NIFTY25MAR23000CE",
                    ]
                }
            },
        }

        result = self.api.get_expired_option_contracts(
            "NIFTY",
            "2025-03-27",
        )

        self.assertEqual(len(result), 1)

    # --------------------------------------------------
    # HISTORICAL DATA
    # --------------------------------------------------

    def test_historical_data_parsing(self):

        self.client.fno_historical_data.return_value = {
            "s": "ok",
            "symbol": "NSE:NIFTY25MAR23000CE",
            "resolution": "5",
            "columns": [
                "timestamp",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "open_interest",
                "iv",
                "delta",
                "gamma",
                "theta",
                "vega",
            ],
            "candles": [
                [
                    1742960700,
                    730.0,
                    750.0,
                    645.0,
                    706.0,
                    359100,
                    5131225,
                    17.84,
                    0.8127,
                    0.0006,
                    -38.52,
                    4.21,
                ]
            ],
        }

        df = self.api.get_expired_option_history(
            contract_symbol="NSE:NIFTY25MAR23000CE",
            resolution="5",
            start_date="2025-03-26",
            end_date="2025-03-27",
            save=False,
        )

        self.assertEqual(len(df), 1)

        self.assertIn(
            "open_interest",
            df.columns,
        )

        self.assertIn(
            "implied_volatility",
            df.columns,
        )

        self.assertEqual(
            df.iloc[0]["open_interest"],
            5131225,
        )

        self.assertEqual(
            df.iloc[0]["delta"],
            0.8127,
        )

        self.assertEqual(
            df.iloc[0]["symbol"],
            "NSE:NIFTY25MAR23000CE",
        )

        self.assertEqual(
            str(df.iloc[0]["timestamp"].tz),
            "Asia/Kolkata",
        )

    def test_missing_greeks_preserved_as_nan(self):

        self.client.fno_historical_data.return_value = {
            "s": "ok",
            "columns": [
                "timestamp",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "open_interest",
                "iv",
                "delta",
                "gamma",
                "theta",
                "vega",
            ],
            "candles": [
                [
                    1742960700,
                    100,
                    105,
                    98,
                    102,
                    5000,
                    100000,
                    None,
                    None,
                    None,
                    None,
                    None,
                ]
            ],
        }

        df = self.api.get_expired_option_history(
            "NSE:NIFTY25MAR23000CE",
            "5",
            "2025-03-26",
            "2025-03-27",
            save=False,
        )

        self.assertTrue(
            pd.isna(df.iloc[0]["delta"])
        )

        self.assertTrue(
            pd.isna(df.iloc[0]["implied_volatility"])
        )

    def test_no_data_returns_empty_dataframe(self):

        self.client.fno_historical_data.return_value = {
            "s": "no_data",
            "candles": [],
        }

        df = self.api.get_expired_option_history(
            "NSE:NIFTY25MAR23000CE",
            "5",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertTrue(df.empty)

        self.assertIn(
            "open_interest",
            df.columns,
        )

    def test_historical_requests_are_chunked(self):

        self.client.fno_historical_data.return_value = {
            "s": "no_data",
            "candles": [],
        }

        self.api.get_expired_option_history(
            "NSE:NIFTY25MAR23000CE",
            "5",
            "2025-01-01",
            "2025-04-11",
        )

        self.assertEqual(
            self.client.fno_historical_data.call_count,
            2,
        )

    def test_seconds_resolution_uses_30_day_chunks(self):

        self.client.fno_historical_data.return_value = {
            "s": "no_data",
            "candles": [],
        }

        self.api.get_expired_option_history(
            "NSE:NIFTY25MAR23000CE",
            "5S",
            "2025-01-01",
            "2025-02-01",
        )

        self.assertEqual(
            self.client.fno_historical_data.call_count,
            2,
        )

    def test_api_error_is_raised(self):

        self.client.fno_historical_data.return_value = {
            "s": "error",
            "code": -50,
            "message": "Invalid input",
        }

        with self.assertRaises(
            FyersExpiredOptionsError
        ):

            self.api.get_expired_option_history(
                "NSE:NIFTY25MAR23000CE",
                "5",
                "2025-03-26",
                "2025-03-27",
            )

    # --------------------------------------------------
    # DATA QUALITY VALIDATION
    # --------------------------------------------------

    def _valid_validation_frame(self):
        return pd.DataFrame({
            "timestamp": [pd.Timestamp("2025-03-26 09:15:00", tz="Asia/Kolkata")],
            "symbol": ["NSE:NIFTY25MAR23000CE"],
            "open": [100.0], "high": [105.0], "low": [98.0],
            "close": [102.0], "volume": [500],
        })

    def test_valid_history_frame_passes_validation(self):
        df = self.api._validate_history_frame(
            self._valid_validation_frame(),
            "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
        )
        self.assertEqual(len(df), 1)
        self.assertEqual(str(df.iloc[0]["timestamp"].tz), "Asia/Kolkata")

    def test_duplicate_history_candles_are_rejected(self):
        df = self._valid_validation_frame()
        df = pd.concat([df, df], ignore_index=True)
        with self.assertRaises(FyersExpiredOptionsError):
            self.api._validate_history_frame(
                df, "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
            )

    def test_wrong_symbol_is_rejected(self):
        df = self._valid_validation_frame()
        df.loc[0, "symbol"] = "NSE:OTHER"
        with self.assertRaises(FyersExpiredOptionsError):
            self.api._validate_history_frame(
                df, "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
            )

    def test_out_of_range_timestamp_is_rejected(self):
        df = self._valid_validation_frame()
        df.loc[0, "timestamp"] = pd.Timestamp("2025-03-28 09:15:00", tz="Asia/Kolkata")
        with self.assertRaises(FyersExpiredOptionsError):
            self.api._validate_history_frame(
                df, "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
            )

    def test_invalid_ohlc_is_rejected(self):
        df = self._valid_validation_frame()
        df.loc[0, "high"] = 99.0
        with self.assertRaises(FyersExpiredOptionsError):
            self.api._validate_history_frame(
                df, "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
            )

    def test_negative_volume_is_rejected(self):
        df = self._valid_validation_frame()
        df.loc[0, "volume"] = -1
        with self.assertRaises(FyersExpiredOptionsError):
            self.api._validate_history_frame(
                df, "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
            )


if __name__ == "__main__":
    unittest.main()