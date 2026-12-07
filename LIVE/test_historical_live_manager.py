
"""
Unit tests for HistoricalLiveManager.

Run from project root:

python -m unittest LIVE.test_historical_live_manager -v
"""

import tempfile
import unittest

from datetime import datetime

import pandas as pd

from LIVE.historical_live_manager import HistoricalLiveManager


class FakeDownloader:

    def __init__(self, data_dir, historical_data):
        self.data_dir = data_dir
        self.historical_data = historical_data

    def get_history(
        self,
        symbol,
        resolution,
        start_date,
        end_date,
        save=False,
    ):
        return self.historical_data[symbol].copy()


class FakeLiveClient:

    def __init__(
        self,
        symbols,
        on_quote,
        on_depth,
        on_error,
        on_close,
    ):
        self.symbols = symbols
        self.on_quote = on_quote
        self.socket = None

    def start(self):
        pass


class TestHistoricalLiveManager(unittest.TestCase):

    def setUp(self):

        self.temp_dir = tempfile.TemporaryDirectory()

        self.symbols = [
            "NSE:SBIN-EQ",
            "NSE:INFY-EQ",
        ]

        self.snapshot_time = datetime.fromisoformat(
            "2026-12-04T09:50:30+05:30"
        )

        self.historical_data = {}

        for symbol in self.symbols:

            self.historical_data[symbol] = pd.DataFrame([
                {
                    "timestamp": pd.Timestamp(
                        "2026-12-04T09:48:00+05:30"
                    ),
                    "symbol": symbol,
                    "open": 100,
                    "high": 102,
                    "low": 99,
                    "close": 101,
                    "volume": 1000,
                },
                {
                    "timestamp": pd.Timestamp(
                        "2026-12-04T09:49:00+05:30"
                    ),
                    "symbol": symbol,
                    "open": 101,
                    "high": 104,
                    "low": 100,
                    "close": 103,
                    "volume": 1200,
                },
                {
                    "timestamp": pd.Timestamp(
                        "2026-12-04T09:50:00+05:30"
                    ),
                    "symbol": symbol,
                    "open": 103,
                    "high": 105,
                    "low": 102,
                    "close": 104,
                    "volume": 500,
                },
            ])

        self.downloader = FakeDownloader(
            self.temp_dir.name,
            self.historical_data,
        )

        self.manager = HistoricalLiveManager(
            symbols=self.symbols,
            timeframe_minutes=1,
            historical_downloader=self.downloader,
            live_data_factory=FakeLiveClient,
            data_dir=self.temp_dir.name,
        )

        # Make snapshot time deterministic for testing.
        self.manager._now = lambda: self.snapshot_time

    def tearDown(self):
        self.temp_dir.cleanup()

    @staticmethod
    def make_quote(
        symbol,
        ltp,
        volume,
        timestamp,
    ):
        return {
            "symbol": symbol,
            "ltp": ltp,
            "volume": volume,
            "exchange_feed_time": timestamp,
            "last_traded_time": timestamp,
            "received_at": timestamp,
        }

    def initialize_manager(self):
        self.manager.start()

    # --------------------------------------------------
    # HISTORICAL INITIALIZATION
    # --------------------------------------------------

    def test_multiple_symbols_initialize(self):

        self.initialize_manager()

        self.assertEqual(
            len(self.manager.history["NSE:SBIN-EQ"]),
            2,
        )

        self.assertEqual(
            len(self.manager.history["NSE:INFY-EQ"]),
            2,
        )

    def test_partial_candle_is_seeded(self):

        self.initialize_manager()

        candle = self.manager.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(candle["open"], 103)
        self.assertEqual(candle["high"], 105)
        self.assertEqual(candle["low"], 102)
        self.assertEqual(candle["close"], 104)
        self.assertEqual(candle["volume"], 500)

    # --------------------------------------------------
    # LIVE CANDLE UPDATES
    # --------------------------------------------------

    def test_live_quote_updates_partial_candle(self):

        self.initialize_manager()

        quote = self.make_quote(
            "NSE:SBIN-EQ",
            108,
            2800,
            "2026-12-04T09:50:40+05:30",
        )

        self.manager.on_quote(quote)

        candle = self.manager.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(candle["open"], 103)
        self.assertEqual(candle["high"], 108)
        self.assertEqual(candle["low"], 102)
        self.assertEqual(candle["close"], 108)

        # Historical volume = 500.
        # Historical session volume = 2700.
        # Live cumulative volume = 2800.
        # Incremental volume = 100.
        self.assertEqual(candle["volume"], 600)

    def test_next_minute_completes_seeded_candle(self):

        self.initialize_manager()

        self.manager.on_quote(
            self.make_quote(
                "NSE:SBIN-EQ",
                110,
                2850,
                "2026-12-04T09:51:05+05:30",
            )
        )

        history = self.manager.get_history("NSE:SBIN-EQ")

        self.assertEqual(len(history), 3)

        self.assertEqual(
            history.iloc[-1]["timestamp"],
            pd.Timestamp("2026-12-04T09:50:00+05:30"),
        )

        self.assertEqual(history.iloc[-1]["volume"], 500)

        current = self.manager.get_current_candle("NSE:SBIN-EQ")
        self.assertEqual(current["volume"], 150)

    def test_old_quote_is_ignored_after_initialization(self):

        self.initialize_manager()

        self.manager.on_quote(
            self.make_quote(
                "NSE:SBIN-EQ",
                90,
                2600,
                "2026-12-04T09:50:20+05:30",
            )
        )

        candle = self.manager.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(candle["close"], 104)
        self.assertEqual(candle["volume"], 500)

    def test_combined_data_includes_forming_candle(self):

        self.initialize_manager()

        combined = self.manager.get_combined_data(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(len(combined), 3)

        self.assertEqual(
            combined.iloc[-1]["timestamp"],
            pd.Timestamp("2026-12-04T09:50:00+05:30"),
        )

    # --------------------------------------------------
    # PARQUET STORAGE
    # --------------------------------------------------

    def test_parquet_contains_completed_candles_only(self):

        self.initialize_manager()

        path = self.manager._parquet_path("NSE:SBIN-EQ")

        saved = pd.read_parquet(path)

        self.assertEqual(len(saved), 2)

        self.assertNotIn(
            pd.Timestamp("2026-12-04T09:50:00+05:30"),
            list(saved["timestamp"]),
        )

    def test_completed_live_candle_is_saved_to_parquet(self):

        self.initialize_manager()

        self.manager.on_quote(
            self.make_quote(
                "NSE:SBIN-EQ",
                110,
                2850,
                "2026-12-04T09:51:05+05:30",
            )
        )

        path = self.manager._parquet_path("NSE:SBIN-EQ")

        saved = pd.read_parquet(path)

        self.assertEqual(len(saved), 3)

        timestamps = pd.to_datetime(saved["timestamp"])

        self.assertEqual(
            timestamps.iloc[-1],
            pd.Timestamp("2026-12-04T09:50:00+05:30"),
        )

    def test_duplicate_candle_is_not_saved_twice(self):

        self.initialize_manager()

        candle = {
            "timestamp": "2026-12-04T09:49:00+05:30",
            "symbol": "NSE:SBIN-EQ",
            "open": 101,
            "high": 104,
            "low": 100,
            "close": 103,
            "volume": 1200,
        }

        self.manager._save_completed(
            pd.DataFrame([candle, candle])
        )

        path = self.manager._parquet_path("NSE:SBIN-EQ")

        saved = pd.read_parquet(path)

        self.assertEqual(len(saved), 2)


if __name__ == "__main__":
    unittest.main()
