import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from LIVE.historical_live_manager_backup import HistoricalLiveManager


class FakeDownloader:
    def __init__(self):
        self.data_dir = None

    def get_history(self, **kwargs):
        return pd.DataFrame(columns=[
            "timestamp", "symbol",
            "open", "high", "low", "close", "volume"
        ])


class FakeLiveClient:
    def __init__(self, symbols, on_quote, **kwargs):
        self.symbols = symbols
        self.on_quote = on_quote
        self.received_symbols = []

    def start(self):
        pass

    def stop(self):
        pass

    def send(self, quote):
        self.received_symbols.append(quote["symbol"])
        self.on_quote(quote)


class TestHistoricalLivePipeline(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.storage = Path(self.temp_dir.name)

        self.client_holder = {}

        def live_factory(symbols, on_quote, **kwargs):
            client = FakeLiveClient(
                symbols=symbols,
                on_quote=on_quote,
                **kwargs
            )
            self.client_holder["client"] = client
            return client

        self.manager = HistoricalLiveManager(
            symbols=["NSE:TESTCE", "NSE:TESTPE"],
            timeframe_minutes=3,
            historical_downloader=FakeDownloader(),
            live_data_factory=live_factory,
            data_dir=self.storage,
        )

        self.manager._now = lambda: pd.Timestamp(
            "2026-12-17T09:15:00+05:30"
        )

        self.manager.start()

        self.client = self.client_holder["client"]

    def tearDown(self):
        self.manager.stop()
        self.temp_dir.cleanup()

    def send(self, symbol, timestamp, ltp, volume):
        self.client.send({
            "symbol": symbol,
            "exchange_feed_time": timestamp,
            "ltp": ltp,
            "volume": volume,
        })

    def test_ce_pe_quotes_reach_manager(self):
        self.send(
            "NSE:TESTCE",
            "2026-12-17T09:15:10+05:30",
            100, 1000
        )
        self.send(
            "NSE:TESTPE",
            "2026-12-17T09:15:10+05:30",
            200, 2000
        )

        self.assertEqual(
            self.manager.get_current_candle("NSE:TESTCE")["close"],
            100
        )
        self.assertEqual(
            self.manager.get_current_candle("NSE:TESTPE")["close"],
            200
        )

    def test_completed_candle_saved_to_memory_and_parquet(self):
        self.send(
            "NSE:TESTCE",
            "2026-12-17T09:15:10+05:30",
            100, 1000
        )
        self.send(
            "NSE:TESTCE",
            "2026-12-17T09:16:10+05:30",
            105, 1010
        )
        self.send(
            "NSE:TESTCE",
            "2026-12-17T09:18:05+05:30",
            110, 1020
        )

        history = self.manager.get_history("NSE:TESTCE")

        self.assertEqual(len(history), 1)
        self.assertEqual(history.iloc[0]["open"], 100)
        self.assertEqual(history.iloc[0]["high"], 105)
        self.assertEqual(history.iloc[0]["low"], 100)
        self.assertEqual(history.iloc[0]["close"], 105)
        self.assertEqual(history.iloc[0]["volume"], 10)

        parquet_path = self.manager._parquet_path("NSE:TESTCE")

        self.assertTrue(parquet_path.exists())

        saved = pd.read_parquet(parquet_path)

        self.assertEqual(len(saved), 1)
        self.assertEqual(saved.iloc[0]["close"], 105)

    def test_forming_candle_not_saved_to_parquet(self):
        self.send(
            "NSE:TESTPE",
            "2026-12-17T09:15:10+05:30",
            200, 2000
        )

        self.assertEqual(
            len(self.manager.get_history("NSE:TESTPE")),
            0
        )

        parquet_path = self.manager._parquet_path("NSE:TESTPE")

        self.assertFalse(parquet_path.exists())

        current = self.manager.get_current_candle("NSE:TESTPE")

        self.assertEqual(current["close"], 200)

    def test_combined_data_contains_forming_candle(self):
        self.send(
            "NSE:TESTCE",
            "2026-12-17T09:15:10+05:30",
            100, 1000
        )

        combined = self.manager.get_combined_data("NSE:TESTCE")

        self.assertEqual(len(combined), 1)
        self.assertEqual(combined.iloc[0]["close"], 100)

    def test_unknown_symbol_is_ignored(self):
        self.send(
            "NSE:UNKNOWN",
            "2026-12-17T09:15:10+05:30",
            100, 1000
        )

        self.assertNotIn(
            "NSE:UNKNOWN",
            self.manager.initialized_symbols
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
