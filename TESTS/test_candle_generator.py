import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from LIVE.candle_generator_backup import LiveCandleGenerator


class TestLiveCandleGenerator(unittest.TestCase):

    def setUp(self):
        self.generator = LiveCandleGenerator(timeframe_minutes=3)

    def quote(self, symbol, timestamp, ltp, volume):
        return {
            "symbol": symbol,
            "exchange_feed_time": timestamp,
            "ltp": ltp,
            "volume": volume,
        }

    def test_candle_ohlc_and_volume(self):
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:15:10+05:30", 100, 1000)
        )
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:16:10+05:30", 105, 1010)
        )
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:17:10+05:30", 98, 1030)
        )

        candle = self.generator.get_current_candle("CE")

        self.assertEqual(candle["open"], 100)
        self.assertEqual(candle["high"], 105)
        self.assertEqual(candle["low"], 98)
        self.assertEqual(candle["close"], 98)
        self.assertEqual(candle["volume"], 30)

    def test_next_interval_completes_previous_candle(self):
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:15:10+05:30", 100, 1000)
        )
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:16:10+05:30", 105, 1010)
        )

        result = self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:18:05+05:30", 110, 1020)
        )

        self.assertEqual(len(result["completed_candles"]), 1)

        completed = result["completed_candles"][0]

        self.assertEqual(completed["open"], 100)
        self.assertEqual(completed["high"], 105)
        self.assertEqual(completed["low"], 100)
        self.assertEqual(completed["close"], 105)
        self.assertEqual(completed["volume"], 10)

        self.assertEqual(result["current_candle"]["open"], 110)

    def test_out_of_order_tick_is_rejected(self):
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:16:00+05:30", 100, 1000)
        )

        before = self.generator.get_current_candle("CE")

        result = self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:15:00+05:30", 90, 1100)
        )

        after = result["current_candle"]

        self.assertEqual(after, before)
        self.assertEqual(result["completed_candles"], [])

    def test_ce_and_pe_are_independent(self):
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:15:00+05:30", 100, 1000)
        )
        self.generator.update_quote(
            self.quote("PE", "2026-12-17T09:15:00+05:30", 200, 2000)
        )

        self.assertEqual(
            self.generator.get_current_candle("CE")["close"], 100
        )
        self.assertEqual(
            self.generator.get_current_candle("PE")["close"], 200
        )

    def test_historical_candle_seeding(self):
        self.generator.seed_current_candle(
            {
                "timestamp": "2026-12-17T09:15:00+05:30",
                "symbol": "CE",
                "open": 100,
                "high": 105,
                "low": 98,
                "close": 102,
                "volume": 500,
            },
            cumulative_volume=1000,
            as_of="2026-12-17T09:16:30+05:30",
        )

        result = self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:17:00+05:30", 106, 1020)
        )

        candle = result["current_candle"]

        self.assertEqual(candle["open"], 100)
        self.assertEqual(candle["high"], 106)
        self.assertEqual(candle["low"], 98)
        self.assertEqual(candle["close"], 106)
        self.assertEqual(candle["volume"], 520)

    def test_volume_reset(self):
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:15:00+05:30", 100, 1000)
        )
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:16:00+05:30", 101, 1020)
        )
        self.generator.update_quote(
            self.quote("CE", "2026-12-17T09:17:00+05:30", 99, 5)
        )

        candle = self.generator.get_current_candle("CE")

        self.assertEqual(candle["volume"], 25)


if __name__ == "__main__":
    unittest.main(verbosity=2)
