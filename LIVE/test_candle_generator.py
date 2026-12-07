
"""
Unit tests for LiveCandleGenerator.

Run from project root:

python -m unittest LIVE.test_candle_generator -v
"""

import unittest
from datetime import datetime

from LIVE.candle_generator import LiveCandleGenerator


class TestLiveCandleGenerator(unittest.TestCase):

    def setUp(self):
        self.generator = LiveCandleGenerator(
            timeframe_minutes=1
        )

    @staticmethod
    def make_quote(
        symbol="NSE:SBIN-EQ",
        ltp=100,
        volume=1000,
        timestamp="2026-12-04T09:15:10+05:30",
    ):
        return {
            "symbol": symbol,
            "ltp": ltp,
            "volume": volume,
            "exchange_feed_time": timestamp,
            "last_traded_time": timestamp,
            "received_at": timestamp,
        }

    @staticmethod
    def make_historical_candle(
        symbol="NSE:SBIN-EQ",
        timestamp="2026-12-04T09:15:00+05:30",
        open_price=100,
        high=105,
        low=99,
        close=103,
        volume=500,
    ):
        return {
            "timestamp": timestamp,
            "symbol": symbol,
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
        }

    # --------------------------------------------------
    # BASIC CANDLE GENERATION
    # --------------------------------------------------

    def test_first_quote_creates_candle(self):
        result = self.generator.update_quote(
            self.make_quote()
        )

        candle = result["current_candle"]

        self.assertEqual(candle["open"], 100)
        self.assertEqual(candle["high"], 100)
        self.assertEqual(candle["low"], 100)
        self.assertEqual(candle["close"], 100)
        self.assertEqual(candle["volume"], 0)

        self.assertEqual(
            len(result["completed_candles"]),
            0,
        )

    def test_same_minute_updates_ohlc(self):
        self.generator.update_quote(
            self.make_quote(ltp=100, volume=1000)
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=105,
                volume=1010,
                timestamp="2026-12-04T09:15:20+05:30",
            )
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=98,
                volume=1020,
                timestamp="2026-12-04T09:15:40+05:30",
            )
        )

        candle = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(candle["open"], 100)
        self.assertEqual(candle["high"], 105)
        self.assertEqual(candle["low"], 98)
        self.assertEqual(candle["close"], 98)

    def test_cumulative_volume_conversion(self):
        self.generator.update_quote(
            self.make_quote(volume=1000)
        )

        self.generator.update_quote(
            self.make_quote(
                volume=1010,
                timestamp="2026-12-04T09:15:20+05:30",
            )
        )

        self.generator.update_quote(
            self.make_quote(
                volume=1030,
                timestamp="2026-12-04T09:15:40+05:30",
            )
        )

        candle = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(candle["volume"], 30)

    def test_next_minute_completes_previous_candle(self):
        self.generator.update_quote(
            self.make_quote(
                volume=1000,
                timestamp="2026-12-04T09:15:10+05:30",
            )
        )

        result = self.generator.update_quote(
            self.make_quote(
                ltp=105,
                volume=1010,
                timestamp="2026-12-04T09:16:05+05:30",
            )
        )

        completed = result["completed_candles"]

        self.assertEqual(len(completed), 1)

        self.assertEqual(
            completed[0]["timestamp"],
            "2026-12-04T09:15:00+05:30",
        )

        self.assertEqual(completed[0]["close"], 100)

    def test_new_minute_creates_new_candle(self):
        self.generator.update_quote(
            self.make_quote()
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=105,
                volume=1010,
                timestamp="2026-12-04T09:16:05+05:30",
            )
        )

        candle = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(
            candle["timestamp"],
            "2026-12-04T09:16:00+05:30",
        )

        self.assertEqual(candle["open"], 105)

    # --------------------------------------------------
    # TIMESTAMP AND EVENT HANDLING
    # --------------------------------------------------

    def test_old_quote_is_ignored(self):
        self.generator.update_quote(
            self.make_quote(
                ltp=100,
                volume=1000,
                timestamp="2026-12-04T09:15:30+05:30",
            )
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=105,
                volume=1010,
                timestamp="2026-12-04T09:15:40+05:30",
            )
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=90,
                volume=1020,
                timestamp="2026-12-04T09:15:20+05:30",
            )
        )

        candle = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(candle["close"], 105)
        self.assertEqual(candle["volume"], 10)

    def test_previous_interval_quote_is_ignored(self):
        self.generator.update_quote(
            self.make_quote(
                ltp=100,
                volume=1000,
                timestamp="2026-12-04T09:15:10+05:30",
            )
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=105,
                volume=1010,
                timestamp="2026-12-04T09:16:10+05:30",
            )
        )

        result = self.generator.update_quote(
            self.make_quote(
                ltp=90,
                volume=1020,
                timestamp="2026-12-04T09:15:50+05:30",
            )
        )

        self.assertEqual(
            result["current_candle"]["close"],
            105,
        )

        self.assertEqual(
            len(result["completed_candles"]),
            0,
        )

    def test_timestamp_is_converted_to_ist(self):
        result = self.generator.update_quote(
            self.make_quote(
                timestamp="2026-12-04T03:45:10+00:00"
            )
        )

        candle = result["current_candle"]

        self.assertEqual(
            candle["timestamp"],
            "2026-12-04T09:15:00+05:30",
        )

    # --------------------------------------------------
    # MULTIPLE SYMBOLS
    # --------------------------------------------------

    def test_multiple_symbols_are_independent(self):
        self.generator.update_quote(
            self.make_quote(
                symbol="NSE:SBIN-EQ",
                ltp=100,
            )
        )

        self.generator.update_quote(
            self.make_quote(
                symbol="NSE:INFY-EQ",
                ltp=1500,
            )
        )

        sbin = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        infy = self.generator.get_current_candle(
            "NSE:INFY-EQ"
        )

        self.assertEqual(sbin["close"], 100)
        self.assertEqual(infy["close"], 1500)

    def test_get_all_current_candles(self):
        self.generator.update_quote(
            self.make_quote(symbol="NSE:SBIN-EQ")
        )

        self.generator.update_quote(
            self.make_quote(symbol="NSE:INFY-EQ")
        )

        candles = self.generator.get_all_current_candles()

        self.assertEqual(len(candles), 2)

        self.assertIn("NSE:SBIN-EQ", candles)
        self.assertIn("NSE:INFY-EQ", candles)

    def test_returned_candle_is_a_copy(self):
        self.generator.update_quote(
            self.make_quote()
        )

        candle = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        candle["close"] = 999

        actual = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(actual["close"], 100)

    # --------------------------------------------------
    # HISTORICAL CANDLE SEEDING
    # --------------------------------------------------

    def test_seed_historical_candle(self):
        candle = self.make_historical_candle()

        seeded = self.generator.seed_current_candle(
            candle
        )

        self.assertEqual(seeded["open"], 100)
        self.assertEqual(seeded["high"], 105)
        self.assertEqual(seeded["low"], 99)
        self.assertEqual(seeded["close"], 103)
        self.assertEqual(seeded["volume"], 500)

    def test_seeded_candle_continues_with_live_quote(self):
        candle = self.make_historical_candle()

        self.generator.seed_current_candle(
            candle,
            cumulative_volume=2700,
            as_of="2026-12-04T09:15:30+05:30",
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=108,
                volume=2800,
                timestamp="2026-12-04T09:15:40+05:30",
            )
        )

        current = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(current["open"], 100)
        self.assertEqual(current["high"], 108)
        self.assertEqual(current["close"], 108)
        self.assertEqual(current["volume"], 600)

    def test_seeded_candle_completes_on_next_minute(self):
        candle = self.make_historical_candle()

        self.generator.seed_current_candle(
            candle,
            cumulative_volume=2700,
            as_of="2026-12-04T09:15:30+05:30",
        )

        result = self.generator.update_quote(
            self.make_quote(
                ltp=110,
                volume=2850,
                timestamp="2026-12-04T09:16:05+05:30",
            )
        )

        completed = result["completed_candles"]

        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["volume"], 500)

        current = result["current_candle"]

        self.assertEqual(current["volume"], 150)
        self.assertEqual(current["open"], 110)

    def test_seeded_candle_ignores_old_quote(self):
        candle = self.make_historical_candle()

        self.generator.seed_current_candle(
            candle,
            cumulative_volume=2700,
            as_of="2026-12-04T09:15:30+05:30",
        )

        self.generator.update_quote(
            self.make_quote(
                ltp=90,
                volume=2600,
                timestamp="2026-12-04T09:15:20+05:30",
            )
        )

        current = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(current["close"], 103)
        self.assertEqual(current["volume"], 500)

    # --------------------------------------------------
    # VOLUME RESET
    # --------------------------------------------------

    def test_cumulative_volume_reset_is_handled(self):
        self.generator.update_quote(
            self.make_quote(volume=1000)
        )

        self.generator.update_quote(
            self.make_quote(
                volume=1050,
                timestamp="2026-12-04T09:15:20+05:30",
            )
        )

        self.generator.update_quote(
            self.make_quote(
                volume=20,
                timestamp="2026-12-04T09:15:40+05:30",
            )
        )

        current = self.generator.get_current_candle(
            "NSE:SBIN-EQ"
        )

        self.assertEqual(current["volume"], 70)

    # --------------------------------------------------
    # VALIDATION
    # --------------------------------------------------

    def test_invalid_ltp_is_rejected(self):
        with self.assertRaises(ValueError):
            self.generator.update_quote(
                self.make_quote(ltp=0)
            )

    def test_invalid_timeframe_is_rejected(self):
        with self.assertRaises(ValueError):
            LiveCandleGenerator(timeframe_minutes=0)


if __name__ == "__main__":
    unittest.main()
