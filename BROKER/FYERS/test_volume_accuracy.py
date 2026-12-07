
"""
Compare FYERS historical candle volume with volume
reconstructed from live cumulative-volume updates.

Run from project root:

python -m BROKER.FYERS.test_volume_accuracy
"""

from collections import defaultdict
from datetime import datetime, timedelta
from threading import Event
from zoneinfo import ZoneInfo

import pandas as pd

from BROKER.FYERS.live_data import FyersLiveData
from BROKER.FYERS.historical_data import FyersHistoricalData


TIMEZONE = ZoneInfo("Asia/Kolkata")
SYMBOL = "NSE:SBIN-EQ"
TEST_DURATION = 240


class VolumeAccuracyTest:

    def __init__(self):

        self.stop_event = Event()

        self.previous_cumulative_volume = None
        self.live_volume_by_minute = defaultdict(float)

        self.first_tick_time = None
        self.last_tick_time = None
        self.quote_count = 0

    def on_quote(self, quote):

        try:
            timestamp = (
                quote.get("exchange_feed_time")
                or quote.get("last_traded_time")
                or quote.get("received_at")
            )

            if not timestamp:
                return

            timestamp = datetime.fromisoformat(timestamp)

            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=TIMEZONE)

            timestamp = timestamp.astimezone(TIMEZONE)

            cumulative_volume = quote.get("volume")

            if cumulative_volume is None:
                return

            cumulative_volume = float(cumulative_volume)

            self.quote_count += 1

            if self.first_tick_time is None:
                self.first_tick_time = timestamp

            self.last_tick_time = timestamp

            previous = self.previous_cumulative_volume
            self.previous_cumulative_volume = cumulative_volume

            # First update establishes the baseline.
            if previous is None:
                return

            volume_difference = cumulative_volume - previous

            # Handle a cumulative-volume reset.
            if volume_difference < 0:
                volume_difference = cumulative_volume

            minute = timestamp.replace(
                second=0,
                microsecond=0,
            )

            self.live_volume_by_minute[minute] += volume_difference

        except Exception as error:
            print("Quote processing error:", error)

    def on_depth(self, depth):
        pass

    def on_error(self, error):
        print("WebSocket error:", error)

    def on_close(self, message):
        print("WebSocket closed:", message)

    def run(self):

        print("Starting live volume collection...")
        print("Symbol:", SYMBOL)
        print("Duration:", TEST_DURATION, "seconds")

        collector = FyersLiveData(
            symbols=[SYMBOL],
            on_quote=self.on_quote,
            on_depth=self.on_depth,
            on_error=self.on_error,
            on_close=self.on_close,
        )

        try:
            collector.start()
            self.stop_event.wait(TEST_DURATION)

        except KeyboardInterrupt:
            print("\nTest interrupted.")

        finally:
            if collector.socket is not None:
                try:
                    collector.socket.close_connection()
                except Exception as error:
                    print("Close warning:", error)

        if self.first_tick_time is None:
            print("No live quotes received.")
            return

        print("\nFetching historical candles...")

        historical = FyersHistoricalData()

        df = historical.get_history(
            symbol=SYMBOL,
            resolution="1",
            start_date=self.first_tick_time.date(),
            end_date=self.last_tick_time.date(),
            save=False,
        )

        if df.empty:
            print("No historical candles returned.")
            return

        df = df.copy()

        df["timestamp"] = pd.to_datetime(df["timestamp"])

        if df["timestamp"].dt.tz is None:
            df["timestamp"] = df["timestamp"].dt.tz_localize(
                TIMEZONE
            )

        else:
            df["timestamp"] = df["timestamp"].dt.tz_convert(
                TIMEZONE
            )

        df = df.set_index("timestamp")

        print("\n========== VOLUME COMPARISON ==========")

        print("Live quotes received:", self.quote_count)
        print("First tick:", self.first_tick_time)
        print("Last tick:", self.last_tick_time)

        print(
            "\n{:<22} {:>16} {:>18} {:>15}".format(
                "Candle",
                "Historical",
                "Live calculated",
                "Difference",
            )
        )

        # Exclude the first and last observed minutes because
        # they may be incomplete.
        first_minute = self.first_tick_time.replace(
            second=0,
            microsecond=0,
        )

        last_minute = self.last_tick_time.replace(
            second=0,
            microsecond=0,
        )

        compared = 0

        for minute, live_volume in sorted(
            self.live_volume_by_minute.items()
        ):

            if minute == first_minute or minute == last_minute:
                continue

            if minute not in df.index:
                continue

            historical_volume = float(
                df.loc[minute, "volume"]
            )

            difference = live_volume - historical_volume

            print(
                "{:<22} {:>16.0f} {:>18.0f} {:>15.0f}".format(
                    minute.strftime("%H:%M"),
                    historical_volume,
                    live_volume,
                    difference,
                )
            )

            compared += 1

        if compared == 0:
            print("\nNo complete matching minutes available.")
            print("Try running the test for a longer period.")

        print("\nTest completed.")


if __name__ == "__main__":
    VolumeAccuracyTest().run()
