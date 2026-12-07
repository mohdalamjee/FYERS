
"""
Live candle generator.

Converts normalized FYERS quote updates into OHLCV candles.

Input:
    FyersLiveData on_quote callback dictionary.

Output:
    Current forming candle.
    Newly completed candles.

Features:
    - Supports multiple symbols.
    - Supports configurable timeframes.
    - Builds OHLCV from live quotes.
    - Converts cumulative volume into incremental volume.
    - Seeds a current candle from historical OHLCV.
    - Continues updating the seeded candle with live quotes.
    - Rejects out-of-order quotes.
    - Handles cumulative-volume resets.

Default timeframe: 1 minute
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo


TIMEZONE = ZoneInfo("Asia/Kolkata")


class LiveCandleGenerator:

    def __init__(self, timeframe_minutes=1):

        if not isinstance(timeframe_minutes, int) or timeframe_minutes <= 0:
            raise ValueError("timeframe_minutes must be a positive integer.")

        self.timeframe_minutes = timeframe_minutes

        # Current candle state for each symbol.
        self.current_candles = {}

        # Last cumulative volume received for each symbol.
        self.previous_volumes = {}

        # Last accepted event timestamp for each symbol.
        self.last_event_times = {}

    @staticmethod
    def _parse_timestamp(timestamp):
        """Convert supported timestamp formats to Asia/Kolkata."""

        if isinstance(timestamp, datetime):
            result = timestamp

        elif isinstance(timestamp, (int, float)):
            result = datetime.fromtimestamp(timestamp, tz=TIMEZONE)

        elif isinstance(timestamp, str):
            result = datetime.fromisoformat(timestamp)

        else:
            raise TypeError("Unsupported timestamp format.")

        if result.tzinfo is None:
            result = result.replace(tzinfo=TIMEZONE)

        return result.astimezone(TIMEZONE)

    @classmethod
    def _get_timestamp(cls, quote):
        """
        Get exchange timestamp from quote.

        Priority:
            1. Exchange feed time
            2. Last traded time
            3. Local received time
        """

        timestamp = (
            quote.get("exchange_feed_time")
            or quote.get("last_traded_time")
            or quote.get("received_at")
        )

        if not timestamp:
            raise ValueError("Quote does not contain a usable timestamp.")

        return cls._parse_timestamp(timestamp)

    def _get_candle_start(self, timestamp):
        """Find the start time of the candle interval."""

        interval_seconds = self.timeframe_minutes * 60

        midnight = timestamp.replace(
            hour=0,
            minute=0,
            second=0,
            microsecond=0,
        )

        seconds_from_midnight = (
            timestamp - midnight
        ).total_seconds()

        interval_number = int(seconds_from_midnight // interval_seconds)

        return midnight + timedelta(
            seconds=interval_number * interval_seconds
        )

    def _get_volume_delta(self, symbol, cumulative_volume):
        """
        Convert cumulative traded volume into incremental volume.

        First update establishes the baseline.
        A cumulative-volume reset is handled without negative volume.
        """

        if cumulative_volume is None:
            return 0

        try:
            current_volume = float(cumulative_volume)
        except (TypeError, ValueError):
            return 0

        if current_volume < 0:
            return 0

        previous_volume = self.previous_volumes.get(symbol)

        self.previous_volumes[symbol] = current_volume

        if previous_volume is None:
            return 0

        difference = current_volume - previous_volume

        if difference < 0:
            # Volume counter reset.
            return current_volume

        return difference

    @staticmethod
    def _copy_candle(candle):
        """Return a copy so external code cannot modify internal state."""

        return candle.copy()

    def seed_current_candle(
        self,
        candle,
        cumulative_volume=None,
        as_of=None,
    ):
        """
        Seed the current candle using historical OHLCV data.

        Parameters:
            candle:
                Historical candle dictionary containing:
                timestamp, symbol, open, high, low, close, volume.

            cumulative_volume:
                FYERS cumulative traded volume at the historical
                snapshot time. This becomes the live volume baseline.

            as_of:
                Historical snapshot time. Live quotes older than this
                timestamp will be ignored.

        Important:
            Historical candle timestamps are candle START times.
            For example, 09:50 represents 09:50-09:51.
        """

        if not isinstance(candle, dict):
            raise TypeError("candle must be a dictionary.")

        required_fields = (
            "timestamp",
            "symbol",
            "open",
            "high",
            "low",
            "close",
            "volume",
        )

        for field in required_fields:
            if field not in candle:
                raise ValueError(
                    f"Historical candle is missing '{field}'."
                )

        symbol = candle["symbol"]

        if not symbol:
            raise ValueError("Historical candle is missing symbol.")

        timestamp = self._parse_timestamp(candle["timestamp"])
        candle_start = self._get_candle_start(timestamp)

        # Ensure the supplied timestamp is already aligned.
        if timestamp != candle_start:
            raise ValueError(
                "Historical candle timestamp must be aligned "
                "to the timeframe start."
            )

        try:
            open_price = float(candle["open"])
            high_price = float(candle["high"])
            low_price = float(candle["low"])
            close_price = float(candle["close"])
            volume = float(candle["volume"])
        except (TypeError, ValueError):
            raise ValueError("Historical OHLCV values must be numeric.")

        if min(open_price, high_price, low_price, close_price) <= 0:
            raise ValueError("Historical prices must be greater than zero.")

        if high_price < max(open_price, low_price, close_price):
            raise ValueError("Historical high is invalid.")

        if low_price > min(open_price, high_price, close_price):
            raise ValueError("Historical low is invalid.")

        if volume < 0:
            raise ValueError("Historical volume cannot be negative.")

        # Snapshot time determines which older quotes must be rejected.
        snapshot_time = (
            self._parse_timestamp(as_of)
            if as_of is not None
            else timestamp
        )

        self.current_candles[symbol] = {
            "timestamp": candle_start.isoformat(),
            "symbol": symbol,
            "open": open_price,
            "high": high_price,
            "low": low_price,
            "close": close_price,
            "volume": volume,
        }

        if cumulative_volume is not None:
            try:
                baseline = float(cumulative_volume)
            except (TypeError, ValueError):
                raise ValueError("cumulative_volume must be numeric.")

            if baseline < 0:
                raise ValueError("cumulative_volume cannot be negative.")

            self.previous_volumes[symbol] = baseline

        else:
            # The first live quote will establish the baseline.
            self.previous_volumes.pop(symbol, None)

        self.last_event_times[symbol] = snapshot_time

        return self.get_current_candle(symbol)

    def update_quote(self, quote):
        """
        Process one normalized FYERS quote.

        Returns:
            {
                "current_candle": dict,
                "completed_candles": list
            }
        """

        if not isinstance(quote, dict):
            raise TypeError("quote must be a dictionary.")

        symbol = quote.get("symbol")
        ltp = quote.get("ltp")

        if not symbol:
            raise ValueError("Quote is missing symbol.")

        if ltp is None:
            raise ValueError("Quote is missing LTP.")

        try:
            ltp = float(ltp)
        except (TypeError, ValueError):
            raise ValueError("LTP must be numeric.")

        if ltp <= 0:
            raise ValueError("LTP must be greater than zero.")

        timestamp = self._get_timestamp(quote)
        candle_start = self._get_candle_start(timestamp)

        # Reject older updates before changing the volume baseline.
        previous_event_time = self.last_event_times.get(symbol)

        if previous_event_time is not None and timestamp < previous_event_time:
            return {
                "current_candle": self.get_current_candle(symbol),
                "completed_candles": [],
            }

        current = self.current_candles.get(symbol)

        if current is not None:

            current_start = datetime.fromisoformat(
                current["timestamp"]
            )

            if candle_start < current_start:
                return {
                    "current_candle": self.get_current_candle(symbol),
                    "completed_candles": [],
                }

        # Only accepted quotes can update the volume baseline.
        volume_delta = self._get_volume_delta(
            symbol,
            quote.get("volume"),
        )

        completed = []

        if current is None:

            current = {
                "timestamp": candle_start.isoformat(),
                "symbol": symbol,
                "open": ltp,
                "high": ltp,
                "low": ltp,
                "close": ltp,
                "volume": volume_delta,
            }

            self.current_candles[symbol] = current

        else:

            current_start = datetime.fromisoformat(
                current["timestamp"]
            )

            if candle_start > current_start:

                # Finalize the previous candle.
                completed.append(self._copy_candle(current))

                # Start the new candle.
                current = {
                    "timestamp": candle_start.isoformat(),
                    "symbol": symbol,
                    "open": ltp,
                    "high": ltp,
                    "low": ltp,
                    "close": ltp,
                    "volume": volume_delta,
                }

                self.current_candles[symbol] = current

            else:

                # Update the existing candle.
                current["high"] = max(current["high"], ltp)
                current["low"] = min(current["low"], ltp)
                current["close"] = ltp
                current["volume"] += volume_delta

        self.last_event_times[symbol] = timestamp

        return {
            "current_candle": self.get_current_candle(symbol),
            "completed_candles": completed,
        }

    def get_current_candle(self, symbol):
        """Get the currently forming candle for a symbol."""

        candle = self.current_candles.get(symbol)

        if candle is None:
            return None

        return self._copy_candle(candle)

    def get_all_current_candles(self):
        """Get current candles for all subscribed symbols."""

        return {
            symbol: self._copy_candle(candle)
            for symbol, candle in self.current_candles.items()
        }
