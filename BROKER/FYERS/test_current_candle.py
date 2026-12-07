
"""
Test whether FYERS historical API returns the current
forming 1-minute candle.

Run from project root:

python -m BROKER.FYERS.test_current_candle
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from BROKER.FYERS.historical_data import FyersHistoricalData


TIMEZONE = ZoneInfo("Asia/Kolkata")


def main():

    symbol = "NSE:SBIN-EQ"

    now = datetime.now(TIMEZONE)

    start_date = (now - timedelta(days=1)).date()
    end_date = now.date()

    print("Testing FYERS current candle behaviour...")
    print("Symbol:", symbol)
    print("Current time:", now.isoformat())

    historical = FyersHistoricalData()

    df = historical.get_history(
        symbol=symbol,
        resolution="1",
        start_date=start_date,
        end_date=end_date,
        save=False,
    )

    if df.empty:
        print("\nNo historical candles returned.")
        return

    df = df.sort_values("timestamp").reset_index(drop=True)

    print("\nLatest five candles:")

    print(
        df[
            ["timestamp", "open", "high", "low", "close", "volume"]
        ].tail(5).to_string(index=False)
    )

    latest_timestamp = df.iloc[-1]["timestamp"]

    if latest_timestamp.tzinfo is None:
        latest_timestamp = latest_timestamp.replace(
            tzinfo=TIMEZONE
        )

    latest_timestamp = latest_timestamp.astimezone(TIMEZONE)

    current_minute = now.replace(
        second=0,
        microsecond=0,
    )

    print("\n========== ANALYSIS ==========")
    print("Current minute:", current_minute)
    print("Latest API candle:", latest_timestamp)

    if latest_timestamp == current_minute:
        print(
            "\nFYERS returned a candle for the current minute."
        )
        print(
            "It may be forming or may represent the latest "
            "available update. Further verification is needed."
        )

    elif latest_timestamp < current_minute:
        print(
            "\nFYERS latest candle is older than the current minute."
        )
        print(
            "The current candle may need to be constructed "
            "from live quotes."
        )

    else:
        print(
            "\nLatest candle timestamp is ahead of the current minute."
        )

    print("\nTest completed.")


if __name__ == "__main__":
    main()
