
"""
Run Historical + Live Candle Manager using FYERS.

Run from project root:

python -m LIVE.run_historical_live_manager
"""

import time
from datetime import date

from LIVE.historical_live_manager_backup import HistoricalLiveManager


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

SYMBOLS = [
    "NSE:SBIN-EQ",
    "NSE:RELIANCE-EQ",
    "NSE:INFY-EQ",
]

TIMEFRAME_MINUTES = 1

START_DATE = date.today().isoformat()


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    manager = HistoricalLiveManager(
        symbols=SYMBOLS,
        timeframe_minutes=TIMEFRAME_MINUTES,
        start_date=START_DATE,
    )

    try:

        manager.start()

        print("\nLive manager is active.")
        print("Press CTRL+C to stop.\n")

        while True:

            time.sleep(5)

            print("\n" + "=" * 60)
            print("CURRENT FORMING CANDLES")
            print("=" * 60)

            candles = manager.get_all_current_candles()

            for symbol, candle in candles.items():

                print(f"\n{symbol}")
                print(
                    f"Time:   {candle['timestamp']}"
                )
                print(
                    f"Open:   {candle['open']}"
                )
                print(
                    f"High:   {candle['high']}"
                )
                print(
                    f"Low:    {candle['low']}"
                )
                print(
                    f"Close:  {candle['close']}"
                )
                print(
                    f"Volume: {candle['volume']}"
                )

    except KeyboardInterrupt:

        print("\nStopping live manager...")

    finally:

        manager.stop()


if __name__ == "__main__":
    main()
