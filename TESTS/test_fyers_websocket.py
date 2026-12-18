import time
from collections import Counter

from BROKER.FYERS.token_manager import FyersTokenManager
from BROKER.FYERS.live_data import FyersLiveData


SYMBOLS = [
    "NSE:NIFTY26D2225650CE",
    "NSE:NIFTY26D2225650PE",
]

received = Counter()


def on_quote(quote):
    symbol = quote.get("symbol")
    received[symbol] += 1

    print(
        "QUOTE:",
        symbol,
        "| LTP:", quote.get("ltp"),
        "| Time:", quote.get("exchange_feed_time")
    )


def on_error(error):
    print("WEBSOCKET ERROR:", repr(error))


def on_close(message):
    print("WEBSOCKET CLOSED:", repr(message))


def main():

    print("=" * 55)
    print("ISOLATED FYERS WEBSOCKET TEST")
    print("=" * 55)

    token_manager = FyersTokenManager()
    config = token_manager.ensure_valid_token()

    feed = FyersLiveData(
        symbols=SYMBOLS,
        config=config,
        on_quote=on_quote,
        on_error=on_error,
        on_close=on_close,
        reconnect=False,
    )

    try:

        print("\nStarting WebSocket...")
        feed.start()

        print("\nMonitoring for 60 seconds...")

        time.sleep(60)

    except KeyboardInterrupt:
        print("\nTest interrupted.")

    finally:

        feed.stop()

        print("\n" + "=" * 55)
        print("WEBSOCKET TEST SUMMARY")
        print("=" * 55)

        for symbol in SYMBOLS:
            print(symbol, ":", received[symbol], "ticks")

        print("TOTAL TICKS:", sum(received.values()))


if __name__ == "__main__":
    main()