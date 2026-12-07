
"""
FYERS multiple-symbol WebSocket integration test.

Instruments:
    NSE:SBIN-EQ
    NSE:RELIANCE-EQ
    NSE:INFY-EQ

Streams:
    1. Live quotes
    2. Five-level market depth

Duration: 60 seconds

Run from project root:
python -m BROKER.FYERS.test_multiple_symbols
"""

from threading import Event
from collections import defaultdict

from BROKER.FYERS.live_data import FyersLiveData


class MultipleSymbolTest:

    SYMBOLS = [
        "NSE:SBIN-EQ",
        "NSE:RELIANCE-EQ",
        "NSE:INFY-EQ",
    ]

    def __init__(self):
        self.stop_event = Event()

        self.quote_count = defaultdict(int)
        self.depth_count = defaultdict(int)

    def on_quote(self, data):
        symbol = data["symbol"]
        self.quote_count[symbol] += 1

        print(
            f"\nQUOTE | {symbol} | "
            f"LTP: {data['ltp']} | "
            f"Volume: {data['volume']}"
        )

    def on_depth(self, data):
        symbol = data["symbol"]
        self.depth_count[symbol] += 1

        best_bid = data["bids"][0]
        best_ask = data["asks"][0]

        print(
            f"\nDEPTH | {symbol} | "
            f"Bid: {best_bid['price']} "
            f"(Qty: {best_bid['quantity']}) | "
            f"Ask: {best_ask['price']} "
            f"(Qty: {best_ask['quantity']})"
        )

    def on_error(self, error):
        print("\nWEBSOCKET ERROR:", error)

    def on_close(self, message):
        print("\nWEBSOCKET CLOSED:", message)

    def run(self):

        print("Starting multiple-symbol FYERS test...")
        print("Symbols:", self.SYMBOLS)
        print("Streams: Quotes + Five-level Depth")
        print("Duration: 60 seconds")

        collector = FyersLiveData(
            symbols=self.SYMBOLS,
            on_quote=self.on_quote,
            on_depth=self.on_depth,
            on_error=self.on_error,
            on_close=self.on_close,
        )

        try:
            collector.start()
            self.stop_event.wait(60)

        except KeyboardInterrupt:
            print("\nTest interrupted manually.")

        finally:

            if collector.socket is not None:
                try:
                    collector.socket.close_connection()
                except Exception as error:
                    print("Close warning:", error)

            print("\n========== TEST SUMMARY ==========")

            all_successful = True

            for symbol in self.SYMBOLS:

                quotes = self.quote_count[symbol]
                depths = self.depth_count[symbol]

                print(f"\n{symbol}")
                print("Quote messages:", quotes)
                print("Depth messages:", depths)

                if quotes == 0 or depths == 0:
                    all_successful = False

            print("\nTotal quote messages:", sum(self.quote_count.values()))
            print("Total depth messages:", sum(self.depth_count.values()))

            if all_successful:
                print("\nSUCCESS: All symbols received quotes and depth.")
            else:
                print("\nPARTIAL/FAILED: Some symbols did not receive both streams.")


if __name__ == "__main__":
    MultipleSymbolTest().run()
