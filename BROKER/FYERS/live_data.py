
"""
FYERS live market data collector.

Collects:
1. Live quotes through SymbolUpdate.
2. Five-level market depth through DepthUpdate.

Subscriptions are sent only after FYERS confirms authentication.

Import:
    from BROKER.FYERS.live_data import FyersLiveData
"""

from datetime import datetime
from zoneinfo import ZoneInfo

from BROKER.FYERS.config import get_fyers_config


TIMEZONE = ZoneInfo("Asia/Kolkata")


class FyersLiveData:
    """Connect to FYERS Data Socket and receive live market data."""

    def __init__(
        self,
        symbols,
        on_quote=None,
        on_depth=None,
        on_error=None,
        on_close=None,
        config=None,
        socket_factory=None,
        reconnect=True,
    ):
        if isinstance(symbols, str):
            raise TypeError("symbols must be a list of symbol strings.")

        if not symbols:
            raise ValueError("At least one symbol is required.")

        cleaned_symbols = []

        for symbol in symbols:
            if not isinstance(symbol, str) or not symbol.strip():
                raise ValueError(
                    "Every symbol must be a non-empty string."
                )

            cleaned_symbols.append(symbol.strip())

        self.symbols = list(dict.fromkeys(cleaned_symbols))

        self.on_quote = on_quote
        self.on_depth = on_depth
        self.on_error = on_error
        self.on_close = on_close

        self.config = (
            config
            if config is not None
            else get_fyers_config(require_access_token=True)
        )

        self.socket_factory = socket_factory
        self.reconnect = reconnect

        self.socket = None
        self._subscriptions_sent = False

    @staticmethod
    def _convert_timestamp(value):
        """Convert Unix timestamp to Indian market time."""

        if value in (None, "", 0):
            return None

        try:
            return datetime.fromtimestamp(
                float(value),
                tz=TIMEZONE,
            ).isoformat()

        except (TypeError, ValueError, OSError):
            return None

    @staticmethod
    def normalize_quote(message):
        """Normalize a FYERS SymbolUpdate message."""

        return {
            "symbol": message.get("symbol"),
            "ltp": message.get("ltp"),
            "open": message.get("open_price"),
            "high": message.get("high_price"),
            "low": message.get("low_price"),
            "previous_close": message.get("prev_close_price"),
            "volume": message.get("vol_traded_today"),
            "last_traded_qty": message.get("last_traded_qty"),
            "average_trade_price": message.get("avg_trade_price"),
            "bid_price": message.get("bid_price"),
            "ask_price": message.get("ask_price"),
            "bid_size": message.get("bid_size"),
            "ask_size": message.get("ask_size"),
            "total_buy_qty": message.get("tot_buy_qty"),
            "total_sell_qty": message.get("tot_sell_qty"),
            "change": message.get("ch"),
            "change_percent": message.get("chp"),
            "last_traded_time": FyersLiveData._convert_timestamp(
                message.get("last_traded_time")
            ),
            "exchange_feed_time": FyersLiveData._convert_timestamp(
                message.get("exch_feed_time")
            ),
            "received_at": datetime.now(TIMEZONE).isoformat(),
        }

    @staticmethod
    def normalize_depth(message):
        """Normalize a FYERS five-level DepthUpdate message."""

        bids = []
        asks = []

        for level in range(1, 6):
            bids.append({
                "level": level,
                "price": message.get(f"bid_price{level}", 0),
                "quantity": message.get(f"bid_size{level}", 0),
                "orders": message.get(f"bid_order{level}", 0),
            })

            asks.append({
                "level": level,
                "price": message.get(f"ask_price{level}", 0),
                "quantity": message.get(f"ask_size{level}", 0),
                "orders": message.get(f"ask_order{level}", 0),
            })

        return {
            "symbol": message.get("symbol"),
            "bids": bids,
            "asks": asks,
            "received_at": datetime.now(TIMEZONE).isoformat(),
        }

    def _subscribe(self):
        """Subscribe to quotes and depth after authentication."""

        if self._subscriptions_sent:
            return

        print("FYERS authentication confirmed.")

        print("Subscribing to live quotes...")

        self.socket.subscribe(
            symbols=self.symbols,
            data_type="SymbolUpdate",
        )

        print("Subscribing to market depth...")

        self.socket.subscribe(
            symbols=self.symbols,
            data_type="DepthUpdate",
        )

        self._subscriptions_sent = True

        print("Quote and depth subscriptions requested.")

    def _handle_message(self, message):
        """Process incoming FYERS WebSocket messages."""

        if not isinstance(message, dict):
            return

        message_type = message.get("type")

        # Wait for successful authentication before subscribing.
        if message_type == "cn":

            if message.get("s") == "ok":
                self._subscribe()

            else:
                self._handle_error(message)

            return

        # Ignore subscription acknowledgements and connection notices.
        if message_type in {"ful", "sub"}:
            print("FYERS:", message.get("message", message_type))
            return

        # Live quote message.
        if message_type == "sf":
            quote = self.normalize_quote(message)

            if self.on_quote:
                self.on_quote(quote)

            return

        # Five-level market depth message.
        if message_type == "dp":
            depth = self.normalize_depth(message)

            if self.on_depth:
                self.on_depth(depth)

    def _handle_error(self, message):
        print("FYERS WebSocket error:", message)

        if self.on_error:
            self.on_error(message)

    def _handle_close(self, message):
        print("FYERS WebSocket closed:", message)

        if self.on_close:
            self.on_close(message)

    def _handle_connect(self):
        """Keep the socket running; wait for authentication message."""

        print("FYERS WebSocket transport connected.")
        print("Waiting for authentication confirmation...")

        self.socket.keep_running()

    def start(self):
        """Create and start the FYERS Data Socket connection."""

        if self.socket is not None:
            print("FYERS socket is already initialized.")
            return

        if self.socket_factory is None:
            try:
                from fyers_apiv3.FyersWebsocket import data_ws

            except ImportError as exc:
                raise ImportError(
                    "Install FYERS SDK using: "
                    "python -m pip install fyers-apiv3"
                ) from exc

            self.socket_factory = data_ws.FyersDataSocket

        formatted_token = (
            f"{self.config.client_id}:{self.config.access_token}"
        )

        self.socket = self.socket_factory(
            access_token=formatted_token,
            log_path="",
            litemode=False,
            write_to_file=False,
            reconnect=self.reconnect,
            on_connect=self._handle_connect,
            on_close=self._handle_close,
            on_error=self._handle_error,
            on_message=self._handle_message,
            reconnect_retry=10,
        )

        print("Starting FYERS live data connection...")

        try:
            self.socket.connect()

        except Exception:
            self.socket = None
            self._subscriptions_sent = False
            raise

    def stop(self):
        """Close the FYERS Data Socket connection safely."""

        if self.socket is None:
            print("FYERS socket is not running.")
            return

        socket = self.socket

        try:
            print("Closing FYERS live data connection...")
            socket.close_connection()
            print("FYERS live data connection closed.")

        except Exception as exc:
            self._handle_error({
                "message": "Error while closing FYERS connection",
                "error": str(exc),
            })

        finally:
            self.socket = None
            self._subscriptions_sent = False
