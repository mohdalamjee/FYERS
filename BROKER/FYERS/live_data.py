
"""
FYERS live market data collector.

Collects:
1. Live quotes through SymbolUpdate.
2. Five-level market depth through DepthUpdate.

Subscriptions are sent only after FYERS confirms authentication.

Import:
    from BROKER.FYERS.live_data import FyersLiveData
"""

import socket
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

    # =========================================================
    # IPV4 WORKAROUND
    # =========================================================

    @staticmethod
    def _force_ipv4():
        """
        Prefer IPv4 for socket connections.

        This addresses the IPv6 connectivity issue observed
        with the FYERS WebSocket endpoint.
        """

        original_getaddrinfo = socket.getaddrinfo

        def ipv4_getaddrinfo(*args, **kwargs):
            results = original_getaddrinfo(*args, **kwargs)

            ipv4_results = [
                result
                for result in results
                if result[0] == socket.AF_INET
            ]

            return ipv4_results or results

        socket.getaddrinfo = ipv4_getaddrinfo

        print("IPv4 preference enabled for socket connections.")

    # =========================================================
    # TIMESTAMP CONVERSION
    # =========================================================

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

    # =========================================================
    # QUOTE NORMALIZATION
    # =========================================================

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

    # =========================================================
    # MARKET DEPTH NORMALIZATION
    # =========================================================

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

    # =========================================================
    # SUBSCRIPTION
    # =========================================================

    # def _subscribe(self):
    #     """Subscribe only to live quotes after authentication."""

    #     if self._subscriptions_sent:
    #         return

    #     print("FYERS authentication confirmed.")
    #     print("Subscribing to live quotes...")

    #     self.socket.subscribe(
    #         symbols=self.symbols,
    #         data_type="SymbolUpdate",
    #     )

    #     self._subscriptions_sent = True

    #     print("Live quote subscription requested.")
    def _subscribe(self):
        """Subscribe only to live quotes after authentication."""

        if self._subscriptions_sent:
            return

        print("\n========== FYERS SUBSCRIPTION ==========")

        for symbol in self.symbols:
            print(f"SUBSCRIBING: {symbol}")

        print("=======================================\n")

        self.socket.subscribe(
            symbols=self.symbols,
            data_type="SymbolUpdate",
        )

        self._subscriptions_sent = True

        print("Live quote subscription requested.")
    @staticmethod
    def _validate_symbols(symbols):
        """Validate and deduplicate a list of symbols."""

        if isinstance(symbols, str):
            raise TypeError("symbols must be a list of strings.")

        if not symbols:
            return []

        cleaned = []

        for symbol in symbols:
            if not isinstance(symbol, str) or not symbol.strip():
                raise ValueError(
                    "Every symbol must be a non-empty string."
                )

            cleaned.append(symbol.strip())

        return list(dict.fromkeys(cleaned))

    def subscribe_symbols(self, symbols):
        """Dynamically subscribe to additional symbols."""

        new_symbols = self._validate_symbols(symbols)

        if not new_symbols:
            print("No new symbols supplied.")
            return []

        added_symbols = [
            symbol for symbol in new_symbols
            if symbol not in self.symbols
        ]

        if not added_symbols:
            print("All requested symbols are already subscribed.")
            return []

        if self.socket is None or not self._subscriptions_sent:
            self.symbols.extend(added_symbols)
            print("Symbols added to the pending subscription list.")
            return added_symbols

        self.socket.subscribe(
            symbols=added_symbols,
            data_type="SymbolUpdate",
        )

        self.socket.subscribe(
            symbols=added_symbols,
            data_type="DepthUpdate",
        )

        self.symbols.extend(added_symbols)

        print("Dynamically subscribed:", added_symbols)

        return added_symbols

    def unsubscribe_symbols(self, symbols):
        """Dynamically unsubscribe from specified symbols."""

        requested_symbols = self._validate_symbols(symbols)

        if not requested_symbols:
            print("No symbols supplied for unsubscription.")
            return []

        existing_symbols = [
            symbol for symbol in requested_symbols
            if symbol in self.symbols
        ]

        if not existing_symbols:
            print("None of the requested symbols are subscribed.")
            return []

        if self.socket is not None and self._subscriptions_sent:
            self.socket.unsubscribe(
                symbols=existing_symbols,
                data_type="SymbolUpdate",
            )

            self.socket.unsubscribe(
                symbols=existing_symbols,
                data_type="DepthUpdate",
            )

        self.symbols = [
            symbol for symbol in self.symbols
            if symbol not in existing_symbols
        ]

        print("Unsubscribed:", existing_symbols)

        return existing_symbols

    # =========================================================
    # MESSAGE HANDLERS
    # =========================================================

    def _handle_message(self, message):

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
        if message_type in ("sf", "if"):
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
        print("\n========== FYERS WEBSOCKET CLOSED ==========")
        print("Close message:", repr(message))
        print("============================================\n")

        if self.on_close:
            self.on_close(message)

    def _handle_connect(self):
        self._subscriptions_sent = False

        """Keep the socket running; wait for authentication message."""

        print("FYERS WebSocket transport connected.")
        print("Waiting for authentication confirmation...")

        self.socket.keep_running()

    # =========================================================
    # START CONNECTION
    # =========================================================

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

        # Apply IPv4 preference before starting the SDK connection.
        self._force_ipv4()

        try:
            self.socket.connect()

        except Exception:
            self.socket = None
            self._subscriptions_sent = False
            raise

    # =========================================================
    # STOP CONNECTION
    # =========================================================

    def stop(self):
        """Close the FYERS Data Socket connection safely."""

        if self.socket is None:
            print("FYERS socket is not running.")
            return

        socket_instance = self.socket

        try:
            print("Closing FYERS live data connection...")
            socket_instance.close_connection()
            print("FYERS live data connection closed.")

        except Exception as exc:
            self._handle_error({
                "message": "Error while closing FYERS connection",
                "error": str(exc),
            })

        finally:
            self.socket = None
            self._subscriptions_sent = False
