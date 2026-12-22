
"""
Historical + Live Candle Manager.

Responsibilities:
1. Validate FYERS authentication before starting data services.
2. Start live WebSocket and buffer incoming quotes.
3. Download historical candles.
4. Separate completed and forming candles.
5. Seed the current forming candle.
6. Replay buffered live quotes.
7. Continue live candle generation.
8. Save completed candles to Parquet.

Storage:
    Completed candles -> Memory + Parquet
    Forming candles   -> Memory only

Run through:
    LIVE/run_historical_live_manager.py
"""

from __future__ import annotations

import threading

from datetime import date
from pathlib import Path
from typing import Optional

import pandas as pd

from BROKER.FYERS.config import get_fyers_config
from BROKER.FYERS.historical_data import (
    FyersHistoricalData,
    TIMEZONE,
)
from BROKER.FYERS.live_data import FyersLiveData
from BROKER.FYERS.token_manager import FyersTokenManager

from LIVE.candle_generator_backup import LiveCandleGenerator


class HistoricalLiveManager:
    """
    Manage historical candles and live quotes for multiple symbols.

    Startup sequence:
        1. Validate FYERS authentication.
        2. Create historical downloader.
        3. Start live WebSocket.
        4. Buffer incoming quotes.
        5. Download historical candles.
        6. Separate completed and forming candles.
        7. Seed the forming candle.
        8. Replay buffered quotes.
        9. Continue live candle generation.

    Storage:
        Completed candles -> Memory + Parquet
        Forming candles   -> Memory only
    """

    REQUIRED_COLUMNS = [
        "timestamp",
        "symbol",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]

    def __init__(
        self,
        symbols: list[str],
        timeframe_minutes: int = 1,
        start_date: Optional[str] = None,
        historical_days: Optional[int] = None,
        historical_downloader=None,
        live_data_factory=None,
        generator=None,
        data_dir=None,
        token_manager=None,
        completed_candle_callback=None,
        historical_symbols: Optional[list[str]] = None,
    ):
        if not symbols:
            raise ValueError("At least one symbol is required.")

        if timeframe_minutes <= 0:
            raise ValueError(
                "timeframe_minutes must be greater than zero."
            )

        self.symbols = list(dict.fromkeys(symbols))

        self.historical_symbols = list(dict.fromkeys(
            historical_symbols if historical_symbols is not None else symbols
        ))

        invalid_symbols = [
            symbol for symbol in self.historical_symbols
            if symbol not in self.symbols
        ]

        if invalid_symbols:
            raise ValueError(
                f"Historical symbols must also be WebSocket symbols: {invalid_symbols}"
            )

        self.timeframe_minutes = timeframe_minutes

        self.start_date = start_date
        self.historical_days = historical_days

        # Remember whether the real FYERS live client is being used.
        # Authentication is automatically required for the real client.
        self.live_data_factory = (
            live_data_factory
            if live_data_factory is not None
            else FyersLiveData
        )

        self.requires_fyers_auth = (
            self.live_data_factory is FyersLiveData
        )

        # Allow authentication manager injection for testing.
        self.token_manager = token_manager

        # Delay default downloader creation until authentication succeeds.
        self.downloader = historical_downloader

        # Candle generator.
        self.generator = (
            generator
            if generator is not None
            else LiveCandleGenerator(
                timeframe_minutes=timeframe_minutes
            )
        )

        # Data storage directory.
        if data_dir is None:
            data_dir = getattr(
                self.downloader,
                "data_dir",
                Path("DATABASE/historical_data"),
            )

        self.data_dir = Path(
            data_dir
            if data_dir is not None
            else Path(__file__).resolve().parents[1]
            / "DATABASE"
            / "historical_data"
        )

        self.data_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        # Completed candles indexed by symbol.
        self.history = {
            symbol: pd.DataFrame(columns=self.REQUIRED_COLUMNS)
            for symbol in self.historical_symbols
        }

        # Quotes received before historical initialization.
        self.quote_buffer = []

        # Symbols ready for live processing.
        self.initialized_symbols = set()

        self.live_client = None

        self.running = False
        self.initializing = False

        self.lock = threading.RLock()

        # Optional callback for strategy engines.
        self.completed_candle_callback = completed_candle_callback

    # =========================================================
    # AUTHENTICATION
    # =========================================================

    def _ensure_authentication(self):
        """
        Validate FYERS authentication before starting data services.

        If a real FYERS client is used, authentication is checked
        automatically unless a custom token manager is injected.

        Custom/fake live clients used in unit tests do not require
        real FYERS authentication.
        """

        if self.token_manager is not None:

            print("\nChecking FYERS authentication...")

            self.token_manager.ensure_valid_token()

            print("FYERS authentication ready.")

            return

        if self.requires_fyers_auth:

            print("\nChecking FYERS authentication...")

            token_manager = FyersTokenManager()

            token_manager.ensure_valid_token()

            print("FYERS authentication ready.")

    # =========================================================
    # TIME HANDLING
    # =========================================================

    @staticmethod
    def _now():
        return pd.Timestamp.now(tz=TIMEZONE)

    @staticmethod
    def _normalize_timestamps(
        df: pd.DataFrame,
    ) -> pd.DataFrame:
        """
        Normalize timestamps to Asia/Kolkata.

        utc=True handles mixed timezone-aware timestamps
        and ISO timestamp strings.
        """

        df = df.copy()

        if df.empty:
            return df

        df["timestamp"] = (
            pd.to_datetime(
                df["timestamp"],
                utc=True,
                errors="coerce",
            )
            .dt.tz_convert(TIMEZONE)
        )

        return df.dropna(subset=["timestamp"])

    def _get_interval_start(
        self,
        timestamp,
    ) -> pd.Timestamp:
        """
        Get the starting time of the candle interval.

        FYERS timestamps represent candle START time.
        No one-minute subtraction is applied.
        """

        timestamp = pd.Timestamp(timestamp)

        if timestamp.tzinfo is None:
            timestamp = timestamp.tz_localize(TIMEZONE)
        else:
            timestamp = timestamp.tz_convert(TIMEZONE)

        total_minutes = (
            timestamp.hour * 60 + timestamp.minute
        )

        interval_minutes = (
            total_minutes // self.timeframe_minutes
        ) * self.timeframe_minutes

        hour = interval_minutes // 60
        minute = interval_minutes % 60

        return timestamp.replace(
            hour=hour,
            minute=minute,
            second=0,
            microsecond=0,
            nanosecond=0,
        )

    # =========================================================
    # FILE HANDLING
    # =========================================================

    def _parquet_path(self, symbol: str) -> Path:

        safe_symbol = (
            symbol.replace(":", "_")
            .replace("/", "_")
        )

        return self.data_dir / (
            f"{safe_symbol}_{self.timeframe_minutes}.parquet"
        )

    # =========================================================
    # HISTORICAL DATA
    # =========================================================

    def _fetch_historical_data(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """
        Fetch historical candles without saving them
        through the historical downloader.
        """

        if self.downloader is None:
            raise RuntimeError(
                "Historical downloader has not been initialized."
            )

        end_date = self._now().date()

        if self.historical_days is not None:
            start_date = (
                end_date - pd.offsets.BDay(self.historical_days - 1)
            ).date().isoformat()
        else:
            start_date = (
                self.start_date or end_date.isoformat()
            )

        end_date = end_date.isoformat()

        print(f"Historical lookback: {self.historical_days} days")
        print(f"Historical start date: {start_date}")
        print(f"Historical end date: {end_date}")
        print(f"Historical symbol: {symbol}")

        df = self.downloader.get_history(
            symbol=symbol,
            resolution=str(self.timeframe_minutes),
            start_date=start_date,
            end_date=end_date,
            save=False,
        )

        if df is None or df.empty:
            return pd.DataFrame(
                columns=self.REQUIRED_COLUMNS
            )

        df = df.copy()

        missing_columns = [
            column
            for column in self.REQUIRED_COLUMNS
            if column not in df.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Historical data for {symbol} is missing "
                f"columns: {missing_columns}"
            )

        df = self._normalize_timestamps(df)

        df["symbol"] = symbol

        numeric_columns = [
            "open",
            "high",
            "low",
            "close",
            "volume",
        ]

        for column in numeric_columns:
            df[column] = pd.to_numeric(
                df[column],
                errors="coerce",
            )

        df = df.dropna(
            subset=[
                "timestamp",
                "open",
                "high",
                "low",
                "close",
                "volume",
            ]
        )

        return (
            df.drop_duplicates(
                ["timestamp", "symbol"],
                keep="last",
            )
            .sort_values("timestamp")
            .reset_index(drop=True)
        )

    # =========================================================
    # SYMBOL INITIALIZATION
    # =========================================================

    def _initialize_symbol(
        self,
        symbol: str,
        historical_df: pd.DataFrame,
        snapshot_time: pd.Timestamp,
    ):
        """
        Separate completed historical candles from the
        current forming candle and seed the latter.
        """

        historical_df = historical_df.copy()

        if historical_df.empty:

            with self.lock:

                self.history[symbol] = pd.DataFrame(
                    columns=self.REQUIRED_COLUMNS
                )

                self.initialized_symbols.add(symbol)

            return

        historical_df = self._normalize_timestamps(
            historical_df
        )

        historical_df = (
            historical_df.sort_values("timestamp")
            .reset_index(drop=True)
        )

        current_interval_start = (
            self._get_interval_start(snapshot_time)
        )

        latest_row = historical_df.iloc[-1]

        latest_timestamp = pd.Timestamp(
            latest_row["timestamp"]
        )

        latest_is_current = (
            latest_timestamp == current_interval_start
        )

        if latest_is_current:

            # Everything except the latest candle is completed.
            completed_df = historical_df.iloc[:-1].copy()

            partial_candle = latest_row.to_dict()

            # Estimate cumulative session volume from
            # historical candles available at initialization.
            session_date = snapshot_time.date()

            session_history = historical_df[
                historical_df["timestamp"].dt.date
                == session_date
            ]

            cumulative_volume = float(
                session_history["volume"].sum()
            )

            self.generator.seed_current_candle(
                candle=partial_candle,
                cumulative_volume=cumulative_volume,
                as_of=snapshot_time,
            )

        else:

            completed_df = historical_df

        completed_df = self._normalize_timestamps(
            completed_df
        )

        with self.lock:

            self.history[symbol] = completed_df

            self.initialized_symbols.add(symbol)

        # Persist completed historical candles.
        self._save_completed(completed_df)

    # =========================================================
    # PARQUET STORAGE
    # =========================================================

    def _save_completed(
        self,
        candles: pd.DataFrame,
    ):
        """
        Merge completed candles into Parquet.

        Unique key:
            timestamp + symbol
        """

        if candles is None or candles.empty:
            return

        candles = candles.copy()

        if "timestamp" not in candles.columns:
            raise ValueError(
                "Candles must contain timestamp."
            )

        if "symbol" not in candles.columns:
            raise ValueError(
                "Candles must contain symbol."
            )

        for symbol, new_rows in candles.groupby("symbol"):

            path = self._parquet_path(symbol)

            new_rows = self._normalize_timestamps(
                new_rows.copy()
            )

            if path.exists():

                existing = pd.read_parquet(path)

                existing = self._normalize_timestamps(
                    existing
                )

                combined = pd.concat(
                    [existing, new_rows],
                    ignore_index=True,
                )

            else:

                combined = new_rows

            combined = self._normalize_timestamps(
                combined
            )

            combined = (
                combined.drop_duplicates(
                    ["timestamp", "symbol"],
                    keep="last",
                )
                .sort_values("timestamp")
                .reset_index(drop=True)
            )

            combined.to_parquet(
                path,
                index=False,
            )

    # =========================================================
    # DYNAMIC SYMBOL MANAGEMENT
    # =========================================================

    def add_symbols(self, symbols):
        """Subscribe and initialize new symbols without restarting."""

        if not self.running or self.live_client is None:
            raise RuntimeError("Manager must be running before adding symbols.")

        if isinstance(symbols, str):
            raise TypeError("symbols must be a list of strings.")

        if not symbols:
            return []

        cleaned = []

        for symbol in symbols:
            if not isinstance(symbol, str) or not symbol.strip():
                raise ValueError("Every symbol must be a non-empty string.")
            cleaned.append(symbol.strip())

        new_symbols = list(dict.fromkeys(
            symbol for symbol in cleaned
            if symbol not in self.symbols
        ))

        if not new_symbols:
            print("All requested symbols are already managed.")
            return []

        added = []

        try:
            # Register symbols first so incoming quotes can be buffered.
            with self.lock:
                for symbol in new_symbols:
                    self.symbols.append(symbol)
                    self.history[symbol] = pd.DataFrame(
                        columns=self.REQUIRED_COLUMNS
                    )
                added.extend(new_symbols)

            # Subscribe to live quotes and depth.
            self.live_client.subscribe_symbols(new_symbols)

            # Download and initialize historical data.
            for symbol in new_symbols:
                print(f"Initializing new symbol: {symbol}")

                historical_df = self._fetch_historical_data(symbol)
                snapshot_time = self._now()

                self._initialize_symbol(
                    symbol=symbol,
                    historical_df=historical_df,
                    snapshot_time=snapshot_time,
                )

                print(
                    f"{symbol}: "
                    f"{len(self.history[symbol])} completed candles ready."
                )

            # Replay only the buffered quotes belonging to new symbols.
            with self.lock:
                selected_quotes = [
                    quote for quote in self.quote_buffer
                    if quote.get("symbol") in new_symbols
                ]

                self.quote_buffer = [
                    quote for quote in self.quote_buffer
                    if quote.get("symbol") not in new_symbols
                ]

                selected_quotes.sort(
                    key=lambda quote: (
                        quote.get("exchange_feed_time")
                        or quote.get("last_traded_time")
                        or quote.get("received_at")
                        or ""
                    )
                )

                for quote in selected_quotes:
                    self._process_quote(quote)

            print("New symbols initialized successfully:", new_symbols)
            return new_symbols

        except Exception:
            print("New symbol initialization failed. Rolling back.")

            try:
                self.live_client.unsubscribe_symbols(new_symbols)
            except Exception as unsubscribe_error:
                print("Unsubscription warning:", unsubscribe_error)

            with self.lock:
                for symbol in added:
                    self.symbols.remove(symbol)
                    self.history.pop(symbol, None)
                    self.initialized_symbols.discard(symbol)

                    self.generator.current_candles.pop(symbol, None)
                    self.generator.previous_volumes.pop(symbol, None)
                    self.generator.last_event_times.pop(symbol, None)

                self.quote_buffer = [
                    quote for quote in self.quote_buffer
                    if quote.get("symbol") not in added
                ]

            raise

    def remove_symbols(self, symbols):

        if isinstance(symbols, str):
            raise TypeError("symbols must be a list of strings.")

        if not symbols:
            return []

        requested = list(dict.fromkeys(symbols))

        with self.lock:

            removable = [
                symbol for symbol in requested
                if symbol in self.symbols
            ]

            if not removable:
                print("No requested symbols are currently managed.")
                return []

            # Unsubscribe before removing local state.
            if self.live_client is not None:
                self.live_client.unsubscribe_symbols(removable)

            for symbol in removable:

                # Remove from WebSocket-managed symbols.
                self.symbols.remove(symbol)

                # Remove from historical symbols.
                if symbol in self.historical_symbols:
                    self.historical_symbols.remove(symbol)

                # Remove historical data.
                self.history.pop(symbol, None)

                # Remove initialization status.
                self.initialized_symbols.discard(symbol)

                # Remove candle generator state.
                self.generator.current_candles.pop(symbol, None)
                self.generator.previous_volumes.pop(symbol, None)
                self.generator.last_event_times.pop(symbol, None)

            # Remove buffered quotes for deleted symbols.
            self.quote_buffer = [
                quote for quote in self.quote_buffer
                if quote.get("symbol") not in removable
            ]

        print("Removed symbols from live manager:", removable)

        return removable

    # =========================================================
    # LIVE QUOTE PROCESSING
    # =========================================================

    def _process_quote(
        self,
        quote: dict,
    ):
        """
        Pass a live quote to the candle generator.
        """

        symbol = quote.get("symbol")

        if symbol not in self.historical_symbols:
            return

        if symbol not in self.initialized_symbols:
            return

        result = self.generator.update_quote(quote)

        if not result:
            return

        completed_candles = result.get(
            "completed_candles",
            [],
        )

        if not completed_candles:
            return

        completed_df = pd.DataFrame(
            completed_candles
        )

        if completed_df.empty:
            return

        completed_df = self._normalize_timestamps(
            completed_df
        )

        with self.lock:

            existing = self.history[symbol]

            combined = pd.concat(
                [existing, completed_df],
                ignore_index=True,
            )

            combined = self._normalize_timestamps(
                combined
            )

            combined = (
                combined.drop_duplicates(
                    ["timestamp", "symbol"],
                    keep="last",
                )
                .sort_values("timestamp")
                .reset_index(drop=True)
            )

            self.history[symbol] = combined

        self._save_completed(completed_df)

        # Forward only live completed candles to the strategy.
        if self.completed_candle_callback is not None:

            try:
                self.completed_candle_callback(
                    completed_candles
                )

            except Exception as callback_error:
                print(
                    "Completed candle callback error:",
                    repr(callback_error)
                )

    # =========================================================
    # LIVE CALLBACKS
    # =========================================================

    def on_quote(self, quote: dict):
        if not quote:
            return

        symbol = quote.get("symbol")

        # Ignore symbols not subscribed to the WebSocket.
        if symbol not in self.symbols:
            return

        # Ignore live-only symbols that do not require candle generation.
        if symbol not in self.historical_symbols:
            return

        with self.lock:

            # Buffer quotes until historical data is initialized.
            if symbol not in self.initialized_symbols:
                self.quote_buffer.append(quote.copy())
                return

            # Process initialized symbols immediately.
            self._process_quote(quote)

    def on_depth(
        self,
        depth: dict,
    ):
        """
        Receive market-depth updates.

        Depth is not currently used for candle generation.
        The callback is retained for future research use.
        """

        pass

    def on_error(self, error):

        print(f"[LIVE ERROR] {error}")

    def on_close(self, message):

        print(f"[LIVE CLOSED] {message}")

    # =========================================================
    # START MANAGER
    # =========================================================

    def start(self):
        """
        Start authentication, live data and historical data.

        Authentication must succeed before either FYERS
        data service is initialized.
        """

        if self.running:

            print(
                "HistoricalLiveManager is already running."
            )

            return

        print("\nStarting Historical Live Manager...")

        self.running = True
        self.initializing = True

        try:

            # -------------------------------------------------
            # 1. Validate FYERS authentication.
            # -------------------------------------------------

            self._ensure_authentication()

            # -------------------------------------------------
            # 2. Create historical downloader after auth.
            # -------------------------------------------------

            if self.downloader is None:

                self.downloader = FyersHistoricalData()

            # -------------------------------------------------
            # 3. Start live WebSocket.
            # -------------------------------------------------

            print("\nStarting live feed...")

            self.live_client = self.live_data_factory(
                symbols=self.symbols,
                on_quote=self.on_quote,
                on_depth=self.on_depth,
                on_error=self.on_error,
                on_close=self.on_close,
            )

            self.live_client.start()

            print("Live feed started.")

            # -------------------------------------------------
            # 4. Fetch history and initialize each symbol.
            # -------------------------------------------------

            for symbol in self.historical_symbols:

                if not self.running:
                    break

                print(
                    f"\nDownloading historical data: {symbol}"
                )

                historical_df = (
                    self._fetch_historical_data(symbol)
                )

                snapshot_time = self._now()

                self._initialize_symbol(
                    symbol=symbol,
                    historical_df=historical_df,
                    snapshot_time=snapshot_time,
                )

                print(
                    f"{symbol}: "
                    f"{len(self.history[symbol])} "
                    "completed candles initialized."
                )

            # -------------------------------------------------
            # 5. Replay buffered quotes.
            # -------------------------------------------------

            print("\nReplaying buffered live quotes...")

            with self.lock:

                buffered_quotes = self.quote_buffer.copy()

                self.quote_buffer.clear()

                buffered_quotes.sort(
                    key=lambda quote: (
                        quote.get("exchange_feed_time")
                        or quote.get("last_traded_time")
                        or quote.get("received_at")
                        or ""
                    )
                )

                for quote in buffered_quotes:

                    self._process_quote(quote)

                self.initializing = False

            print(
                "\nHistorical + Live Manager is running."
            )

            print(
                "Completed candles are saved to Parquet."
            )

            print(
                "Forming candles are available in memory."
            )

        except Exception:

            self.initializing = False

            self.stop()

            raise

    # =========================================================
    # DATA ACCESS
    # =========================================================

    def get_history(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """
        Return completed candles for one symbol.
        """

        if symbol not in self.history:

            raise ValueError(
                f"Unknown symbol: {symbol}"
            )

        with self.lock:

            return self.history[symbol].copy()

    def get_current_candle(self, symbol: str):


        if symbol not in self.historical_symbols:
            raise ValueError(
                f"Unknown historical symbol: {symbol}"
            )

        with self.lock:

            candle = self.generator.get_current_candle(symbol)

            return (
                candle.copy()
                if candle is not None
                else None
            )
        
    def get_all_current_candles(self):
        """
        Return current forming candles for all symbols.
        """

        with self.lock:

            return self.generator.get_all_current_candles()

    def get_combined_data(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """
        Return completed candles plus the current forming candle.
        """

        if symbol not in self.history:

            raise ValueError(
                f"Unknown symbol: {symbol}"
            )

        with self.lock:

            completed = self.history[symbol].copy()

            current = self.generator.get_current_candle(
                symbol
            )

            if current is None:

                return completed

            current_df = pd.DataFrame([current])

            combined = pd.concat(
                [completed, current_df],
                ignore_index=True,
            )

            combined = self._normalize_timestamps(
                combined
            )

            return (
                combined.drop_duplicates(
                    ["timestamp", "symbol"],
                    keep="last",
                )
                .sort_values("timestamp")
                .reset_index(drop=True)
            )

    # =========================================================
    # STOP MANAGER
    # =========================================================

    def stop(self):
        """
        Stop the live feed and manager.
        """

        print("\nStopping Historical Live Manager...")

        self.running = False

        if self.live_client is not None:

            try:

                self.live_client.stop()

            except Exception as error:

                print(
                    f"Error stopping live feed: {error}"
                )

            finally:

                self.live_client = None

        self.initializing = False

        print("Historical Live Manager stopped.")
