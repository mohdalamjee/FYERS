


from __future__ import annotations

import threading
import time
from collections import deque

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
        historical_symbol_callback=None,
        retry_interval_seconds: int = 60,
        history_requests_per_second: int = 8,
        history_requests_per_minute: int = 450,
        use_historical_cache: bool = False,
        persist_completed_candles: bool = False,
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

        # Callback invoked when a symbol becomes historically initialized.
        self.historical_symbol_callback = historical_symbol_callback
        self.retry_interval_seconds = max(60, int(retry_interval_seconds))
        self.pending_historical_symbols = []
        self.retry_thread = None
        self.retry_stop_event = threading.Event()

        # Prime-plan-safe historical request limiter. Keep below the
        # published 10 requests/second and 500 requests/minute ceilings.
        self.history_requests_per_second = max(
            1, min(9, int(history_requests_per_second))
        )
        self.history_requests_per_minute = max(
            1, min(480, int(history_requests_per_minute))
        )
        self._history_request_times = deque()
        self._history_rate_lock = threading.Lock()
        self.use_historical_cache = bool(use_historical_cache)
        # Memory-only by default: do not persist historical/live candles.
        self.persist_completed_candles = bool(persist_completed_candles)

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

    def _wait_for_history_request_slot(self):
        """Apply shared per-second and per-minute limits to history calls."""
        while not self.retry_stop_event.is_set():
            with self._history_rate_lock:
                now = time.monotonic()

                while (
                    self._history_request_times
                    and now - self._history_request_times[0] >= 60.0
                ):
                    self._history_request_times.popleft()

                second_count = sum(
                    1 for stamp in self._history_request_times
                    if now - stamp < 1.0
                )
                minute_count = len(self._history_request_times)

                if (
                    second_count < self.history_requests_per_second
                    and minute_count < self.history_requests_per_minute
                ):
                    self._history_request_times.append(now)
                    return

                wait_seconds = 0.1
                if second_count >= self.history_requests_per_second:
                    oldest_second = next(
                        stamp for stamp in self._history_request_times
                        if now - stamp < 1.0
                    )
                    wait_seconds = max(wait_seconds, 1.01 - (now - oldest_second))
                if minute_count >= self.history_requests_per_minute:
                    wait_seconds = max(
                        wait_seconds,
                        60.01 - (now - self._history_request_times[0]),
                    )

            time.sleep(max(0.05, wait_seconds))

        raise RuntimeError("Manager stopped before historical request could start.")

    def _load_cached_history(self, symbol: str) -> pd.DataFrame:
        """Load today's persisted candles when the cache is current."""
        if not self.use_historical_cache:
            return pd.DataFrame(columns=self.REQUIRED_COLUMNS)

        path = self._parquet_path(symbol)
        if not path.exists():
            return pd.DataFrame(columns=self.REQUIRED_COLUMNS)

        try:
            cached = pd.read_parquet(path)
            if cached is None or cached.empty:
                return pd.DataFrame(columns=self.REQUIRED_COLUMNS)

            missing = [c for c in self.REQUIRED_COLUMNS if c not in cached.columns]
            if missing:
                print(f"Ignoring incomplete cache for {symbol}: missing {missing}")
                return pd.DataFrame(columns=self.REQUIRED_COLUMNS)

            cached = self._normalize_timestamps(cached)
            cached["symbol"] = symbol
            cached = cached.dropna(subset=["timestamp"]).sort_values("timestamp")

            # Cache is reused only if it contains a candle from today.
            # Otherwise request fresh history so yesterday's cache cannot
            # become the baseline for a new trading session.
            if cached.empty or cached["timestamp"].max().date() != self._now().date():
                return pd.DataFrame(columns=self.REQUIRED_COLUMNS)

            print(f"{symbol}: loaded {len(cached)} candles from today's local cache.")
            return cached.reset_index(drop=True)

        except Exception as error:
            print(f"Could not read historical cache for {symbol}: {error!r}")
            return pd.DataFrame(columns=self.REQUIRED_COLUMNS)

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

        cached_df = self._load_cached_history(symbol)
        if not cached_df.empty:
            return cached_df

        self._wait_for_history_request_slot()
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

        # FYERS timestamps are candle START times. Keep 09:15 through
        # 15:25 for a 5-minute chart; exclude 15:30-start candles.
        local_time = df["timestamp"].dt.strftime("%H:%M")
        df = df.loc[
            (local_time >= "09:15") & (local_time < "15:30")
        ].copy()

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
            raise RuntimeError(
                f"No historical candles returned for {symbol}; "
                "symbol remains pending."
            )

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

        if not self.persist_completed_candles:
            return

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
                    self.historical_symbols.append(symbol)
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
                    if symbol in self.historical_symbols:
                        self.historical_symbols.remove(symbol)
                    if symbol in self.pending_historical_symbols:
                        self.pending_historical_symbols.remove(symbol)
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
    # DEFERRED HISTORICAL INITIALIZATION
    # =========================================================

    @staticmethod
    def _is_rate_limit_error(error):
        message = str(error).lower()
        return "-360" in message or "api request limit" in message or "rate limit" in message

    def _notify_symbol_initialized(self, symbol):
        if self.historical_symbol_callback is None:
            return

        try:
            self.historical_symbol_callback(
                symbol,
                self.get_history(symbol),
            )
        except Exception as callback_error:
            print(
                f"Historical symbol callback failed for {symbol}: "
                f"{callback_error!r}"
            )

    def _retry_pending_worker(self):
        """Retry all pending symbols using the shared Prime-safe limiter."""
        print(
            f"Deferred historical initialization enabled. "
            f"Retry scan interval: {self.retry_interval_seconds} seconds."
        )

        while self.running and not self.retry_stop_event.wait(
            self.retry_interval_seconds
        ):
            if not self.pending_historical_symbols:
                return

            # Work through a snapshot so symbols added during this pass are
            # handled on the next pass. A rate-limit error ends this pass.
            pending_batch = list(self.pending_historical_symbols)
            print(
                f"Retrying pending historical data for "
                f"{len(pending_batch)} symbols..."
            )

            for symbol in pending_batch:
                if not self.running or self.retry_stop_event.is_set():
                    return
                if symbol not in self.pending_historical_symbols:
                    continue

                print(f"Retrying historical data: {symbol}")
                try:
                    historical_df = self._fetch_historical_data(symbol)
                    snapshot_time = self._now()
                    self._initialize_symbol(
                        symbol=symbol,
                        historical_df=historical_df,
                        snapshot_time=snapshot_time,
                    )
                    self.pending_historical_symbols.remove(symbol)

                    with self.lock:
                        selected_quotes = [
                            quote for quote in self.quote_buffer
                            if quote.get("symbol") == symbol
                        ]
                        self.quote_buffer = [
                            quote for quote in self.quote_buffer
                            if quote.get("symbol") != symbol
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

                    print(
                        f"{symbol}: historical data initialized "
                        f"({len(self.history[symbol])} completed candles)."
                    )
                    self._notify_symbol_initialized(symbol)

                except Exception as error:
                    print(
                        f"Deferred historical retry failed for {symbol}: "
                        f"{error!r}"
                    )
                    if self._is_rate_limit_error(error):
                        print(
                            "FYERS rate limit encountered during retry; "
                            "pausing the remaining queue until the next retry cycle."
                        )
                        break

    def _start_retry_worker(self):
        if not self.pending_historical_symbols:
            return

        if self.retry_thread is not None and self.retry_thread.is_alive():
            return

        self.retry_stop_event.clear()
        self.retry_thread = threading.Thread(
            target=self._retry_pending_worker,
            name="HistoricalRetryWorker",
            daemon=True,
        )
        self.retry_thread.start()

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

        self.retry_stop_event.clear()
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

            print(
                "Historical API limiter: "
                f"{self.history_requests_per_second} req/sec, "
                f"{self.history_requests_per_minute} req/min."
            )
            print(
                "Historical cache: "
                f"{'ENABLED' if self.use_historical_cache else 'DISABLED'}."
            )

            for index, symbol in enumerate(self.historical_symbols):

                if not self.running:
                    break

                print(
                    f"\\nDownloading historical data "
                    f"[{index + 1}/{len(self.historical_symbols)}]: {symbol}"
                )

                try:
                    historical_df = self._fetch_historical_data(symbol)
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

                except Exception as error:
                    print(
                        f"Historical initialization deferred for "
                        f"{symbol}: {error!r}"
                    )

                    # Stop the startup download pass as soon as FYERS
                    # reports a rate limit. Remaining symbols are queued.
                    if self._is_rate_limit_error(error):
                        remaining = self.historical_symbols[index:]
                        self.pending_historical_symbols.extend(
                            item for item in remaining
                            if item not in self.initialized_symbols
                            and item not in self.pending_historical_symbols
                        )
                        print(
                            "FYERS rate limit detected. "
                            f"Deferred {len(self.pending_historical_symbols)} "
                            "symbols for slow retry."
                        )
                        break

                    # Isolate other symbol-specific failures.
                    if symbol not in self.pending_historical_symbols:
                        self.pending_historical_symbols.append(symbol)

            # -------------------------------------------------
            # 5. Replay buffered quotes.
            # -------------------------------------------------

            print("\nReplaying buffered live quotes...")

            with self.lock:

                buffered_quotes = [
                    quote for quote in self.quote_buffer
                    if quote.get("symbol") in self.initialized_symbols
                ]

                # Keep quotes for deferred symbols so they can be replayed
                # after their historical candles have been initialized.
                self.quote_buffer = [
                    quote for quote in self.quote_buffer
                    if quote.get("symbol") not in self.initialized_symbols
                ]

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

            self._start_retry_worker()

            print(
                "\nHistorical + Live Manager is running."
            )

            print(
                "Completed-candle Parquet persistence: "
                f"{'ENABLED' if self.persist_completed_candles else 'DISABLED'}."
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
        self.retry_stop_event.set()

        if (
            self.retry_thread is not None
            and self.retry_thread.is_alive()
            and threading.current_thread() is not self.retry_thread
        ):
            self.retry_thread.join(timeout=2)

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
