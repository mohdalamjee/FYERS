
from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd


class FyersExpiredOptionsError(Exception):
    """Raised when an FYERS expired-options API request fails."""


class FyersExpiredOptionsData:
    """
    Retrieve expired F&O expiry dates, option contracts and historical data
    using the FYERS API.

    Uses the existing FYERS authentication infrastructure.

    Historical data is stored in Parquet format.
    """

    UNDERLYINGS = {
        "NIFTY": "NSE:NIFTY50-INDEX",
        "BANKNIFTY": "NSE:NIFTYBANK-INDEX",
    }

    IST = ZoneInfo("Asia/Kolkata")

    EXPIRY_REQUEST_DAYS = 366
    INTRADAY_REQUEST_DAYS = 100
    DAILY_REQUEST_DAYS = 366
    SECONDS_REQUEST_DAYS = 30

    SUPPORTED_RESOLUTIONS = {
        "5S",
        "1",
        "2",
        "3",
        "5",
        "10",
        "15",
        "20",
        "30",
        "45",
        "60",
        "120",
        "180",
        "240",
        "1D",
        "1W",
    }

    CORE_COLUMNS = [
        "timestamp",
        "symbol",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]

    OPTIONAL_COLUMNS = [
        "open_interest",
        "implied_volatility",
        "delta",
        "gamma",
        "theta",
        "vega",
    ]

    def __init__(
        self,
        client=None,
        data_dir=None,
        token_manager=None,
        debug=True,
    ):
        self.debug = debug
        self.token_manager = token_manager

        # Authenticate and create the FYERS client when one is not supplied.
        if client is None:
            if self.token_manager is None:
                from BROKER.FYERS.token_manager import FyersTokenManager

                self.token_manager = FyersTokenManager()

            print("\nChecking FYERS authentication...")

            self.token_manager.ensure_valid_token()

            client = self.token_manager.config.create_client()

        self.client = client

        # Check required FYERS SDK methods.
        required_methods = [
            "expiry_dates",
            "history_underlying_symbols",
            "fno_historical_data",
        ]

        missing_methods = [
            method
            for method in required_methods
            if not callable(getattr(self.client, method, None))
        ]

        if missing_methods:
            raise FyersExpiredOptionsError(
                "Installed FYERS SDK does not support the required "
                f"expired F&O methods: {missing_methods}. "
                "Upgrade fyers-apiv3 to version 3.3.0 or later."
            )

        if data_dir is None:
            project_root = Path(__file__).resolve().parents[2]

            data_dir = (
                project_root
                / "DATABASE"
                / "historical_data"
                / "expired_options"
            )

        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)

    # ---------------------------------------------------------
    # DATE HELPERS
    # ---------------------------------------------------------

    @staticmethod
    def _to_date(value) -> date:
        """Convert string, date or datetime into a Python date."""

        if isinstance(value, datetime):
            return value.date()

        if isinstance(value, date):
            return value

        if isinstance(value, str):
            return datetime.strptime(value[:10], "%Y-%m-%d").date()

        raise ValueError(
            f"Unsupported date value: {value!r}"
        )

    @staticmethod
    def _format_date(value: date) -> str:
        return value.strftime("%Y-%m-%d")

    def _today_ist(self) -> date:
        return datetime.now(self.IST).date()

    def _date_chunks(
        self,
        start_date,
        end_date,
        chunk_days,
    ) -> list[tuple[date, date]]:
        """
        Split a date range into inclusive, non-overlapping chunks.

        Example:
            2024-01-01 to 2024-12-31
            produces one 366-day chunk.
        """

        start = self._to_date(start_date)
        end = self._to_date(end_date)

        if start > end:
            raise ValueError(
                "start_date cannot be after end_date."
            )

        if chunk_days <= 0:
            raise ValueError(
                "chunk_days must be greater than zero."
            )

        chunks = []
        current_start = start

        while current_start <= end:
            current_end = min(
                current_start + timedelta(days=chunk_days - 1),
                end,
            )

            chunks.append((current_start, current_end))

            current_start = current_end + timedelta(days=1)

        return chunks

    def _get_history_chunk_size(self, resolution: str) -> int:
        """Return the maximum date range for a historical request."""

        resolution = str(resolution).upper()

        if resolution == "5S":
            return self.SECONDS_REQUEST_DAYS

        if resolution in {"1D", "1W"}:
            return self.DAILY_REQUEST_DAYS

        return self.INTRADAY_REQUEST_DAYS

    # ---------------------------------------------------------
    # VALIDATION
    # ---------------------------------------------------------

    def _validate_underlying(self, underlying: str) -> str:
        """Return the FYERS index symbol for NIFTY or BANKNIFTY."""

        if not isinstance(underlying, str):
            raise ValueError(
                "Underlying must be NIFTY or BANKNIFTY."
            )

        underlying = underlying.upper().strip()

        if underlying not in self.UNDERLYINGS:
            raise ValueError(
                f"Unsupported underlying: {underlying}. "
                f"Supported: {list(self.UNDERLYINGS)}"
            )

        return self.UNDERLYINGS[underlying]

    def _validate_resolution(self, resolution: str) -> str:
        resolution = str(resolution).upper().strip()

        if resolution not in self.SUPPORTED_RESOLUTIONS:
            raise ValueError(
                f"Unsupported resolution: {resolution}. "
                f"Supported: {sorted(self.SUPPORTED_RESOLUTIONS)}"
            )

        return resolution

    def _validate_response(self, response: Any):
        """Validate a response returned by the FYERS API."""

        if not isinstance(response, dict):
            raise FyersExpiredOptionsError(
                f"Unexpected FYERS response: {response!r}"
            )

        status = response.get("s")

        if status == "error":
            code = response.get("code")
            message = response.get("message")
            data = response.get("data")

            raise FyersExpiredOptionsError(
                f"FYERS API error | Code: {code} | "
                f"Message: {message} | Data: {data}"
            )

        if status == "no_data":
            return response

        if status != "ok":
            raise FyersExpiredOptionsError(
                f"Unexpected FYERS response status: {response!r}"
            )

        return response

    # ---------------------------------------------------------
    # EXPIRY DATES
    # ---------------------------------------------------------

    def get_expiry_dates(
        self,
        underlying: str,
        start_date,
        end_date,
    ) -> list[str]:
        """
        Fetch expired F&O expiry dates.

        FYERS does not accept the current date or future dates
        as range_to. Therefore, the requested end date is capped
        at yesterday in Asia/Kolkata.

        Returns unique, sorted option expiry dates.
        """

        symbol = self._validate_underlying(underlying)

        start = self._to_date(start_date)
        requested_end = self._to_date(end_date)

        latest_allowed_date = (
            self._today_ist() - timedelta(days=1)
        )

        end = min(requested_end, latest_allowed_date)

        if start > end:
            raise ValueError(
                "The requested date range contains no eligible "
                "historical dates. FYERS does not accept today "
                "or future dates for expiry-date requests."
            )

        chunks = self._date_chunks(
            start,
            end,
            self.EXPIRY_REQUEST_DAYS,
        )

        print(f"\nFetching expiry dates for {underlying.upper()}")
        print(f"Total chunks: {len(chunks)}")

        all_expiry_dates = []

        for index, (chunk_start, chunk_end) in enumerate(
            chunks,
            start=1,
        ):
            request_data = {
                "symbol": symbol,
                "range_from": self._format_date(chunk_start),
                "range_to": self._format_date(chunk_end),
                "date_format": "1",
            }

            print(f"\nExpiry request: {index}")
            if self.debug:
                print(request_data)

            response = self.client.expiry_dates(request_data)

            if self.debug:
                print("\nRAW FYERS EXPIRY DATE RESPONSE")
                print("=" * 65)
                print(response)
                print("=" * 65)

            response = self._validate_response(response)

            if response.get("s") == "no_data":
                continue

            data = response.get("data", {})
            expiry_data = data.get("expiry_dates", {})

            option_dates = expiry_data.get("options", [])

            all_expiry_dates.extend(option_dates)

        # Remove duplicates and sort chronologically.
        unique_expiry_dates = sorted(
            {
                self._format_date(self._to_date(item))
                for item in all_expiry_dates
            }
        )

        print(
            f"\nTotal unique option expiry dates: "
            f"{len(unique_expiry_dates)}"
        )

        return unique_expiry_dates

    # ---------------------------------------------------------
    # EXPIRED OPTION CONTRACTS
    # ---------------------------------------------------------

    def get_expired_option_contracts(
        self,
        underlying: str,
        expiry_date,
    ) -> list[str]:
        """
        Retrieve all expired option contracts for an underlying
        and expiry date.

        Returns unique, sorted option contract symbols.
        """

        symbol = self._validate_underlying(underlying)
        expiry = self._format_date(
            self._to_date(expiry_date)
        )

        request_data = {
            "symbol": symbol,
            "expiry_date": expiry,
        }

        print("\nExpired contract request:")
        if self.debug:
            print(request_data)

        response = self.client.history_underlying_symbols(
            request_data
        )

        if self.debug:
            print("\nRAW FYERS EXPIRED CONTRACT RESPONSE")
            print("=" * 65)
            print(response)
            print("=" * 65)

        response = self._validate_response(response)

        if response.get("s") == "no_data":
            return []

        contracts_data = (
            response.get("data", {})
            .get("contracts", {})
        )

        option_contracts = contracts_data.get("options", [])

        unique_contracts = sorted(
            set(option_contracts)
        )

        print(
            f"Total unique option contracts: "
            f"{len(unique_contracts)}"
        )

        return unique_contracts

    def _validate_history_frame(
        self,
        df: pd.DataFrame,
        symbol: str,
        start_date,
        end_date,
    ) -> pd.DataFrame:
        """Validate a candle frame before it is accepted or persisted.

        Timestamps are interpreted as exchange candle timestamps and must be
        timezone-aware in IST. Optional Greeks may be NaN; core OHLCV values
        may not be missing or non-finite. Duplicate timestamp/symbol rows are
        rejected rather than silently discarded.
        """
        if not isinstance(df, pd.DataFrame):
            raise FyersExpiredOptionsError(
                "Historical data must be returned as a pandas DataFrame."
            )

        if df.empty:
            return df.copy()

        required = list(self.CORE_COLUMNS)
        missing = [column for column in required if column not in df.columns]
        if missing:
            raise FyersExpiredOptionsError(
                f"Historical data is missing required columns: {missing}"
            )

        result = df.copy()
        timestamps = pd.to_datetime(result["timestamp"], errors="coerce")
        if timestamps.isna().any():
            raise FyersExpiredOptionsError("Historical data contains invalid timestamps.")
        if timestamps.dt.tz is None:
            raise FyersExpiredOptionsError(
                "Historical timestamps must be timezone-aware; expected Asia/Kolkata."
            )
        timestamps = timestamps.dt.tz_convert(self.IST)
        result["timestamp"] = timestamps

        if result["symbol"].isna().any() or not result["symbol"].eq(symbol).all():
            raise FyersExpiredOptionsError(
                f"Historical data contains a symbol other than {symbol}."
            )

        start = self._to_date(start_date)
        end = self._to_date(end_date)
        local_dates = result["timestamp"].dt.date
        outside = (local_dates < start) | (local_dates > end)
        if outside.any():
            bad = result.loc[outside, "timestamp"].iloc[0]
            raise FyersExpiredOptionsError(
                f"Historical candle {bad} is outside requested range {start} to {end}."
            )

        numeric = ["open", "high", "low", "close", "volume"]
        for column in numeric:
            result[column] = pd.to_numeric(result[column], errors="coerce")
            values = result[column]
            if values.isna().any() or not values.map(lambda value: pd.notna(value) and abs(value) != float("inf")).all():
                raise FyersExpiredOptionsError(
                    f"Historical data contains missing or non-finite {column} values."
                )

        invalid_ohlc = (
            (result["high"] < result[["open", "close", "low"]].max(axis=1))
            | (result["low"] > result[["open", "close", "high"]].min(axis=1))
            | (result["high"] < result["low"])
        )
        if invalid_ohlc.any():
            raise FyersExpiredOptionsError("Historical data contains inconsistent OHLC values.")
        if (result["volume"] < 0).any():
            raise FyersExpiredOptionsError("Historical data contains negative volume.")

        if "open_interest" in result.columns:
            result["open_interest"] = pd.to_numeric(result["open_interest"], errors="coerce")
            if (result["open_interest"].dropna() < 0).any():
                raise FyersExpiredOptionsError("Historical data contains negative open interest.")

        duplicate_mask = result.duplicated(subset=["timestamp", "symbol"], keep=False)
        if duplicate_mask.any():
            raise FyersExpiredOptionsError(
                "Historical data contains duplicate timestamp/symbol candles."
            )

        return result.sort_values("timestamp").reset_index(drop=True)

    # ---------------------------------------------------------
    # HISTORICAL DATA PARSING
    # ---------------------------------------------------------

    def _parse_history_response(
        self,
        response: dict,
        symbol: str,
    ) -> pd.DataFrame:
        """Convert the FYERS expired historical response to a DataFrame."""

        response = self._validate_response(response)

        if response.get("s") == "no_data":
            return pd.DataFrame(columns=self.CORE_COLUMNS)

        data = response.get("data", response)

        columns = data.get("columns", [])
        candles = data.get("candles", [])

        if not candles:
            return pd.DataFrame(columns=self.CORE_COLUMNS)

        if not columns:
            raise FyersExpiredOptionsError(
                "FYERS returned candles without column definitions."
            )

        df = pd.DataFrame(
            candles,
            columns=columns,
        )

        # Normalize FYERS column names.
        rename_map = {
            "time": "timestamp",
            "datetime": "timestamp",
            "oi": "open_interest",
            "iv": "implied_volatility",
        }

        df.rename(
            columns=rename_map,
            inplace=True,
        )

        required_columns = [
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
        ]

        missing_columns = [
            column
            for column in required_columns
            if column not in df.columns
        ]

        if missing_columns:
            raise FyersExpiredOptionsError(
                "Historical response is missing required columns: "
                f"{missing_columns}"
            )

        # Convert epoch timestamps into IST.
        df["timestamp"] = pd.to_datetime(
            pd.to_numeric(df["timestamp"]),
            unit="s",
            utc=True,
        ).dt.tz_convert(self.IST)

        df["symbol"] = symbol

        # Ensure optional fields are always available.
        for column in self.OPTIONAL_COLUMNS:
            if column not in df.columns:
                df[column] = float("nan")

        # Convert numeric data.
        numeric_columns = [
            "open",
            "high",
            "low",
            "close",
            "volume",
            *self.OPTIONAL_COLUMNS,
        ]

        for column in numeric_columns:
            df[column] = pd.to_numeric(
                df[column],
                errors="coerce",
            )

        final_columns = (
            self.CORE_COLUMNS + self.OPTIONAL_COLUMNS
        )

        df = df[final_columns]

        # Preserve duplicates here so validation can detect bad API data.
        return df.sort_values("timestamp").reset_index(drop=True)

    # ---------------------------------------------------------
    # PARQUET STORAGE
    # ---------------------------------------------------------

    @staticmethod
    def _safe_symbol(symbol: str) -> str:
        return (
            symbol.replace(":", "_")
            .replace("/", "_")
            .replace("\\", "_")
        )

    def _get_history_path(
        self,
        symbol: str,
        resolution: str,
    ) -> Path:
        safe_symbol = self._safe_symbol(symbol)

        return (
            self.data_dir
            / safe_symbol
            / resolution
            / "history.parquet"
        )

    
    def _save_history(
        self,
        df: pd.DataFrame,
        symbol: str,
        resolution: str,
    ) -> Path | None:
        """Append historical records to the Parquet file."""

        if df.empty:
            return None

        file_path = self._get_history_path(
            symbol,
            resolution,
        )

        file_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        def normalize_timestamps(data: pd.DataFrame) -> pd.DataFrame:
            data = data.copy()

            timestamps = data["timestamp"]

            def to_ist(value):
                timestamp = pd.Timestamp(value)

                if timestamp.tzinfo is None:
                    return timestamp.tz_localize(self.IST)

                return timestamp.tz_convert(self.IST)

            data["timestamp"] = pd.to_datetime(
                timestamps.map(to_ist)
            )

            return data

        # Normalize incoming records.
        df = normalize_timestamps(df)

        if file_path.exists():
            existing_df = pd.read_parquet(file_path)

            # Normalize existing records before combining.
            existing_df = normalize_timestamps(existing_df)

            combined_df = pd.concat(
                [existing_df, df],
                ignore_index=True,
            )
        else:
            combined_df = df.copy()

        combined_df = (
            combined_df.sort_values("timestamp")
            .drop_duplicates(
                subset=["timestamp", "symbol"],
                keep="last",
            )
            .reset_index(drop=True)
        )

        combined_df.to_parquet(
            file_path,
            index=False,
        )

        print(f"Saved Parquet: {file_path}")

        return file_path


    def load_saved_history(
        self,
        symbol: str,
        resolution: str,
    ) -> pd.DataFrame:
        """Load previously saved expired-option history."""

        resolution = self._validate_resolution(resolution)

        file_path = self._get_history_path(
            symbol,
            resolution,
        )

        if not file_path.exists():
            return pd.DataFrame(
                columns=self.CORE_COLUMNS + self.OPTIONAL_COLUMNS
            )

        df = pd.read_parquet(file_path)

        if not df.empty:
            df["timestamp"] = pd.to_datetime(
                df["timestamp"]
            )

            df = (
                df.sort_values("timestamp")
                .drop_duplicates(
                    subset=["timestamp", "symbol"],
                    keep="last",
                )
                .reset_index(drop=True)
            )

        return df

    # ---------------------------------------------------------
    # EXPIRED OPTION HISTORICAL DATA
    # ---------------------------------------------------------

    def get_expired_option_history(
        self,
        symbol: str | None = None,
        resolution: str | None = None,
        start_date: str | date | datetime | None = None,
        end_date: str | date | datetime | None = None,
        *,
        contract_symbol: str | None = None,
        include_oi: bool = False,
        include_greeks: bool = False,
        save: bool = True,
    ) -> pd.DataFrame:
        """
        Download historical candles for an expired option contract.

        Supports both:
            symbol="NSE:NIFTY25MAR23000CE"

        and:
            contract_symbol="NSE:NIFTY25MAR23000CE"

        Optional fields:
            open_interest
            implied_volatility
            delta
            gamma
            theta
            vega
        """

        # Backward compatibility with contract_symbol.
        if symbol is None:
            symbol = contract_symbol

        elif (
            contract_symbol is not None
            and symbol != contract_symbol
        ):
            raise ValueError(
                "symbol and contract_symbol contain different values."
            )

        if not symbol:
            raise ValueError(
                "An option contract symbol is required."
            )

        if resolution is None:
            raise ValueError(
                "resolution is required."
            )

        if start_date is None or end_date is None:
            raise ValueError(
                "start_date and end_date are required."
            )

        resolution = self._validate_resolution(resolution)

        start = self._to_date(start_date)
        end = self._to_date(end_date)

        if start > end:
            raise ValueError(
                "start_date cannot be after end_date."
            )

        chunks = self._date_chunks(
            start,
            end,
            self._get_history_chunk_size(resolution),
        )

        print("\nStarting expired option historical download")
        print(f"Contract: {symbol}")
        print(f"Resolution: {resolution}")
        print(f"Date range: {start} to {end}")
        print(f"Total chunks: {len(chunks)}")

        all_data = []

        for index, (chunk_start, chunk_end) in enumerate(
            chunks,
            start=1,
        ):
            request_data = {
                "symbol": symbol,
                "resolution": resolution,
                "date_format": "1",
                "range_from": self._format_date(chunk_start),
                "range_to": self._format_date(chunk_end),
                "include_oi": "1" if include_oi else "0",
                "include_greeks": "1" if include_greeks else "0",
            }

            print("\n" + "=" * 65)
            print(
                f"HISTORICAL REQUEST {index}/{len(chunks)}"
            )
            print("=" * 65)

            if self.debug:
                print(request_data)

            response = self.client.fno_historical_data(
                request_data
            )

            if self.debug:
                print("\nRAW FYERS HISTORICAL RESPONSE")
                print("=" * 65)
                print(response)
                print("=" * 65)

            response = self._validate_response(response)

            if response.get("s") == "no_data":
                continue

            chunk_df = self._parse_history_response(
                response,
                symbol,
            )

            if not chunk_df.empty:
                chunk_df = self._validate_history_frame(
                    chunk_df, symbol, chunk_start, chunk_end
                )
                all_data.append(chunk_df)

        if not all_data:
            result = pd.DataFrame(
                columns=self.CORE_COLUMNS + self.OPTIONAL_COLUMNS
            )

            print("\nNo historical data returned by FYERS.")

            return result

        result = pd.concat(
            all_data,
            ignore_index=True,
        )

        result = self._validate_history_frame(
            result, symbol, start, end
        )

        if save:
            self._save_history(
                result,
                symbol,
                resolution,
            )

        print("\nHistorical download completed.")
        print(f"Total candles: {len(result)}")

        if not result.empty:
            print(
                f"First candle: {result['timestamp'].min()}"
            )
            print(
                f"Last candle : {result['timestamp'].max()}"
            )

        return result
