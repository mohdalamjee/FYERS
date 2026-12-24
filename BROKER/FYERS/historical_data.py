"""
FYERS historical OHLCV downloader.

Import from the project root:
    from BROKER.FYERS.historical_data import FyersHistoricalData

    downloader = FyersHistoricalData()
    df = downloader.get_history(
        "NSE:SBIN-EQ", "5", "2026-01-01", "2026-03-31",
        save=False,
    )

Fresh downloads never read an existing Parquet file.
When save=True, the downloaded result replaces the matching Parquet file.
Parquet files are saved under DATABASE/historical_data/.
"""
from datetime import date, datetime, timedelta
from pathlib import Path
import re

import pandas as pd

from BROKER.FYERS.config import get_fyers_client


INTRADAY_RESOLUTIONS = {
    "1", "2", "3", "5", "10", "15", "20",
    "30", "45", "60", "120", "180", "240",
}
LONG_TERM_RESOLUTIONS = {"D", "1D", "1W", "1M"}
TIMEZONE = "Asia/Kolkata"

# Candle timestamps represent candle START time.
DEFAULT_MARKET_OPEN = "09:15"
DEFAULT_MARKET_CLOSE = "15:30"


def _convert_date(value, name):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(f"{name} must use YYYY-MM-DD format.") from exc
    raise TypeError(f"{name} must be date, datetime or YYYY-MM-DD string.")


class FyersHistoricalData:
    """Download, normalize and optionally store FYERS historical candles."""

    def __init__(self, client=None, data_dir=None):
        self.client = client if client is not None else get_fyers_client()
        project_root = Path(__file__).resolve().parents[2]
        self.data_dir = (
            Path(data_dir) if data_dir is not None
            else project_root / "DATABASE" / "historical_data"
        )
        self.data_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _request_window_days(resolution):
        if resolution in INTRADAY_RESOLUTIONS:
            return 100
        if resolution in LONG_TERM_RESOLUTIONS:
            return 366
        if resolution in {"5S", "10S", "15S", "30S", "45S"}:
            raise NotImplementedError(
                "Seconds history is not included in this first version; "
                "FYERS has a separate 30-trading-day seconds-data limit."
            )
        raise ValueError(
            f"Unsupported resolution {resolution!r}. Use minute resolutions "
            f"{sorted(INTRADAY_RESOLUTIONS)} or "
            f"{sorted(LONG_TERM_RESOLUTIONS)}."
        )

    @staticmethod
    def _empty_frame(include_oi=False):
        columns = [
            "timestamp", "symbol", "open", "high",
            "low", "close", "volume",
        ]
        if include_oi:
            columns.append("oi")
        return pd.DataFrame(columns=columns)

    @staticmethod
    def _normalize_response(response, symbol):
        if not isinstance(response, dict):
            raise RuntimeError(f"Unexpected FYERS response: {response!r}")

        status = response.get("s")
        if status == "no_data":
            return FyersHistoricalData._empty_frame()

        if status != "ok":
            raise RuntimeError(
                f"FYERS history failed for {symbol}. "
                f"Code={response.get('code')}; "
                f"message={response.get('message')}"
            )

        candles = response.get("candles") or []
        if not candles:
            return FyersHistoricalData._empty_frame()

        lengths = {len(row) for row in candles}
        if len(lengths) != 1 or not lengths.issubset({6, 7}):
            raise ValueError(
                f"Unexpected candle format; row lengths: {sorted(lengths)}"
            )

        columns = ["epoch", "open", "high", "low", "close", "volume"]
        if 7 in lengths:
            columns.append("oi")

        df = pd.DataFrame(candles, columns=columns)
        df["timestamp"] = (
            pd.to_datetime(df.pop("epoch"), unit="s", utc=True)
            .dt.tz_convert(TIMEZONE)
        )
        df.insert(1, "symbol", symbol)

        for column in columns[1:]:
            df[column] = pd.to_numeric(df[column], errors="coerce")

        output_columns = [
            "timestamp", "symbol", "open", "high",
            "low", "close", "volume",
        ]
        if "oi" in df.columns:
            output_columns.append("oi")

        return df[output_columns]

    @staticmethod
    def _safe_name(value):
        return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value))

    @staticmethod
    def _filter_market_session(
        df,
        market_open=DEFAULT_MARKET_OPEN,
        market_close=DEFAULT_MARKET_CLOSE,
    ):
        """
        Keep intraday candle START timestamps inside the regular session.

        For a 5-minute chart this keeps 09:15 through 15:25 and excludes
        15:30-start candles. The 15:30 live tick used to finalize the
        15:25 candle is handled by the live candle manager, not this filter.
        """
        if df.empty:
            return df.copy()

        local_time = df["timestamp"].dt.strftime("%H:%M")
        mask = (local_time >= market_open) & (local_time < market_close)
        return df.loc[mask].copy()

    def _save_parquet(self, df, symbol, resolution):
        """
        Replace the saved snapshot.

        Intentionally does NOT read or merge an existing Parquet file.
        This prevents stale historical candles from being carried forward.
        """
        if df.empty:
            return None

        filename = (
            f"{self._safe_name(symbol)}_{self._safe_name(resolution)}.parquet"
        )
        path = self.data_dir / filename

        clean = (
            df.drop_duplicates(["timestamp", "symbol"], keep="last")
            .sort_values(["timestamp", "symbol"])
            .reset_index(drop=True)
        )

        try:
            clean.to_parquet(path, index=False)
        except ImportError as exc:
            raise ImportError(
                "Parquet engine is unavailable. Install it with "
                "'python -m pip install pyarrow'."
            ) from exc

        return path

    def get_history(
        self,
        symbol,
        resolution,
        start_date,
        end_date,
        *,
        include_oi=False,
        continuous=False,
        save=True,
        session_only=False,
        market_open=DEFAULT_MARKET_OPEN,
        market_close=DEFAULT_MARKET_CLOSE,
    ):
        """
        Fetch one symbol's candles directly from FYERS.

        save=False:
            Fetches fresh data and does not read or write Parquet.

        save=True:
            Fetches fresh data, then replaces the matching Parquet snapshot.
            It does not merge with old saved data.

        session_only=True:
            For intraday resolutions, keeps candle start times from
            market_open inclusive to market_close exclusive. For a 5-minute
            NSE session, this includes the 15:25 candle and excludes 15:30.
        """
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string.")

        symbol = symbol.strip()
        resolution = str(resolution).strip().upper()
        max_days = self._request_window_days(resolution)

        start = _convert_date(start_date, "start_date")
        end = _convert_date(end_date, "end_date")
        if end < start:
            raise ValueError("end_date cannot be earlier than start_date.")

        frames = []
        chunk_start = start

        while chunk_start <= end:
            chunk_end = min(
                chunk_start + timedelta(days=max_days - 1), end
            )
            request = {
                "symbol": symbol,
                "resolution": resolution,
                "date_format": "1",
                "range_from": chunk_start.isoformat(),
                "range_to": chunk_end.isoformat(),
            }

            if continuous:
                request["cont_flag"] = "1"
            if include_oi:
                request["oi_flag"] = "1"

            try:
                response = self.client.history(data=request)
            except Exception as exc:
                raise RuntimeError(
                    f"FYERS history call failed for {symbol}, "
                    f"{chunk_start} to {chunk_end}: {exc}"
                ) from exc

            part = self._normalize_response(response, symbol)
            if not part.empty:
                frames.append(part)

            chunk_start = chunk_end + timedelta(days=1)

        if frames:
            result = (
                pd.concat(frames, ignore_index=True)
                .drop_duplicates(["timestamp", "symbol"], keep="last")
                .sort_values("timestamp")
                .reset_index(drop=True)
            )
        else:
            result = self._empty_frame(include_oi=include_oi)

        if session_only and resolution in INTRADAY_RESOLUTIONS:
            if market_open >= market_close:
                raise ValueError("market_open must be earlier than market_close.")
            result = self._filter_market_session(
                result,
                market_open=market_open,
                market_close=market_close,
            ).reset_index(drop=True)

        if save and not result.empty:
            path = self._save_parquet(result, symbol, resolution)
            print(f"Replaced historical snapshot ({len(result):,} candles): {path}")

        print(
            f"Retrieved {len(result):,} candles for {symbol} "
            f"at {resolution} resolution."
        )
        return result

    def load_saved_history(self, symbol, resolution):
        """
        Explicitly load a saved Parquet snapshot.

        This method is separate from get_history(); get_history() never calls it.
        """
        filename = (
            f"{self._safe_name(symbol)}_"
            f"{self._safe_name(str(resolution).upper())}.parquet"
        )
        path = self.data_dir / filename

        if not path.exists():
            raise FileNotFoundError(f"Parquet file not found: {path}")

        return (
            pd.read_parquet(path)
            .sort_values("timestamp")
            .reset_index(drop=True)
        )
