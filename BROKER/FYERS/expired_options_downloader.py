
from __future__ import annotations

import json
import time

from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd


class ExpiredOptionsDownloaderError(Exception):
    """Raised when expired options downloading fails."""


class ExpiredOptionsDownloader:
    """
    Orchestrates bulk downloads of expired NIFTY and BANKNIFTY options.

    Uses FyersExpiredOptionsData for API access and Parquet storage.
    Downloads only 1-minute candles.
    """

    UNDERLYINGS = ("NIFTY", "BANKNIFTY")
    RESOLUTION = "1"

    def __init__(
        self,
        data_api=None,
        progress_file=None,
        request_delay_seconds=0.5,
        debug=True,
    ):
        if data_api is None:
            from BROKER.FYERS.expired_options_data import (
                FyersExpiredOptionsData,
            )

            data_api = FyersExpiredOptionsData()

        self.data_api = data_api
        self.debug = debug
        self.request_delay_seconds = max(
            0.0,
            float(request_delay_seconds),
        )

        if progress_file is None:
            progress_file = (
                self.data_api.data_dir
                / "download_progress.json"
            )

        self.progress_file = Path(progress_file)
        self.progress_file.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.progress = self._load_progress()

    # ---------------------------------------------------------
    # Date helpers
    # ---------------------------------------------------------

    @staticmethod
    def _normalize_date(value) -> date:
        if isinstance(value, datetime):
            return value.date()

        if isinstance(value, date):
            return value

        return date.fromisoformat(str(value))

    @staticmethod
    def default_date_range():
        """
        Return the most recent two-year date range,
        ending yesterday.
        """
        from zoneinfo import ZoneInfo

        end_date = datetime.now(ZoneInfo("Asia/Kolkata")).date() - timedelta(days=1)
        start_date = end_date - timedelta(days=730)

        return start_date, end_date

    # ---------------------------------------------------------
    # Progress management
    # ---------------------------------------------------------

    def _load_progress(self) -> dict:
        if not self.progress_file.exists():
            return {"downloads": {}}

        try:
            with self.progress_file.open(
                "r",
                encoding="utf-8",
            ) as file:
                data = json.load(file)

            if not isinstance(data, dict):
                raise ValueError("Invalid progress format")

            data.setdefault("downloads", {})
            return data

        except (json.JSONDecodeError, OSError, ValueError) as exc:
            raise ExpiredOptionsDownloaderError(
                f"Could not read progress file: {exc}"
            ) from exc

    def _save_progress(self):
        temporary_file = self.progress_file.with_suffix(
            ".tmp"
        )

        with temporary_file.open(
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(
                self.progress,
                file,
                indent=4,
            )

        temporary_file.replace(self.progress_file)

    def _progress_key(
        self,
        symbol,
        start_date,
        end_date,
        include_oi,
        include_greeks,
    ):
        return "|".join(
            [
                symbol,
                self.RESOLUTION,
                start_date.isoformat(),
                end_date.isoformat(),
                str(bool(include_oi)),
                str(bool(include_greeks)),
            ]
        )

    def get_progress(self) -> dict:
        """Return a copy of the current download progress."""
        return {
            key: value.copy()
            for key, value in self.progress[
                "downloads"
            ].items()
        }

    def _persist_and_verify_chunk(
        self, df: pd.DataFrame, symbol: str, chunk_start: date, chunk_end: date
    ) -> int:
        """Validate, persist and read back a chunk before completing it."""
        if df is None or not isinstance(df, pd.DataFrame):
            raise ExpiredOptionsDownloaderError(
                "FYERS history method did not return a pandas DataFrame."
            )
        if df.empty:
            return 0

        validator = getattr(self.data_api, "_validate_history_frame", None)
        if not callable(validator):
            raise ExpiredOptionsDownloaderError(
                "Data API does not expose _validate_history_frame; refusing to save unvalidated data."
            )
        validated = validator(df, symbol, chunk_start, chunk_end)
        if validated.empty:
            return 0

        save_method = getattr(self.data_api, "_save_history", None)
        load_method = getattr(self.data_api, "load_saved_history", None)
        if not callable(save_method) or not callable(load_method):
            raise ExpiredOptionsDownloaderError(
                "Data API must provide _save_history and load_saved_history for verified persistence."
            )

        file_path = save_method(validated, symbol, self.RESOLUTION)
        if file_path is None or not Path(file_path).is_file():
            raise ExpiredOptionsDownloaderError(
                "Parquet file was not created; chunk cannot be marked completed."
            )

        saved = load_method(symbol, self.RESOLUTION)
        if not isinstance(saved, pd.DataFrame) or saved.empty:
            raise ExpiredOptionsDownloaderError(
                "Parquet read-back returned no data after saving the chunk."
            )

        required = ["timestamp", "symbol", "open", "high", "low", "close", "volume"]
        missing = [column for column in required if column not in saved.columns]
        if missing:
            raise ExpiredOptionsDownloaderError(
                f"Saved Parquet data is missing required columns: {missing}"
            )

        saved_timestamps = pd.to_datetime(saved["timestamp"], errors="coerce")
        expected_timestamps = pd.to_datetime(validated["timestamp"], errors="coerce")
        if saved_timestamps.isna().any() or expected_timestamps.isna().any():
            raise ExpiredOptionsDownloaderError(
                "Saved or downloaded data contains invalid timestamps."
            )
        if saved_timestamps.dt.tz is None or expected_timestamps.dt.tz is None:
            raise ExpiredOptionsDownloaderError(
                "Saved and downloaded timestamps must be timezone-aware."
            )

        saved_keys = set(zip(
            saved["symbol"].astype(str),
            saved_timestamps.dt.tz_convert("Asia/Kolkata").astype(str),
        ))
        expected_keys = set(zip(
            validated["symbol"].astype(str),
            expected_timestamps.dt.tz_convert("Asia/Kolkata").astype(str),
        ))
        if not expected_keys.issubset(saved_keys):
            raise ExpiredOptionsDownloaderError(
                "Parquet read-back does not contain every downloaded candle."
            )

        # Confirm core values also survived the Parquet round trip.
        saved_index = saved.assign(
            _timestamp=saved_timestamps.dt.tz_convert("Asia/Kolkata").astype(str)
        ).set_index(["symbol", "_timestamp"])
        expected_index = validated.assign(
            _timestamp=expected_timestamps.dt.tz_convert("Asia/Kolkata").astype(str)
        ).set_index(["symbol", "_timestamp"])
        for column in ("open", "high", "low", "close", "volume"):
            actual = saved_index.loc[expected_index.index, column].astype(float).to_numpy()
            wanted = expected_index[column].astype(float).to_numpy()
            if not (actual == wanted).all():
                raise ExpiredOptionsDownloaderError(
                    f"Parquet verification failed for column {column}."
                )

        return len(validated)

    # ---------------------------------------------------------
    # Individual contract download
    # ---------------------------------------------------------

    
    def download_contract(
            self,
            symbol: str,
            start_date,
            end_date,
            *,
            include_oi=True,
            include_greeks=True,
            retry_no_data=False,
            force=False,
        ) -> dict:
            start = self._normalize_date(start_date)
            end = self._normalize_date(end_date)

            if start > end:
                raise ValueError(
                    "start_date cannot be after end_date"
                )

            key = self._progress_key(
                symbol,
                start,
                end,
                include_oi,
                include_greeks,
            )

            record = self.progress["downloads"].get(key, {})

            if not force:
                if record.get("status") == "completed":
                    return {
                        "symbol": symbol,
                        "status": "skipped",
                        "reason": "Already downloaded",
                    }

                if (
                    record.get("status") == "no_data"
                    and not retry_no_data
                ):
                    return {
                        "symbol": symbol,
                        "status": "skipped",
                        "reason": "Previously returned no data",
                    }

            # Use the existing FYERS chunking rules.
            chunk_size = self.data_api._get_history_chunk_size(
                self.RESOLUTION
            )

            chunks = self.data_api._date_chunks(
                start,
                end,
                chunk_size,
            )

            record.setdefault("chunks", {})

            record.update({
                "symbol": symbol,
                "resolution": self.RESOLUTION,
                "start_date": start.isoformat(),
                "end_date": end.isoformat(),
                "include_oi": bool(include_oi),
                "include_greeks": bool(include_greeks),
                "status": "running",
                "updated_at": datetime.now().isoformat(),
            })

            self.progress["downloads"][key] = record
            self._save_progress()

            total_rows = 0
            completed_chunks = 0
            no_data_chunks = 0

            if self.debug:
                print(f"\nContract: {symbol}")
                print(f"Date range: {start} to {end}")
                print(f"Total chunks: {len(chunks)}")

            for index, (chunk_start, chunk_end) in enumerate(
                chunks,
                start=1,
            ):
                chunk_key = (
                    f"{chunk_start.isoformat()}_to_"
                    f"{chunk_end.isoformat()}"
                )

                chunk_record = record["chunks"].get(
                    chunk_key,
                    {},
                )

                previous_status = chunk_record.get("status")

                # Skip previously successful chunks.
                if not force:
                    if previous_status == "completed":
                        completed_chunks += 1
                        total_rows += chunk_record.get("rows", 0)
                        continue

                    if (
                        previous_status == "no_data"
                        and not retry_no_data
                    ):
                        no_data_chunks += 1
                        continue

                chunk_record.update({
                    "start_date": chunk_start.isoformat(),
                    "end_date": chunk_end.isoformat(),
                    "status": "running",
                    "updated_at": datetime.now().isoformat(),
                })

                record["chunks"][chunk_key] = chunk_record
                self._save_progress()

                if self.debug:
                    print(
                        f"\nChunk {index}/{len(chunks)}: "
                        f"{chunk_start} to {chunk_end}"
                    )

                try:
                    df = self.data_api.get_expired_option_history(
                        symbol=symbol,
                        resolution=self.RESOLUTION,
                        start_date=chunk_start,
                        end_date=chunk_end,
                        include_oi=include_oi,
                        include_greeks=include_greeks,
                        save=False,
                    )

                    if df is None or df.empty:
                        chunk_status = "no_data"
                        rows = 0
                        no_data_chunks += 1
                    else:
                        rows = self._persist_and_verify_chunk(
                            df, symbol, chunk_start, chunk_end
                        )
                        if rows == 0:
                            chunk_status = "no_data"
                            no_data_chunks += 1
                        else:
                            chunk_status = "completed"
                            total_rows += rows
                            completed_chunks += 1

                    chunk_record.update({
                        "status": chunk_status,
                        "rows": rows,
                        "updated_at": datetime.now().isoformat(),
                    })

                    self._save_progress()

                    if self.debug:
                        print(
                            f"Chunk result: {chunk_status} "
                            f"({rows} rows)"
                        )

                except Exception as exc:
                    chunk_record.update({
                        "status": "failed",
                        "error": str(exc),
                        "updated_at": datetime.now().isoformat(),
                    })

                    record["status"] = "failed"
                    record["updated_at"] = datetime.now().isoformat()

                    self._save_progress()

                    if self.debug:
                        print(
                            f"Chunk failed: {chunk_start} to "
                            f"{chunk_end}: {exc}"
                        )

                    return {
                        "symbol": symbol,
                        "status": "failed",
                        "error": str(exc),
                        "completed_chunks": completed_chunks,
                        "no_data_chunks": no_data_chunks,
                    }

                finally:
                    if self.request_delay_seconds:
                        time.sleep(self.request_delay_seconds)

            # Every chunk must have a terminal status.
            terminal_statuses = {
                "completed",
                "no_data",
            }

            all_chunks_processed = all(
                record["chunks"].get(
                    f"{chunk_start.isoformat()}_to_{chunk_end.isoformat()}",
                    {},
                ).get("status") in terminal_statuses
                for chunk_start, chunk_end in chunks
            )

            if not all_chunks_processed:
                record["status"] = "failed"
            elif completed_chunks == 0:
                record["status"] = "no_data"
            else:
                record["status"] = "completed"

            record.update({
                "rows": total_rows,
                "completed_chunks": completed_chunks,
                "no_data_chunks": no_data_chunks,
                "total_chunks": len(chunks),
                "updated_at": datetime.now().isoformat(),
            })

            self._save_progress()

            if self.debug:
                print(f"\nContract status: {record['status']}")
                print(f"Total rows: {total_rows}")
                print(f"Completed chunks: {completed_chunks}")
                print(f"No-data chunks: {no_data_chunks}")

            return {
                "symbol": symbol,
                "status": record["status"],
                "rows": total_rows,
                "completed_chunks": completed_chunks,
                "no_data_chunks": no_data_chunks,
            }

    # ---------------------------------------------------------
    # Expiry download
    # ---------------------------------------------------------

    def download_expiry(
        self,
        underlying,
        expiry_date,
        start_date,
        end_date,
        *,
        include_oi=True,
        include_greeks=True,
        retry_no_data=False,
        force=False,
    ) -> list[dict]:

        contracts = self.data_api.get_expired_option_contracts(
            underlying,
            expiry_date,
        )

        results = []

        if self.debug:
            print(
                f"\n{underlying} | Expiry: {expiry_date} "
                f"| Contracts: {len(contracts)}"
            )

        for symbol in contracts:
            result = self.download_contract(
                symbol,
                start_date,
                end_date,
                include_oi=include_oi,
                include_greeks=include_greeks,
                retry_no_data=retry_no_data,
                force=force,
            )

            results.append(result)

        return results

    # ---------------------------------------------------------
    # Underlying download
    # ---------------------------------------------------------

    def download_underlying(
        self,
        underlying,
        start_date,
        end_date,
        *,
        include_oi=True,
        include_greeks=True,
        retry_no_data=False,
        force=False,
    ) -> list[dict]:

        if underlying not in self.UNDERLYINGS:
            raise ValueError(
                f"Unsupported underlying: {underlying}"
            )

        start = self._normalize_date(start_date)
        end = self._normalize_date(end_date)

        expiries = self.data_api.get_expiry_dates(
            underlying,
            start,
            end,
        )

        if self.debug:
            print(
                f"\n{underlying}: "
                f"{len(expiries)} expiry dates found"
            )

        results = []

        for expiry in expiries:
            expiry_results = self.download_expiry(
                underlying,
                expiry,
                start,
                end,
                include_oi=include_oi,
                include_greeks=include_greeks,
                retry_no_data=retry_no_data,
                force=force,
            )

            results.extend(expiry_results)

        return results

    # ---------------------------------------------------------
    # Download all underlyings
    # ---------------------------------------------------------

    def download_all(
        self,
        start_date=None,
        end_date=None,
        *,
        underlyings=None,
        include_oi=True,
        include_greeks=True,
        retry_no_data=False,
        force=False,
    ) -> dict:

        if start_date is None or end_date is None:
            default_start, default_end = (
                self.default_date_range()
            )

            if start_date is None:
                start_date = default_start

            if end_date is None:
                end_date = default_end

        start = self._normalize_date(start_date)
        end = self._normalize_date(end_date)

        if start > end:
            raise ValueError(
                "start_date cannot be after end_date"
            )

        selected_underlyings = (
            self.UNDERLYINGS
            if underlyings is None
            else tuple(underlyings)
        )

        invalid = set(selected_underlyings) - set(
            self.UNDERLYINGS
        )

        if invalid:
            raise ValueError(
                f"Unsupported underlyings: {sorted(invalid)}"
            )

        all_results = []

        print("\n========================================")
        print("EXPIRED OPTIONS BULK DOWNLOAD")
        print("========================================")
        print(f"Underlyings: {selected_underlyings}")
        print(f"Resolution: {self.RESOLUTION} minute")
        print(f"Date range: {start} to {end}")
        print(f"Include OI: {include_oi}")
        print(f"Include Greeks: {include_greeks}")
        print("========================================")

        for underlying in selected_underlyings:
            results = self.download_underlying(
                underlying,
                start,
                end,
                include_oi=include_oi,
                include_greeks=include_greeks,
                retry_no_data=retry_no_data,
                force=force,
            )

            all_results.extend(results)

        summary = {
            "total": len(all_results),
            "completed": sum(
                r["status"] == "completed"
                for r in all_results
            ),
            "skipped": sum(
                r["status"] == "skipped"
                for r in all_results
            ),
            "no_data": sum(
                r["status"] == "no_data"
                for r in all_results
            ),
            "failed": sum(
                r["status"] == "failed"
                for r in all_results
            ),
            "results": all_results,
        }

        print("\n========== DOWNLOAD SUMMARY ==========")
        for key in (
            "total",
            "completed",
            "skipped",
            "no_data",
            "failed",
        ):
            print(f"{key.title()}: {summary[key]}")

        return summary
