import tempfile
import unittest

from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock

import pandas as pd

from BROKER.FYERS.expired_options_downloader import (
    ExpiredOptionsDownloader,
)


class TestExpiredOptionsDownloader(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.progress_file = (
            Path(self.temp_dir.name) / "progress.json"
        )

        self.api = Mock()

        # Configure mock FYERS date chunking.
        self.api._get_history_chunk_size.return_value = 100

        def mock_date_chunks(start, end, chunk_days):
            start = pd.Timestamp(start).date()
            end = pd.Timestamp(end).date()

            chunks = []
            current_start = start

            while current_start <= end:
                current_end = min(
                    current_start + timedelta(
                        days=chunk_days - 1
                    ),
                    end,
                )

                chunks.append(
                    (current_start, current_end)
                )

                current_start = current_end + timedelta(days=1)

            return chunks

        self.api._date_chunks.side_effect = mock_date_chunks

        self.downloader = ExpiredOptionsDownloader(
            data_api=self.api,
            progress_file=self.progress_file,
            request_delay_seconds=0,
            debug=False,
        )

        self.sample_df = pd.DataFrame({
            "timestamp": [
                pd.Timestamp(
                    "2025-03-26 09:15:00",
                    tz="Asia/Kolkata",
                )
            ],
            "symbol": ["NSE:NIFTY25MAR23000CE"],
            "open": [100.0],
            "high": [105.0],
            "low": [98.0],
            "close": [102.0],
            "volume": [5000],
        })

        # Fake validation and Parquet round-trip for isolated unit tests.
        self.persisted_df = pd.DataFrame()
        self.mock_parquet = Path(self.temp_dir.name) / "mock.parquet"
        self.api._validate_history_frame.side_effect = (
            lambda df, symbol, start, end: df.copy()
        )

        def fake_save(df, symbol, resolution):
            if self.persisted_df.empty:
                self.persisted_df = df.copy()
            else:
                self.persisted_df = pd.concat(
                    [self.persisted_df, df], ignore_index=True
                ).drop_duplicates(subset=["timestamp", "symbol"], keep="last")
            self.mock_parquet.touch()
            return self.mock_parquet

        self.api._save_history.side_effect = fake_save
        self.api.load_saved_history.side_effect = (
            lambda symbol, resolution: self.persisted_df.copy()
        )

    # -----------------------------------------------------
    # Initialization
    # -----------------------------------------------------

    def test_initialization(self):
        self.assertEqual(
            self.downloader.RESOLUTION,
            "1",
        )

        self.assertEqual(
            self.downloader.UNDERLYINGS,
            ("NIFTY", "BANKNIFTY"),
        )

    def test_progress_file_created_after_first_update(self):
        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertTrue(self.progress_file.exists())

    # -----------------------------------------------------
    # Date handling
    # -----------------------------------------------------

    def test_date_normalization(self):
        result = self.downloader._normalize_date(
            "2025-03-26"
        )

        self.assertEqual(
            result.isoformat(),
            "2025-03-26",
        )

    def test_invalid_date_range(self):
        with self.assertRaises(ValueError):
            self.downloader.download_contract(
                "NSE:NIFTY25MAR23000CE",
                "2025-03-27",
                "2025-03-26",
            )

    # -----------------------------------------------------
    # Contract download
    # -----------------------------------------------------

    def test_successful_contract_download(self):
        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        result = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["rows"], 1)

        self.api.get_expired_option_history.assert_called_once_with(
            symbol="NSE:NIFTY25MAR23000CE",
            resolution="1",
            start_date=pd.Timestamp("2025-03-26").date(),
            end_date=pd.Timestamp("2025-03-27").date(),
            include_oi=True,
            include_greeks=True,
            save=False,
        )

    def test_completed_contract_is_skipped(self):
        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        first = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        second = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(first["status"], "completed")
        self.assertEqual(second["status"], "skipped")

        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            1,
        )

    def test_empty_response_is_marked_no_data(self):
        self.api.get_expired_option_history.return_value = (
            pd.DataFrame()
        )

        result = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(result["status"], "no_data")
        self.assertEqual(result["rows"], 0)

    def test_failed_download_can_be_retried(self):
        self.api.get_expired_option_history.side_effect = [
            RuntimeError("Temporary API failure"),
            self.sample_df,
        ]

        first = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        second = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(first["status"], "failed")
        self.assertEqual(second["status"], "completed")

        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            2,
        )

    def test_no_data_is_skipped_by_default(self):
        self.api.get_expired_option_history.return_value = (
            pd.DataFrame()
        )

        self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        result = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(result["status"], "skipped")

        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            1,
        )

    def test_no_data_can_be_retried(self):
        self.api.get_expired_option_history.side_effect = [
            pd.DataFrame(),
            self.sample_df,
        ]

        self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        result = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
            retry_no_data=True,
        )

        self.assertEqual(result["status"], "completed")

    def test_progress_survives_restart(self):
        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        restarted = ExpiredOptionsDownloader(
            data_api=self.api,
            progress_file=self.progress_file,
            request_delay_seconds=0,
            debug=False,
        )

        result = restarted.download_contract(
            "NSE:NIFTY25MAR23000CE",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(result["status"], "skipped")

        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            1,
        )

    # -----------------------------------------------------
    # Contract and expiry discovery
    # -----------------------------------------------------

    def test_expiry_download_discovers_contracts(self):
        self.api.get_expired_option_contracts.return_value = [
            "NSE:NIFTY25MAR23000CE",
            "NSE:NIFTY25MAR23000PE",
        ]

        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        results = self.downloader.download_expiry(
            "NIFTY",
            "2025-03-27",
            "2025-03-26",
            "2025-03-27",
        )

        self.assertEqual(len(results), 2)

        self.api.get_expired_option_contracts.assert_called_once_with(
            "NIFTY",
            "2025-03-27",
        )

    def test_underlying_download_discovers_expiries(self):
        self.api.get_expiry_dates.return_value = [
            "2025-03-27",
            "2025-04-24",
        ]

        self.api.get_expired_option_contracts.return_value = [
            "NSE:NIFTY25MAR23000CE",
        ]

        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        results = self.downloader.download_underlying(
            "NIFTY",
            "2025-03-01",
            "2025-04-30",
        )

        self.assertEqual(len(results), 2)

        self.api.get_expiry_dates.assert_called_once_with(
            "NIFTY",
            pd.Timestamp("2025-03-01").date(),
            pd.Timestamp("2025-04-30").date(),
        )

    def test_invalid_underlying_is_rejected(self):
        with self.assertRaises(ValueError):
            self.downloader.download_underlying(
                "SENSEX",
                "2025-03-01",
                "2025-04-30",
            )

    # -----------------------------------------------------
    # Download all
    # -----------------------------------------------------

    def test_download_all_summary(self):
        self.api.get_expiry_dates.return_value = []

        summary = self.downloader.download_all(
            start_date="2025-03-01",
            end_date="2025-04-30",
        )

        self.assertEqual(summary["total"], 0)
        self.assertEqual(summary["completed"], 0)
        self.assertEqual(summary["failed"], 0)

        self.assertEqual(
            self.api.get_expiry_dates.call_count,
            2,
        )
    
    # -----------------------------------------------------
    # Multi-chunk interruption and recovery
    # -----------------------------------------------------

    def test_failed_third_chunk_resumes_without_redownloading_first_two(self):
        symbol = "NSE:NIFTY25MAR23000CE"

        start_date = "2025-01-01"
        end_date = "2025-10-08"

        # First two chunks succeed; third chunk fails.
        self.api.get_expired_option_history.side_effect = [
            self.sample_df,
            self.sample_df,
            RuntimeError("Simulated interruption"),
        ]

        first_result = self.downloader.download_contract(
            symbol,
            start_date,
            end_date,
        )

        self.assertEqual(first_result["status"], "failed")
        self.assertEqual(first_result["completed_chunks"], 2)

        # Exactly three chunks were attempted.
        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            3,
        )

        # Simulate restarting the downloader.
        self.api.get_expired_option_history.side_effect = None
        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        restarted = ExpiredOptionsDownloader(
            data_api=self.api,
            progress_file=self.progress_file,
            request_delay_seconds=0,
            debug=False,
        )

        second_result = restarted.download_contract(
            symbol,
            start_date,
            end_date,
        )

        self.assertEqual(second_result["status"], "completed")
        self.assertEqual(second_result["completed_chunks"], 3)

        # Only the third chunk should have been requested again.
        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            4,
        )

        retry_call = (
            self.api.get_expired_option_history.call_args
        )

        self.assertEqual(
            retry_call.kwargs["start_date"],
            pd.Timestamp("2025-07-20").date(),
        )

        self.assertEqual(
            retry_call.kwargs["end_date"],
            pd.Timestamp("2025-10-08").date(),
        )

    def test_no_data_chunk_is_not_retried_after_restart(self):
        symbol = "NSE:NIFTY25MAR23000CE"

        start_date = "2025-01-01"
        end_date = "2025-10-08"

        # First chunk succeeds.
        # Second chunk returns no data.
        # Third chunk fails.
        self.api.get_expired_option_history.side_effect = [
            self.sample_df,
            pd.DataFrame(),
            RuntimeError("Simulated interruption"),
        ]

        first_result = self.downloader.download_contract(
            symbol,
            start_date,
            end_date,
        )

        self.assertEqual(first_result["status"], "failed")
        self.assertEqual(first_result["completed_chunks"], 1)
        self.assertEqual(first_result["no_data_chunks"], 1)

        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            3,
        )

        # Restart and allow the failed chunk to succeed.
        self.api.get_expired_option_history.side_effect = None
        self.api.get_expired_option_history.return_value = (
            self.sample_df
        )

        restarted = ExpiredOptionsDownloader(
            data_api=self.api,
            progress_file=self.progress_file,
            request_delay_seconds=0,
            debug=False,
        )

        second_result = restarted.download_contract(
            symbol,
            start_date,
            end_date,
        )

        self.assertEqual(second_result["status"], "completed")
        self.assertEqual(second_result["completed_chunks"], 2)
        self.assertEqual(second_result["no_data_chunks"], 1)

        # The first successful and second no-data chunks
        # must not be requested again.
        self.assertEqual(
            self.api.get_expired_option_history.call_count,
            4,
        )

        retry_call = (
            self.api.get_expired_option_history.call_args
        )

        self.assertEqual(
            retry_call.kwargs["start_date"],
            pd.Timestamp("2025-07-20").date(),
        )

        self.assertEqual(
            retry_call.kwargs["end_date"],
            pd.Timestamp("2025-10-08").date(),
        )


    def test_chunk_is_not_completed_when_parquet_readback_fails(self):
        self.api.get_expired_option_history.return_value = self.sample_df
        self.api.load_saved_history.side_effect = RuntimeError("Read-back failed")
        result = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
        )
        self.assertEqual(result["status"], "failed")
        progress = next(iter(self.downloader.get_progress().values()))
        chunk = next(iter(progress["chunks"].values()))
        self.assertEqual(chunk["status"], "failed")

    def test_invalid_chunk_is_not_saved_or_completed(self):
        self.api.get_expired_option_history.return_value = self.sample_df
        self.api._validate_history_frame.side_effect = ValueError("Invalid candle")
        result = self.downloader.download_contract(
            "NSE:NIFTY25MAR23000CE", "2025-03-26", "2025-03-27"
        )
        self.assertEqual(result["status"], "failed")
        self.api._save_history.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)