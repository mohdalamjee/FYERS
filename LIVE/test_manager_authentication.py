
import unittest
from unittest.mock import Mock
import pandas as pd

from LIVE.historical_live_manager import HistoricalLiveManager


class FakeTokenManager:
    def __init__(self, events, should_fail=False):
        self.events = events
        self.should_fail = should_fail

    def ensure_valid_token(self):
        self.events.append("authentication")
        if self.should_fail:
            raise RuntimeError("Authentication failed")


class FakeLiveClient:
    def __init__(self, events):
        self.events = events

    def start(self):
        self.events.append("live_start")

    def stop(self):
        self.events.append("live_stop")


class FakeDownloader:
    def __init__(self, events):
        self.events = events
        self.data_dir = None

    def get_history(self, symbol, resolution, start_date, end_date, save=False):
        self.events.append("historical_download")
        return pd.DataFrame(columns=[
            "timestamp", "symbol", "open", "high",
            "low", "close", "volume"
        ])


class TestManagerAuthentication(unittest.TestCase):

    def setUp(self):
        self.events = []

    def test_authentication_happens_before_data_startup(self):
        token_manager = FakeTokenManager(self.events)

        def live_factory(**kwargs):
            self.events.append("live_construct")
            return FakeLiveClient(self.events)

        downloader = FakeDownloader(self.events)

        manager = HistoricalLiveManager(
            symbols=["NSE:SBIN-EQ"],
            historical_downloader=downloader,
            live_data_factory=live_factory,
            token_manager=token_manager,
        )

        manager.start()

        self.assertEqual(
            self.events,
            [
                "authentication",
                "live_construct",
                "live_start",
                "historical_download",
            ],
        )

    def test_authentication_failure_prevents_data_startup(self):
        token_manager = FakeTokenManager(
            self.events,
            should_fail=True,
        )

        def live_factory(**kwargs):
            self.events.append("live_construct")
            return FakeLiveClient(self.events)

        downloader = FakeDownloader(self.events)

        manager = HistoricalLiveManager(
            symbols=["NSE:SBIN-EQ"],
            historical_downloader=downloader,
            live_data_factory=live_factory,
            token_manager=token_manager,
        )

        with self.assertRaises(RuntimeError):
            manager.start()

        self.assertEqual(self.events, ["authentication"])
        self.assertFalse(manager.running)


if __name__ == "__main__":
    unittest.main()
