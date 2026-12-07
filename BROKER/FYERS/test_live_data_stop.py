import unittest

from BROKER.FYERS.live_data import FyersLiveData


class FakeSocket:
    def __init__(self):
        self.closed = False

    def close_connection(self):
        self.closed = True


class TestFyersLiveDataStop(unittest.TestCase):

    def test_stop_closes_socket(self):
        client = FyersLiveData.__new__(FyersLiveData)

        client.socket = FakeSocket()
        client._subscriptions_sent = True

        client.stop()

        self.assertIsNone(client.socket)
        self.assertFalse(client._subscriptions_sent)

    def test_stop_when_socket_is_none(self):
        client = FyersLiveData.__new__(FyersLiveData)

        client.socket = None
        client._subscriptions_sent = False

        client.stop()

        self.assertIsNone(client.socket)


if __name__ == "__main__":
    unittest.main()