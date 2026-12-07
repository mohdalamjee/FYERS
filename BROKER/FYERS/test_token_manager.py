
import os
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch
from dotenv import dotenv_values

from BROKER.FYERS.token_manager import FyersTokenManager


class FakeClient:
    def __init__(self, response):
        self.response = response

    def get_profile(self):
        return self.response


class FakeConfig:
    def __init__(
        self,
        access_token="old-token",
        profile_response=None,
        generated_token="new-token",
    ):
        self.client_id = "TEST-100"
        self.secret_key = "test-secret"
        self.redirect_uri = "https://example.com/redirect"
        self.access_token = access_token

        self.profile_response = (
            profile_response
            if profile_response is not None
            else {"s": "ok", "code": 200}
        )

        self.generated_token = generated_token
        self.received_auth_code = None

    def create_client(self):
        return FakeClient(self.profile_response)

    def get_login_url(self):
        return "https://example.com/fyers-login"

    def generate_access_token(self, auth_code):
        self.received_auth_code = auth_code
        return self.generated_token


class TestFyersTokenManager(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.env_path = Path(self.temp_dir.name) / ".env"

        self.env_path.write_text(
            "FYERS_CLIENT_ID=TEST-100\n"
            "FYERS_SECRET_KEY=test-secret\n"
            "FYERS_REDIRECT_URI=https://example.com/redirect\n"
            "FYERS_ACCESS_TOKEN=old-token\n"
            "OTHER_SETTING=keep-this\n",
            encoding="utf-8",
        )

        self.original_env_token = os.environ.get(
            "FYERS_ACCESS_TOKEN"
        )

    def tearDown(self):
        if self.original_env_token is None:
            os.environ.pop("FYERS_ACCESS_TOKEN", None)
        else:
            os.environ["FYERS_ACCESS_TOKEN"] = (
                self.original_env_token
            )

        self.temp_dir.cleanup()

    def test_valid_token_does_not_open_browser(self):
        config = FakeConfig(
            profile_response={"s": "ok", "code": 200}
        )

        browser_calls = []

        manager = FyersTokenManager(
            config=config,
            env_path=self.env_path,
            browser_open=lambda *args, **kwargs: browser_calls.append(args),
            input_func=lambda prompt: "",
        )

        result = manager.ensure_valid_token()

        self.assertIs(result, config)
        self.assertEqual(browser_calls, [])

    def test_invalid_token_triggers_renewal(self):
        old_config = FakeConfig(
            profile_response={
                "s": "error",
                "code": -16,
                "message": "Token is Invalid or Expired",
            }
        )

        new_config = FakeConfig(
            access_token="new-token",
            profile_response={"s": "ok", "code": 200},
        )

        browser_calls = []

        manager = FyersTokenManager(
            config=old_config,
            env_path=self.env_path,
            browser_open=lambda *args, **kwargs: (
                browser_calls.append(args) or True
            ),
            input_func=lambda prompt: "sample-auth-code",
        )

        with patch(
            "BROKER.FYERS.token_manager.get_fyers_config",
            return_value=new_config,
        ):
            result = manager.ensure_valid_token()

        self.assertIs(result, new_config)

        self.assertEqual(
            old_config.received_auth_code,
            "sample-auth-code",
        )

        self.assertEqual(len(browser_calls), 1)

        saved_values = dotenv_values(self.env_path)

        self.assertEqual(
            saved_values["FYERS_ACCESS_TOKEN"],
            "new-token",
        )

        self.assertEqual(
            saved_values["OTHER_SETTING"],
            "keep-this",
        )

    def test_full_redirect_url_extracts_auth_code(self):
        redirect_url = (
            "https://trade.fyers.in/api-login/redirect-uri/index.html"
            "?auth_code=sample-code&state=test-state"
        )

        result = FyersTokenManager._extract_auth_code(
            redirect_url
        )

        self.assertEqual(result, "sample-code")

    def test_raw_auth_code_is_accepted(self):
        result = FyersTokenManager._extract_auth_code(
            "sample-code"
        )

        self.assertEqual(result, "sample-code")

    def test_missing_auth_code_in_url_raises_error(self):
        with self.assertRaises(ValueError):
            FyersTokenManager._extract_auth_code(
                "https://example.com/redirect?state=test"
            )

    def test_invalid_new_token_raises_error(self):
        old_config = FakeConfig(
            profile_response={
                "s": "error",
                "code": -16,
                "message": "Token is Invalid or Expired",
            }
        )

        new_config = FakeConfig(
            access_token="new-token",
            profile_response={
                "s": "error",
                "code": -16,
                "message": "Token is Invalid or Expired",
            },
        )

        manager = FyersTokenManager(
            config=old_config,
            env_path=self.env_path,
            browser_open=lambda *args, **kwargs: True,
            input_func=lambda prompt: "sample-auth-code",
        )

        with patch(
            "BROKER.FYERS.token_manager.get_fyers_config",
            return_value=new_config,
        ):
            with self.assertRaises(RuntimeError):
                manager.ensure_valid_token()


if __name__ == "__main__":
    unittest.main()
