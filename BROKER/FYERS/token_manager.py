
"""
FYERS Access Token Manager

- Validates the current token.
- Opens FYERS login when the token is invalid.
- Accepts the authorization code or redirected URL.
- Generates a new access token.
- Updates the project .env file.
- Reloads and verifies the new token.
"""

import os
import webbrowser

from pathlib import Path
from urllib.parse import urlparse, parse_qs

from dotenv import load_dotenv, set_key

from BROKER.FYERS.config import get_fyers_config


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = PROJECT_ROOT / ".env"


class FyersTokenManager:

    def __init__(
        self,
        config=None,
        env_path=None,
        browser_open=None,
        input_func=None,
    ):
        self.env_path = Path(env_path) if env_path else ENV_PATH
        self.browser_open = browser_open or webbrowser.open
        self.input_func = input_func or input

        self.config = (
            config
            if config is not None
            else get_fyers_config(require_access_token=False)
        )

    @staticmethod
    def _extract_auth_code(value):

        value = value.strip()

        if not value:
            raise ValueError("Authorization code cannot be empty.")

        if value.startswith(("http://", "https://")):

            query = parse_qs(urlparse(value).query)
            codes = query.get("auth_code")

            if not codes:
                raise ValueError(
                    "The supplied URL does not contain auth_code."
                )

            return codes[0]

        return value

    def validate_token(self):
        """Check the current token using FYERS profile API."""

        if not self.config.access_token:
            print("FYERS access token is missing.")
            return False

        print("Checking FYERS access token...")

        response = self.config.create_client().get_profile()

        if not isinstance(response, dict):
            raise RuntimeError(
                f"Unexpected FYERS response: {response!r}"
            )

        if response.get("s") == "ok":
            print("FYERS access token is valid.")
            return True

        code = response.get("code")
        message = str(response.get("message", ""))

        if (
            code in {-8, -15, -16, -17}
            or "token is invalid" in message.lower()
            or "token is expired" in message.lower()
        ):
            print("FYERS token is invalid or expired.")
            print("Message:", message)
            return False

        raise RuntimeError(
            f"FYERS profile check failed: {response!r}"
        )

    def _open_login_page(self):

        login_url = self.config.get_login_url()

        print("\nOpening FYERS login page...")

        opened = self.browser_open(login_url, new=2)

        if not opened:
            print("Automatic browser opening failed.")

        print("\nLogin URL:")
        print(login_url)

    def _save_token(self, token):
        """Replace only FYERS_ACCESS_TOKEN in .env."""

        if not self.env_path.exists():
            raise FileNotFoundError(
                f".env file not found: {self.env_path}"
            )

        set_key(
            str(self.env_path),
            "FYERS_ACCESS_TOKEN",
            token,
            quote_mode="always",
        )

        os.environ["FYERS_ACCESS_TOKEN"] = token

        print("\nNew access token saved to .env.")

    def renew_token(self):
        """Complete the interactive token renewal process."""

        print("\n" + "=" * 50)
        print("FYERS TOKEN RENEWAL")
        print("=" * 50)

        self._open_login_page()

        print("\n1. Log in to FYERS.")
        print("2. Authorize the application.")
        print("3. Copy the redirected URL or authorization code.")
        print("4. Paste it below.")

        entered_value = self.input_func(
            "\nAuthorization code or redirect URL: "
        )

        auth_code = self._extract_auth_code(entered_value)

        print("\nGenerating new access token...")

        new_token = self.config.generate_access_token(auth_code)

        if not new_token:
            raise RuntimeError("FYERS returned an empty token.")

        self._save_token(new_token)

        # Reload the newly saved token.
        load_dotenv(
            dotenv_path=self.env_path,
            override=True,
        )

        self.config = get_fyers_config(
            require_access_token=True
        )

        print("Verifying new access token...")

        if not self.validate_token():
            raise RuntimeError(
                "New token was generated but verification failed."
            )

        print("\nFYERS authentication successful.")

        return self.config

    def ensure_valid_token(self):
        """Validate existing token or renew it."""

        print("\nChecking FYERS authentication...")

        if self.validate_token():
            print("Authentication ready.")
            return self.config

        print("\nFresh authorization required.")

        return self.renew_token()


def main():

    manager = FyersTokenManager()

    try:
        manager.ensure_valid_token()

    except KeyboardInterrupt:
        print("\nToken renewal cancelled.")

    except Exception as exc:
        print("\nFYERS authentication failed:", exc)
        raise


if __name__ == "__main__":
    main()

