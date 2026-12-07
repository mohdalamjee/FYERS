"""
FYERS authentication configuration.

Environment variables required:
    FYERS_CLIENT_ID
    FYERS_SECRET_KEY
    FYERS_REDIRECT_URI
    FYERS_ACCESS_TOKEN (after login)

Never hardcode credentials or commit tokens to source control.
"""
from dataclasses import dataclass
import os
from dotenv import load_dotenv


load_dotenv()

@dataclass(frozen=True)
class FyersConfig:
    client_id: str
    secret_key: str
    redirect_uri: str
    access_token: str = ""

    @classmethod
    def from_environment(cls, require_access_token=False):
        values = {
            "client_id": os.getenv("FYERS_CLIENT_ID", "").strip(),
            "secret_key": os.getenv("FYERS_SECRET_KEY", "").strip(),
            "redirect_uri": os.getenv("FYERS_REDIRECT_URI", "").strip(),
            "access_token": os.getenv("FYERS_ACCESS_TOKEN", "").strip(),
        }
        required = ["client_id", "secret_key", "redirect_uri"]
        if require_access_token:
            required.append("access_token")
        names = {
            "client_id": "FYERS_CLIENT_ID",
            "secret_key": "FYERS_SECRET_KEY",
            "redirect_uri": "FYERS_REDIRECT_URI",
            "access_token": "FYERS_ACCESS_TOKEN",
        }
        missing = [names[k] for k in required if not values[k]]
        if missing:
            raise RuntimeError(
                "Missing environment variable(s): " + ", ".join(missing)
            )
        return cls(**values)

    def _session(self, grant_type=None):
        try:
            from fyers_apiv3 import fyersModel
        except ImportError as exc:
            raise ImportError(
                "Install the FYERS SDK: python -m pip install fyers-apiv3"
            ) from exc
        kwargs = {
            "client_id": self.client_id,
            "secret_key": self.secret_key,
            "redirect_uri": self.redirect_uri,
            "response_type": "code",
        }
        if grant_type:
            kwargs["grant_type"] = grant_type
        return fyersModel.SessionModel(**kwargs)

    def get_login_url(self):
        """Return FYERS login URL; open it in a browser and sign in."""
        return self._session().generate_authcode()

    def generate_access_token(self, auth_code):
        """Exchange the auth_code from the redirect for an access token."""
        if not auth_code or not auth_code.strip():
            raise ValueError("auth_code cannot be empty.")
        session = self._session(grant_type="authorization_code")
        session.set_token(auth_code.strip())
        response = session.generate_token()
        if not isinstance(response, dict) or response.get("s") != "ok":
            raise RuntimeError(f"FYERS token generation failed: {response!r}")
        token = response.get("access_token")
        if not token:
            raise RuntimeError("FYERS response did not contain access_token.")
        return token

    def create_client(self):
        """Create an authenticated FYERS API client."""
        if not self.access_token:
            raise RuntimeError(
                "FYERS_ACCESS_TOKEN is missing. Complete login and set it "
                "as an environment variable."
            )
        try:
            from fyers_apiv3 import fyersModel
        except ImportError as exc:
            raise ImportError(
                "Install the FYERS SDK: python -m pip install fyers-apiv3"
            ) from exc
        return fyersModel.FyersModel(
            client_id=self.client_id,
            token=self.access_token,
            is_async=False,
            log_path="",
        )


def get_fyers_config(require_access_token=False):
    return FyersConfig.from_environment(
        require_access_token=require_access_token
    )


def get_fyers_client():
    return get_fyers_config(require_access_token=True).create_client()
