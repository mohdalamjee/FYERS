"""Telegram signal-only notifier for the NIFTY EMA live strategy.

Reads TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID from process environment
or from the project-root .env file. No third-party packages are required.
"""

import os
import json
import urllib.parse
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
_DOTENV_LOADED = False
_SENT_ALERTS = set()


def _load_project_env():
    global _DOTENV_LOADED
    if _DOTENV_LOADED:
        return
    env_path = PROJECT_ROOT / ".env"
    if env_path.exists():
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value
    _DOTENV_LOADED = True


def send_signal_alert(candle):
    """Send one Telegram message for each unique completed-candle signal."""
    signal = candle.get("signal")
    if signal not in ("BEARISH_ENTRY", "BULLISH_EXIT"):
        return False

    timestamp = str(candle.get("timestamp"))
    dedupe_key = (timestamp, signal)
    if dedupe_key in _SENT_ALERTS:
        return False

    _load_project_env()
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not bot_token or not chat_id:
        print("Telegram not configured: set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in project .env")
        return False

    if signal == "BEARISH_ENTRY":
        heading = "SHORT STRADDLE ENTRY ALERT"
        action = "ENTRY: Consider short straddle"
    else:
        heading = "SHORT STRADDLE EXIT ALERT"
        action = "EXIT: Close short straddle"

    message = (
        f"{heading}\n\n"
        f"Time: {timestamp}\n"
        f"CE: {candle['ce_symbol']}\n"
        f"CE Close: {float(candle['ce_close']):.2f}\n"
        f"PE: {candle['pe_symbol']}\n"
        f"PE Close: {float(candle['pe_close']):.2f}\n\n"
        f"Combined Premium: {float(candle['straddle_close']):.2f}\n"
        f"EMA 5: {float(candle['ema_5']):.2f}\n"
        f"EMA 20: {float(candle['ema_20']):.2f}\n\n"
        f"{action}\n"
        "Automated orders: DISABLED"
    )

    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = urllib.parse.urlencode({"chat_id": chat_id, "text": message}).encode("utf-8")
    request = urllib.request.Request(url, data=payload, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:
        result = json.loads(response.read().decode("utf-8"))

    if not result.get("ok"):
        raise RuntimeError(f"Telegram API rejected the message: {result}")

    _SENT_ALERTS.add(dedupe_key)
    print("Telegram signal alert sent.")
    return True
