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
        for raw_line in env_path.read_text(
            encoding="utf-8"
        ).splitlines():

            line = raw_line.strip()

            if not line or line.startswith("#") or "=" not in line:
                continue

            key, value = line.split("=", 1)

            key = key.strip()
            value = value.strip().strip('"').strip("'")

            if key and key not in os.environ:
                os.environ[key] = value

    _DOTENV_LOADED = True


def _get_chat_ids():
    """Load all configured Telegram chat IDs."""

    chat_ids = [
        os.getenv("TELEGRAM_CHAT_ID", "").strip(),
        os.getenv("TELEGRAM_CHAT_ID_2", "").strip(),
    ]

    return list(dict.fromkeys(
        chat_id for chat_id in chat_ids if chat_id
    ))


def send_signal_alert(candle):

    signal = candle.get("signal")

    if signal not in ("BEARISH_ENTRY", "BULLISH_EXIT"):
        return False

    timestamp = str(candle.get("timestamp"))
    dedupe_key = (timestamp, signal)

    if dedupe_key in _SENT_ALERTS:
        return False

    _load_project_env()

    bot_token = os.getenv(
        "TELEGRAM_BOT_TOKEN", ""
    ).strip()

    chat_ids = _get_chat_ids()

    if not bot_token or not chat_ids:
        print("Telegram configuration missing.")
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

    successful_chats = []

    for chat_id in chat_ids:

        try:
            payload = urllib.parse.urlencode({
                "chat_id": chat_id,
                "text": message
            }).encode("utf-8")

            request = urllib.request.Request(
                url,
                data=payload,
                method="POST"
            )

            with urllib.request.urlopen(
                request, timeout=10
            ) as response:

                result = json.loads(
                    response.read().decode("utf-8")
                )

            if result.get("ok"):
                successful_chats.append(chat_id)
                print(f"Telegram alert sent to: {chat_id}")
            else:
                print(f"Telegram rejected message for {chat_id}: {result}")

        except Exception as error:
            print(f"Telegram delivery failed for {chat_id}: {error}")

    if len(successful_chats) == len(chat_ids):
        _SENT_ALERTS.add(dedupe_key)
        print("Telegram alert delivered to all recipients.")
        return True

    print(
        f"Telegram delivery incomplete: "
        f"{len(successful_chats)}/{len(chat_ids)} successful."
    )

    return False