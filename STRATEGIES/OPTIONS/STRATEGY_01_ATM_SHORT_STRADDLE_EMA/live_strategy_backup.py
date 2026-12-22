
# ============================================================
# NIFTY SHORT STRADDLE EMA — LIVE STRATEGY
# ============================================================
#
# Strategy:
#   - NIFTY ATM Short Straddle
#   - Combined CE + PE premium
#   - EMA 5 / EMA 20
#   - 3-minute completed candles
#   - Bearish crossover = Entry alert
#   - Bullish crossover = Exit alert
#
# Execution:
#   - Alerts only
#   - No automatic broker orders
#   - User manually executes trades
#
# ============================================================

# from __future__ import annotations

from dataclasses import dataclass
from zoneinfo import ZoneInfo
from pathlib import Path
import sys


# from __future__ import annotations

from pathlib import Path
import sys
from dataclasses import dataclass
from zoneinfo import ZoneInfo

import pandas as pd

import json
from pathlib import Path

STRATEGY_DIR = Path(__file__).resolve().parent
TRADE_FILE = STRATEGY_DIR / "active_trade.json"

if not TRADE_FILE.exists():
    initial_data = {
        "trade_status": "NO_TRADE",
        "active_trade": None
    }

    with TRADE_FILE.open("w", encoding="utf-8") as f:
        json.dump(initial_data, f, indent=4)

    print(f"Created trade file: {TRADE_FILE}")
else:
    print(f"Trade file found: {TRADE_FILE}")


# Project root: QUANT_LIVE_DATA
PROJECT_ROOT = Path(__file__).resolve().parents[3]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from LIVE.historical_live_manager_backup import HistoricalLiveManager
from BROKER.FYERS.token_manager import FyersTokenManager

# ============================================================
# BLOCK 1 — CONFIGURATION
# ============================================================

IST = ZoneInfo("Asia/Kolkata")


@dataclass
class StrategyConfig:

    underlying: str = "NSE:NIFTY50-INDEX"

    timeframe_minutes: int = 1

    ema_fast: int = 5
    ema_slow: int = 20

    strike_interval: int = 50
    max_atm_distance: int = 200

    lots: int = 1

    eod_square_off: str = "15:27"

    timezone: str = "Asia/Kolkata"

    alerts_only: bool = True

    historical_days: int = 3


CONFIG = StrategyConfig()

# One CSV containing historical and live completed straddle candles.
STRADDLE_CSV_PATH = (
    PROJECT_ROOT
    / "DATABASE"
    / "historical_data"
    / "NIFTY_ATM_STRADDLE_3MIN.csv"
)



def update_straddle_csv(rows):
    """Upsert combined CE + PE candle rows, avoiding duplicate timestamps."""

    if rows is None or len(rows) == 0:
        return

    columns = [
        "timestamp",
        "ce_symbol",
        "pe_symbol",
        "ce_close",
        "pe_close",
        "straddle_close",
    ]

    new_rows = pd.DataFrame(rows).reindex(columns=columns).copy()
    new_rows["timestamp"] = (
        pd.to_datetime(new_rows["timestamp"], utc=True)
        .dt.tz_convert("Asia/Kolkata")
    )

    STRADDLE_CSV_PATH.parent.mkdir(parents=True, exist_ok=True)

    # Read existing CSV only if it contains data.
    if (
        STRADDLE_CSV_PATH.exists()
        and STRADDLE_CSV_PATH.stat().st_size > 0
    ):
        existing = pd.read_csv(STRADDLE_CSV_PATH)
        existing["timestamp"] = (
            pd.to_datetime(existing["timestamp"], utc=True)
            .dt.tz_convert("Asia/Kolkata")
        )
        combined = pd.concat([existing, new_rows], ignore_index=True)
    else:
        combined = new_rows

    combined = (
        combined[columns]
        .drop_duplicates(subset=["timestamp"], keep="last")
        .sort_values("timestamp")
        .reset_index(drop=True)
    )

    combined.to_csv(STRADDLE_CSV_PATH, index=False)

    print(f"Straddle CSV updated: {len(combined)} candles")



# ============================================================
# BLOCK 2 — EMA SIGNAL ENGINE
# ============================================================

class StraddleEMASignalEngine:

    def __init__(self, config: StrategyConfig = CONFIG):

        self.config = config

        self.fast_alpha = 2 / (config.ema_fast + 1)
        self.slow_alpha = 2 / (config.ema_slow + 1)

        self.state = None

        self.pending_candles = {}

        self.last_timestamp = None

    # --------------------------------------------------------
    # SEED EMA USING HISTORICAL CE + PE DATA
    # --------------------------------------------------------

    def seed(
        self,
        ce_history: pd.DataFrame,
        pe_history: pd.DataFrame,
        ce_symbol: str,
        pe_symbol: str
    ):

        required_columns = {"timestamp", "close"}

        for name, frame in [
            ("CE", ce_history),
            ("PE", pe_history)
        ]:

            missing = required_columns - set(frame.columns)

            if missing:
                raise ValueError(
                    f"{name} history missing columns: {missing}"
                )

        ce = ce_history[["timestamp", "close"]].copy()
        pe = pe_history[["timestamp", "close"]].copy()

        ce["timestamp"] = pd.to_datetime(
            ce["timestamp"],
            utc=True
        )

        pe["timestamp"] = pd.to_datetime(
            pe["timestamp"],
            utc=True
        )

        ce = ce.rename(columns={"close": "ce_close"})
        pe = pe.rename(columns={"close": "pe_close"})

        merged = pd.merge(
            ce,
            pe,
            on="timestamp",
            how="inner"
        )

        merged = merged.sort_values("timestamp")
        merged = merged.drop_duplicates(
            subset=["timestamp"],
            keep="last"
        )

        if len(merged) < self.config.ema_slow:
            raise ValueError(
                f"Need at least {self.config.ema_slow} "
                "paired historical candles to seed EMA."
            )

        merged["straddle_close"] = (
            merged["ce_close"] + merged["pe_close"]
        )

        # Save the paired historical CE + PE candles to the straddle CSV.
        update_straddle_csv([
            {
                "timestamp": row.timestamp,
                "ce_symbol": ce_symbol,
                "pe_symbol": pe_symbol,
                "ce_close": row.ce_close,
                "pe_close": row.pe_close,
                "straddle_close": row.straddle_close,
            }
            for row in merged.itertuples(index=False)
        ])
        print("Historical straddle CSV updated:", STRADDLE_CSV_PATH)

        merged["ema_fast"] = merged[
            "straddle_close"
        ].ewm(
            span=self.config.ema_fast,
            adjust=False,
            min_periods=self.config.ema_fast
        ).mean()

        merged["ema_slow"] = merged[
            "straddle_close"
        ].ewm(
            span=self.config.ema_slow,
            adjust=False,
            min_periods=self.config.ema_slow
        ).mean()

        valid = merged.dropna(
            subset=["ema_fast", "ema_slow"]
        )

        if len(valid) < 2:
            raise ValueError(
                "Not enough valid EMA values after calculation."
            )

        previous = valid.iloc[-2]
        latest = valid.iloc[-1]

        self.state = {
            "ce_symbol": ce_symbol,
            "pe_symbol": pe_symbol,

            "previous_ema_fast": float(
                previous["ema_fast"]
            ),

            "previous_ema_slow": float(
                previous["ema_slow"]
            ),

            "ema_fast": float(latest["ema_fast"]),
            "ema_slow": float(latest["ema_slow"]),

            "straddle_close": float(
                latest["straddle_close"]
            )
        }

        self.last_timestamp = latest["timestamp"]

        self.pending_candles.clear()

        print("\nEMA ENGINE SEEDED")
        print("CE:", ce_symbol)
        print("PE:", pe_symbol)
        print("Historical candles:", len(merged))
        print("Last timestamp:", self.last_timestamp)
        print("EMA 5:", round(self.state["ema_fast"], 2))
        print("EMA 20:", round(self.state["ema_slow"], 2))

    # --------------------------------------------------------
    # PROCESS LIVE COMPLETED CANDLES
    # --------------------------------------------------------

    def on_completed_candles(self, candles):

        if self.state is None:
            print("EMA engine not seeded. Live candles ignored.")
            return []

        if not candles:
            return []

        ce_symbol = self.state["ce_symbol"]
        pe_symbol = self.state["pe_symbol"]

        # Store incoming CE and PE candles by timestamp.
        for candle in candles:

            symbol = candle.get("symbol")

            if symbol not in (ce_symbol, pe_symbol):
                continue

            if "timestamp" not in candle or "close" not in candle:
                continue

            timestamp = pd.to_datetime(
                candle["timestamp"],
                utc=True
            )

            if (
                self.last_timestamp is not None
                and timestamp <= self.last_timestamp
            ):
                continue

            if timestamp not in self.pending_candles:
                self.pending_candles[timestamp] = {}

            self.pending_candles[timestamp][symbol] = float(
                candle["close"]
            )

        processed_candles = []

        # Process timestamps chronologically.
        for timestamp in sorted(self.pending_candles):

            pair = self.pending_candles[timestamp]

            # Do not skip an incomplete earlier pair.
            if ce_symbol not in pair or pe_symbol not in pair:
                break

            ce_close = pair[ce_symbol]
            pe_close = pair[pe_symbol]
            straddle_close = ce_close + pe_close

            previous_fast = self.state["ema_fast"]
            previous_slow = self.state["ema_slow"]

            current_fast = (
                self.fast_alpha * straddle_close
                + (1 - self.fast_alpha) * previous_fast
            )

            current_slow = (
                self.slow_alpha * straddle_close
                + (1 - self.slow_alpha) * previous_slow
            )

            signal = None

            # Bearish crossover: short straddle entry alert.
            if (
                previous_fast >= previous_slow
                and current_fast < current_slow
            ):
                signal = "BEARISH_ENTRY"

            # Bullish crossover: short straddle exit alert.
            elif (
                previous_fast <= previous_slow
                and current_fast > current_slow
            ):
                signal = "BULLISH_EXIT"

            self.state["previous_ema_fast"] = previous_fast
            self.state["previous_ema_slow"] = previous_slow
            self.state["ema_fast"] = current_fast
            self.state["ema_slow"] = current_slow
            self.state["straddle_close"] = straddle_close
            self.last_timestamp = timestamp

            processed_candles.append({
                "timestamp": timestamp,
                "ce_symbol": ce_symbol,
                "pe_symbol": pe_symbol,
                "ce_close": ce_close,
                "pe_close": pe_close,
                "straddle_close": straddle_close,
                "ema_5": current_fast,
                "ema_20": current_slow,
                "signal": signal,
            })

            del self.pending_candles[timestamp]

        return processed_candles


# ============================================================
# BLOCK 3 — GLOBAL EMA ENGINE
# ============================================================

EMA_ENGINE = StraddleEMASignalEngine(CONFIG)


# ============================================================
# BLOCK 4 — LIVE COMPLETED CANDLE CALLBACK
# ============================================================

def on_completed_candles(candles):

    if not candles:
        return

    completed = EMA_ENGINE.on_completed_candles(candles)

    if completed:
        update_straddle_csv([
            {
                "timestamp": candle["timestamp"],
                "ce_symbol": candle["ce_symbol"],
                "pe_symbol": candle["pe_symbol"],
                "ce_close": candle["ce_close"],
                "pe_close": candle["pe_close"],
                "straddle_close": candle["straddle_close"],
            }
            for candle in completed
        ])
        print("Live straddle CSV updated:", STRADDLE_CSV_PATH)

    for candle in completed:
        local_time = candle["timestamp"].to_pydatetime().astimezone(IST)
        signal = candle["signal"]

        print("\n" + "=" * 56)
        print(f"NIFTY EMA LIVE MONITOR | {local_time:%H:%M}")
        print("=" * 56)
        print(f"\nCE: {candle['ce_symbol']}")
        print(f"Close: {candle['ce_close']:.2f}")
        print(f"\nPE: {candle['pe_symbol']}")
        print(f"Close: {candle['pe_close']:.2f}")
        print("\nSTRADDLE DETAIL")
        print(f"Combined Premium: {candle['straddle_close']:.2f}")
        print(f"EMA 5: {candle['ema_5']:.2f}")
        print(f"EMA 20: {candle['ema_20']:.2f}")
        print("\nStrategy Status: RUNNING")
        print(f"Signal: {signal or 'NO SIGNAL'}")

        if signal == "BEARISH_ENTRY":
            print("ACTION: SHORT STRADDLE ENTRY ALERT")
            try:
                from NOTIFIER.telegram_notifier import send_signal_alert
                send_signal_alert(candle)
            except Exception as error:
                print(f"Telegram notification error: {error}")

        elif signal == "BULLISH_EXIT":
            print("ACTION: SHORT STRADDLE EXIT ALERT")
            try:
                from NOTIFIER.telegram_notifier import send_signal_alert
                send_signal_alert(candle)
            except Exception as error:
                print(f"Telegram notification error: {error}")

        print("=" * 56)


# ============================================================
# BLOCK 5 — CREATE LIVE MANAGER
# ============================================================

# ============================================================
# BLOCK 51 — DATA-ONLY LIVE MANAGER
# ============================================================

def create_live_manager(ce_symbol, pe_symbol, token_manager=None):

    

    if not ce_symbol or not pe_symbol:
        raise ValueError("Both CE and PE symbols are required.")

    data_dir = PROJECT_ROOT / "DATABASE" / "historical_data"
    print("CONFIG historical_days:", CONFIG.historical_days)

    manager = HistoricalLiveManager(
        symbols=[ce_symbol, pe_symbol],
        timeframe_minutes=CONFIG.timeframe_minutes,
        historical_days=CONFIG.historical_days,
        data_dir=data_dir,
        token_manager=token_manager,
        completed_candle_callback=None
    )

    print("\n" + "=" * 55)
    print("LIVE DATA MANAGER CONFIGURED")
    print("=" * 55)

    print("CE:", ce_symbol)
    print("PE:", pe_symbol)
    print("Timeframe:", CONFIG.timeframe_minutes, "minutes")
    print("Storage:", data_dir)
    print("Strategy callback: Disabled")
    print("Automated orders: Disabled")
    print("MANAGER historical_days:", manager.historical_days)

    return manager

# ============================================================
# BLOCK 6 — LIVE OPTION CHAIN AND ATM CONTRACT SELECTION
# ============================================================

from datetime import datetime, date


def get_live_atm_option_pair(client):

    print("\nFetching live NIFTY option chain...")

    response = client.optionchain({
        "symbol": CONFIG.underlying,
        "timestamp": "",
        "strikecount": 10,
        "greeks": "0"
    })

    if not isinstance(response, dict):
        raise RuntimeError("Invalid FYERS option-chain response.")

    if response.get("s") != "ok":
        raise RuntimeError(
            f"FYERS option-chain error: {response}"
        )

    data = response.get("data", {})

    expiry_data = data.get("expiryData", [])
    options_chain = data.get("optionsChain", [])

    if not expiry_data or not options_chain:
        raise RuntimeError("Option chain or expiry data is empty.")

    # --------------------------------------------------------
    # 1. Find underlying spot price
    # --------------------------------------------------------

    index_rows = [
        row for row in options_chain
        if row.get("symbol") == CONFIG.underlying
        and row.get("option_type") == ""
    ]

    if not index_rows:
        raise RuntimeError("Underlying index row not found.")

    spot = float(index_rows[0]["ltp"])

    if spot <= 0:
        raise RuntimeError("Invalid NIFTY spot price.")

    # --------------------------------------------------------
    # 2. Select nearest eligible expiry
    # --------------------------------------------------------

    today = datetime.now(IST).date()

    eligible_expiries = []

    for expiry in expiry_data:

        expiry_date = datetime.strptime(
            expiry["date"],
            "%d-%m-%Y"
        ).date()

        if expiry_date >= today:
            eligible_expiries.append(
                (expiry_date, expiry)
            )

    if not eligible_expiries:
        raise RuntimeError("No eligible NIFTY expiry found.")

    selected_expiry_date, selected_expiry = min(
        eligible_expiries,
        key=lambda item: item[0]
    )

    # --------------------------------------------------------
    # 3. Fetch the explicitly selected expiry
    # --------------------------------------------------------

    response = client.optionchain({
        "symbol": CONFIG.underlying,
        "timestamp": str(selected_expiry["expiry"]),
        "strikecount": 10,
        "greeks": "0"
    })

    if (
        not isinstance(response, dict)
        or response.get("s") != "ok"
    ):
        raise RuntimeError(
            f"Could not fetch selected expiry: {response}"
        )

    options_chain = response.get(
        "data", {}
    ).get("optionsChain", [])

    if not options_chain:
        raise RuntimeError(
            "No contracts returned for selected expiry."
        )

    # --------------------------------------------------------
    # 4. Find complete CE + PE pairs within ATM range
    # --------------------------------------------------------

    contracts = {}

    for row in options_chain:

        option_type = row.get("option_type")

        if option_type not in ("CE", "PE"):
            continue

        strike = float(row["strike_price"])

        distance = abs(strike - spot)

        if distance > CONFIG.max_atm_distance:
            continue

        symbol = row.get("symbol")

        if not symbol:
            continue

        contracts.setdefault(strike, {})[
            option_type
        ] = symbol

    complete_pairs = []

    for strike, pair in contracts.items():

        if "CE" not in pair or "PE" not in pair:
            continue

        complete_pairs.append({
            "strike": strike,
            "distance": abs(strike - spot),
            "ce_symbol": pair["CE"],
            "pe_symbol": pair["PE"]
        })

    if not complete_pairs:
        raise RuntimeError(
            "No complete CE/PE pair found within "
            f"{CONFIG.max_atm_distance} points of spot."
        )

    # Closest strike first; lower strike wins a tie.
    selected = min(
        complete_pairs,
        key=lambda item: (
            item["distance"],
            item["strike"]
        )
    )

    result = {
        "underlying": CONFIG.underlying,
        "spot": spot,
        "expiry": selected_expiry_date.isoformat(),
        "expiry_timestamp": selected_expiry["expiry"],
        "strike": selected["strike"],
        "distance": selected["distance"],
        "ce_symbol": selected["ce_symbol"],
        "pe_symbol": selected["pe_symbol"]
    }

    print("\n" + "=" * 55)
    print("LIVE ATM OPTION PAIR SELECTED")
    print("=" * 55)
    print("Spot:", result["spot"])
    print("Expiry:", result["expiry"])
    print("Strike:", result["strike"])
    print("Distance from ATM:", result["distance"])
    print("CE:", result["ce_symbol"])
    print("PE:", result["pe_symbol"])
    print("=" * 55)

    return result



# ============================================================
# BLOCK 53 — START LIVE DATA PIPELINE
# ============================================================

import time


if __name__ == "__main__":

    print("=" * 60)
    print("NIFTY LIVE DATA PIPELINE")
    print("=" * 60)

    token_manager = FyersTokenManager()

    config = token_manager.ensure_valid_token()

    client = config.create_client()

    selected = get_live_atm_option_pair(client)

    manager = create_live_manager(
        ce_symbol=selected["ce_symbol"],
        pe_symbol=selected["pe_symbol"],
        token_manager=token_manager
    )

    try:

        print("\nStarting live data pipeline...")

        manager.start()

        # ====================================================
        # BLOCK 58 — CONNECT EMA ENGINE TO LIVE DATA
        # ====================================================

        print("\nPreparing historical data for EMA engine...")

        with manager.lock:

            ce_history = manager.get_history(selected["ce_symbol"])
            pe_history = manager.get_history(selected["pe_symbol"])

            print("CE historical candles:", len(ce_history))
            print("PE historical candles:", len(pe_history))

            # Initialize EMA using paired historical candles.
            EMA_ENGINE.seed(
                ce_history=ce_history,
                pe_history=pe_history,
                ce_symbol=selected["ce_symbol"],
                pe_symbol=selected["pe_symbol"]
            )

            # Enable processing of completed live candles.
            manager.completed_candle_callback = on_completed_candles

        print("\nEMA STRATEGY CONNECTED")
        print("EMA 5:", CONFIG.ema_fast)
        print("EMA 20:", CONFIG.ema_slow)
        print("Automated orders: DISABLED")

        print("\nLIVE SIGNAL GENERATOR ACTIVE")
        print("Waiting for completed 3-minute candles...")
        print("Press CTRL+C to stop.")

        while manager.running:
            time.sleep(1)
    except KeyboardInterrupt:

        print("\nStopping live data pipeline...")

        manager.stop()

        print("Live data pipeline stopped.")

    except Exception as error:

        print("\nLIVE PIPELINE ERROR:")
        print(repr(error))

        manager.stop()

        raise
