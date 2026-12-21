
# ============================================================
# CASH MARKET HIGH VOLUME — LIVE STRATEGY
# ============================================================
#
# Strategy:
#   - Five NSE cash-market stocks
#   - 60-minute completed candles
#   - Historical lookback: 7 trading sessions
#   - Compare volume with the same hourly slot
#   - High volume = Current volume >= 3x average volume
#
# Execution:
#   - Alerts only
#   - No automatic broker orders
#
# ============================================================

from pathlib import Path
from dataclasses import dataclass
from zoneinfo import ZoneInfo
from collections import defaultdict
import sys
import time

import pandas as pd


# ============================================================
# PROJECT SETUP
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from LIVE.historical_live_manager import HistoricalLiveManager
from BROKER.FYERS.token_manager import FyersTokenManager


# ============================================================
# BLOCK 1 — CONFIGURATION
# ============================================================

IST = ZoneInfo("Asia/Kolkata")


@dataclass
class StrategyConfig:

    symbols: tuple = (
        "NSE:RELIANCE-EQ",
        "NSE:HDFCBANK-EQ",
        "NSE:ICICIBANK-EQ",
        "NSE:SBIN-EQ",
        "NSE:INFY-EQ",
    )

    timeframe_minutes: int = 60

    historical_sessions: int = 7

    # Calendar-day buffer to obtain at least 7 trading sessions.
    manager_historical_days: int = 21

    volume_multiplier: float = 3.0

    timezone: str = "Asia/Kolkata"

    alerts_only: bool = True


CONFIG = StrategyConfig()


DATA_DIR = (
    PROJECT_ROOT
    / "DATABASE"
    / "historical_data"
)

VOLUME_CSV_PATH = (
    DATA_DIR
    / "CASH_MARKET_HIGH_VOLUME_60MIN.csv"
)


# ============================================================
# BLOCK 2 — CSV STORAGE
# ============================================================

def update_volume_csv(rows):

    if not rows:
        return

    columns = [
        "timestamp",
        "symbol",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "average_volume",
        "volume_ratio",
        "signal",
    ]

    new_rows = pd.DataFrame(rows).reindex(
        columns=columns
    )

    new_rows["timestamp"] = pd.to_datetime(
        new_rows["timestamp"],
        utc=True
    ).dt.tz_convert(IST)

    VOLUME_CSV_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    if (
        VOLUME_CSV_PATH.exists()
        and VOLUME_CSV_PATH.stat().st_size > 0
    ):

        existing = pd.read_csv(VOLUME_CSV_PATH)

        existing["timestamp"] = pd.to_datetime(
            existing["timestamp"],
            utc=True
        ).dt.tz_convert(IST)

        combined = pd.concat(
            [existing, new_rows],
            ignore_index=True
        )

    else:

        combined = new_rows

    combined = (
        combined
        .drop_duplicates(
            subset=["symbol", "timestamp"],
            keep="last"
        )
        .sort_values(["symbol", "timestamp"])
        .reset_index(drop=True)
    )

    combined.to_csv(
        VOLUME_CSV_PATH,
        index=False
    )


# ============================================================
# BLOCK 3 — VOLUME SIGNAL ENGINE
# ============================================================

class HighVolumeSignalEngine:

    def __init__(self, config=CONFIG):

        self.config = config

        # Historical volume observations:
        # {symbol: {slot: [(date, volume), ...]}}
        self.history = defaultdict(
            lambda: defaultdict(list)
        )

        self.last_timestamp = {}

        self.processed_candles = 0

    # --------------------------------------------------------
    # GET HOURLY SLOT
    # --------------------------------------------------------

    @staticmethod
    def get_slot(timestamp):

        timestamp = pd.to_datetime(
            timestamp,
            utc=True
        ).tz_convert(IST)

        return (
            timestamp.hour,
            timestamp.minute
        )

    # --------------------------------------------------------
    # SEED HISTORICAL VOLUME
    # --------------------------------------------------------

    def seed(self, histories):

        print("\nSEEDING HISTORICAL VOLUME DATA")

        for symbol, frame in histories.items():

            if frame is None or frame.empty:
                raise ValueError(
                    f"No historical data available for {symbol}"
                )

            required = {
                "timestamp",
                "volume"
            }

            missing = required - set(frame.columns)

            if missing:
                raise ValueError(
                    f"{symbol} history missing columns: {missing}"
                )

            data = frame.copy()

            data["timestamp"] = pd.to_datetime(
                data["timestamp"],
                utc=True
            ).dt.tz_convert(IST)

            data["volume"] = pd.to_numeric(
                data["volume"],
                errors="coerce"
            )

            data = data.dropna(
                subset=["timestamp", "volume"]
            )

            data = data.sort_values("timestamp")

            # Exclude today's candles from historical baseline.
            today = pd.Timestamp.now(tz=IST).date()

            data = data[
                data["timestamp"].dt.date < today
            ].copy()

            data["session_date"] = (
                data["timestamp"].dt.date
            )

            data["slot"] = data["timestamp"].apply(
                self.get_slot
            )

            # Keep only the latest 7 trading sessions
            # independently for each hourly slot.
            for slot, slot_data in data.groupby("slot"):

                slot_data = slot_data.sort_values(
                    "timestamp"
                )

                latest_sessions = sorted(
                    slot_data["session_date"].unique()
                )[-self.config.historical_sessions:]

                slot_data = slot_data[
                    slot_data["session_date"].isin(
                        latest_sessions
                    )
                ]

                observations = []

                for row in slot_data.itertuples():

                    observations.append(
                        (
                            row.session_date,
                            float(row.volume)
                        )
                    )

                self.history[symbol][slot] = observations

            print(
                f"{symbol}: "
                f"{len(data)} historical candles loaded"
            )

        print("\nHISTORICAL VOLUME ENGINE READY")

    # --------------------------------------------------------
    # PROCESS COMPLETED LIVE CANDLES
    # --------------------------------------------------------

    def on_completed_candles(self, candles):

        if not candles:
            return []

        results = []

        for candle in candles:

            symbol = candle.get("symbol")

            if symbol not in self.config.symbols:
                continue

            required = [
                "timestamp",
                "volume"
            ]

            if any(
                field not in candle
                for field in required
            ):
                print(
                    f"Invalid candle received for {symbol}: "
                    f"{candle}"
                )
                continue

            timestamp = pd.to_datetime(
                candle["timestamp"],
                utc=True
            )

            # Prevent duplicate processing.
            if (
                symbol in self.last_timestamp
                and timestamp <= self.last_timestamp[symbol]
            ):
                continue

            local_timestamp = timestamp.tz_convert(IST)

            current_date = local_timestamp.date()

            slot = self.get_slot(timestamp)

            current_volume = float(candle["volume"])

            if current_volume < 0:
                continue

            observations = self.history[symbol][slot]

            # Only use observations from previous sessions.
            previous_volumes = [
                volume
                for session_date, volume in observations
                if session_date < current_date
            ]

            if len(previous_volumes) < self.config.historical_sessions:

                print(
                    f"{symbol} | {local_timestamp} | "
                    f"Insufficient historical observations "
                    f"for slot {slot}: {len(previous_volumes)}"
                )

                continue

            average_volume = sum(
                previous_volumes[-self.config.historical_sessions:]
            ) / self.config.historical_sessions

            if average_volume <= 0:
                continue

            volume_ratio = (
                current_volume / average_volume
            )

            signal = (
                "HIGH_VOLUME"
                if volume_ratio >= self.config.volume_multiplier
                else None
            )

            result = {
                "timestamp": timestamp,
                "symbol": symbol,
                "open": candle.get("open"),
                "high": candle.get("high"),
                "low": candle.get("low"),
                "close": candle.get("close"),
                "volume": current_volume,
                "average_volume": average_volume,
                "volume_ratio": volume_ratio,
                "signal": signal,
            }

            results.append(result)

            self.last_timestamp[symbol] = timestamp

            # Add the current observation only after calculating
            # the baseline, so it cannot affect its own average.
            observations.append(
                (current_date, current_volume)
            )

            # Retain only the latest 7 session observations.
            self.history[symbol][slot] = [
                item
                for item in observations
                if item[0] >= current_date
                or item[0] < current_date
            ][-self.config.historical_sessions:]

            self.processed_candles += 1

        return results


# ============================================================
# BLOCK 4 — GLOBAL SIGNAL ENGINE
# ============================================================

VOLUME_ENGINE = HighVolumeSignalEngine(CONFIG)


# ============================================================
# BLOCK 5 — LIVE COMPLETED CANDLE CALLBACK
# ============================================================

def on_completed_candles(candles):

    if not candles:
        return

    completed = VOLUME_ENGINE.on_completed_candles(
        candles
    )

    if not completed:
        return

    update_volume_csv(completed)

    for candle in completed:

        local_time = (
            candle["timestamp"]
            .to_pydatetime()
            .astimezone(IST)
        )

        print("\n" + "=" * 60)

        print(
            f"CASH MARKET VOLUME MONITOR | "
            f"{local_time:%Y-%m-%d %H:%M}"
        )

        print("=" * 60)

        print("Symbol:", candle["symbol"])

        print(
            "Current Volume:",
            f"{candle['volume']:,.0f}"
        )

        print(
            "Average Volume:",
            f"{candle['average_volume']:,.0f}"
        )

        print(
            "Volume Ratio:",
            f"{candle['volume_ratio']:.2f}x"
        )

        if candle["signal"] == "HIGH_VOLUME":

            print("\n*** HIGH VOLUME SIGNAL ***")

            print(
                f"Current volume is "
                f"{candle['volume_ratio']:.2f} times "
                f"the historical average."
            )

            print("ACTION: HIGH VOLUME ALERT")

        else:

            print("Signal: NO SIGNAL")

        print("=" * 60)


# ============================================================
# BLOCK 6 — CREATE LIVE DATA MANAGER
# ============================================================

def create_live_manager(token_manager=None):

    manager = HistoricalLiveManager(
        symbols=list(CONFIG.symbols),

        timeframe_minutes=CONFIG.timeframe_minutes,

        historical_days=CONFIG.manager_historical_days,

        data_dir=DATA_DIR,

        token_manager=token_manager,

        completed_candle_callback=None
    )

    print("\n" + "=" * 55)
    print("CASH MARKET LIVE DATA MANAGER CONFIGURED")
    print("=" * 55)

    print("Symbols:", CONFIG.symbols)

    print(
        "Timeframe:",
        CONFIG.timeframe_minutes,
        "minutes"
    )

    print(
        "Historical lookback:",
        CONFIG.historical_sessions,
        "trading sessions"
    )

    print(
        "Volume multiplier:",
        CONFIG.volume_multiplier
    )

    print("Automated orders: DISABLED")

    return manager


# ============================================================
# BLOCK 7 — START LIVE PIPELINE
# ============================================================

if __name__ == "__main__":

    print("=" * 60)
    print("CASH MARKET HIGH VOLUME LIVE STRATEGY")
    print("=" * 60)

    token_manager = FyersTokenManager()

    token_manager.ensure_valid_token()

    manager = create_live_manager(
        token_manager=token_manager
    )

    try:

        print("\nStarting live data pipeline...")

        manager.start()

        print(
            "\nPreparing historical volume data..."
        )

        
        with manager.lock:

            histories = {}

            # --------------------------------------------------------
            # LOAD HISTORICAL DATA
            # --------------------------------------------------------

            for symbol in CONFIG.symbols:

                history = manager.get_history(symbol)

                histories[symbol] = history

                print(
                    symbol,
                    "historical candles:",
                    len(history)
                )

            # --------------------------------------------------------
            # HISTORICAL TIMESTAMP DIAGNOSTIC
            # --------------------------------------------------------

            print("\n" + "=" * 60)
            print("HISTORICAL TIMESTAMP DIAGNOSTIC")
            print("=" * 60)

            for symbol, history in histories.items():

                print(f"\n{symbol}")
                print("Columns:", history.columns.tolist())

                sample = history.copy()

                sample["timestamp"] = pd.to_datetime(
                    sample["timestamp"],
                    utc=True
                ).dt.tz_convert(IST)

                print(
                    sample[["timestamp", "volume"]]
                    .tail(15)
                    .to_string(index=False)
                )

                print(
                    "\nAvailable time slots:",
                    sorted(
                        sample["timestamp"]
                        .dt.strftime("%H:%M")
                        .unique()
                    )
                )

            # --------------------------------------------------------
            # SEED VOLUME ENGINE
            # --------------------------------------------------------

            VOLUME_ENGINE.seed(histories)

            manager.completed_candle_callback = (
                on_completed_candles
            )

        print("\n" + "=" * 60)
        print("HIGH VOLUME STRATEGY CONNECTED")
        print("=" * 60)

        print("Timeframe: 60 minutes")

        print("Lookback: 7 trading sessions")

        print("Trigger: 3x average volume")

        print("Stocks:", len(CONFIG.symbols))

        print("Automated orders: DISABLED")

        print("\nLIVE SIGNAL GENERATOR ACTIVE")

        print("Waiting for completed 60-minute candles...")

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
