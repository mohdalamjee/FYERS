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

# NSE regular session anchor. Keep this aligned with
# LIVE/candle_generator.py.
NSE_SESSION_START = "09:15"



FO_CSV_PATH = (
    PROJECT_ROOT
    / "DATABASE"
    / "historical_data"
    / "basket"
    / "f_o.csv"
)


def load_symbols():
    """Load NSE cash-market symbols from the F&O universe CSV."""

    if not FO_CSV_PATH.exists():
        raise FileNotFoundError(
            f"F&O symbol file not found: {FO_CSV_PATH}"
        )

    df = pd.read_csv(
        FO_CSV_PATH,
        usecols=["SYMBOL"],
        dtype={"SYMBOL": "string"}
    )

    symbols = (
        df["SYMBOL"]
        .dropna()
        .astype("string")
        .str.strip()
        .str.upper()
    )

    symbols = symbols[symbols.ne("")].drop_duplicates()

    # Convert RELIANCE -> NSE:RELIANCE-EQ.
    # Also tolerate rows that are already in FYERS symbol format.
    fyers_symbols = []

    for symbol in symbols:
        if symbol.startswith("NSE:") and symbol.endswith("-EQ"):
            fyers_symbol = symbol
        else:
            fyers_symbol = f"NSE:{symbol}-EQ"

        if fyers_symbol not in fyers_symbols:
            fyers_symbols.append(fyers_symbol)

    if not fyers_symbols:
        raise ValueError(
            f"No valid symbols found in {FO_CSV_PATH}"
        )

    print(f"Loaded {len(fyers_symbols)} symbols from {FO_CSV_PATH.name}")

    return tuple(fyers_symbols)


@dataclass
class StrategyConfig:

    symbols: tuple

    # Change these values here; dependent paths, manager settings,
    # slot matching and console messages update automatically.
    timeframe_minutes: int = 5  # Set to 15, 30, 60, etc.
    historical_sessions: int = 7
    manager_historical_days: int = 25
    volume_multiplier: float = 3.0
    timezone: str = "Asia/Kolkata"
    alerts_only: bool = True

    # Increment when candle construction/alignment logic changes.
    cache_version: str = "nse_session_v2"

    def validate(self):
        if not isinstance(self.timeframe_minutes, int) or self.timeframe_minutes <= 0:
            raise ValueError("timeframe_minutes must be a positive integer.")
        if self.historical_sessions <= 0:
            raise ValueError("historical_sessions must be greater than zero.")
        if self.manager_historical_days <= 0:
            raise ValueError("manager_historical_days must be greater than zero.")
        if self.volume_multiplier <= 0:
            raise ValueError("volume_multiplier must be greater than zero.")
        try:
            ZoneInfo(self.timezone)
        except Exception as exc:
            raise ValueError(f"Invalid timezone: {self.timezone}") from exc


CONFIG = StrategyConfig(
    symbols=load_symbols()
)
CONFIG.validate()

TZ = ZoneInfo(CONFIG.timezone)

DATA_DIR = (
    PROJECT_ROOT
    / "DATABASE"
    / "historical_data"
)

# Keep cache folders separate by timeframe, historical request window,
# session anchor and cache version. Changing these settings cannot
# silently reuse candles generated with another configuration.
CACHE_DIR = (
    DATA_DIR
    / "live_strategy_cache"
    / f"{CONFIG.cache_version}_{CONFIG.timeframe_minutes}min_"
      f"{CONFIG.manager_historical_days}days_0915"
)

VOLUME_CSV_PATH = (
    DATA_DIR
    / (
        f"CASH_MARKET_HIGH_VOLUME_{CONFIG.timeframe_minutes}MIN_"
        f"{CONFIG.historical_sessions}SESSIONS_"
        f"{CONFIG.volume_multiplier:g}X.csv"
    )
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
    ).dt.tz_convert(TZ)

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
        ).dt.tz_convert(TZ)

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
        self.timezone = ZoneInfo(config.timezone)

        # Historical volume observations:
        # {symbol: {slot: [(date, volume), ...]}}
        self.history = defaultdict(
            lambda: defaultdict(list)
        )

        self.last_timestamp = {}

        self.processed_candles = 0

    # --------------------------------------------------------
    # GET TIMEFRAME SLOT
    # --------------------------------------------------------

    def get_slot(self, timestamp):
        # Candle timestamps represent the start of each completed
        # candle. Exact slot matching is therefore timeframe-aware.
        timestamp = pd.to_datetime(timestamp, utc=True).tz_convert(self.timezone)
        return timestamp.hour, timestamp.minute

    # --------------------------------------------------------
    # SEED HISTORICAL VOLUME
    # --------------------------------------------------------

    def seed(self, histories):

        print("\nSEEDING HISTORICAL VOLUME DATA")

        for symbol, frame in histories.items():

            if frame is None or frame.empty:
                print(
                    f"WARNING: No historical data for {symbol}; "
                    "this symbol will be skipped until valid history is available."
                )
                continue

            required = {
                "timestamp",
                "volume"
            }

            missing = required - set(frame.columns)

            if missing:
                print(
                    f"WARNING: {symbol} history is missing columns "
                    f"{sorted(missing)}; skipping this symbol."
                )
                continue

            data = frame.copy()

            data["timestamp"] = pd.to_datetime(
                data["timestamp"],
                utc=True
            ).dt.tz_convert(TZ)

            data["volume"] = pd.to_numeric(
                data["volume"],
                errors="coerce"
            )

            data = data.dropna(
                subset=["timestamp", "volume"]
            )

            data = data.sort_values("timestamp")

            # Exclude today's candles from the historical baseline.
            today = pd.Timestamp.now(tz=self.timezone).date()

            data = data[
                data["timestamp"].dt.date < today
            ].copy()

            data["session_date"] = (
                data["timestamp"].dt.date
            )

            data["slot"] = data["timestamp"].apply(
                self.get_slot
            )

            # Keep only the latest configured trading sessions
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

    def seed_symbol(self, symbol, frame):
        """Seed one symbol when deferred historical data becomes available."""
        if frame is None or frame.empty:
            print(f"{symbol}: cannot seed volume baseline; history is empty.")
            return

        print(f"\nAdding historical volume baseline for {symbol}...")
        self.seed({symbol: frame})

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

            local_timestamp = timestamp.tz_convert(self.timezone)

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

            # Retain only the latest configured session observations.
            self.history[symbol][slot] = observations[
                -self.config.historical_sessions:
            ]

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
            .astimezone(TZ)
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

        data_dir=CACHE_DIR,

        token_manager=token_manager,

        completed_candle_callback=None
    )

    print("\n" + "=" * 55)
    print("CASH MARKET LIVE DATA MANAGER CONFIGURED")
    print("=" * 55)

    print("Total symbols:", len(CONFIG.symbols))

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

    print("Historical cache directory:", CACHE_DIR)
    print("Signal CSV:", VOLUME_CSV_PATH.name)
    print("Session anchor:", NSE_SESSION_START, CONFIG.timezone)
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

    # Called by HistoricalLiveManager when a deferred symbol is
    # successfully initialized by its background retry worker.
    manager.historical_symbol_callback = VOLUME_ENGINE.seed_symbol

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

            # Show detailed timestamp diagnostics for only the first
            # five symbols to avoid flooding the console for 236 stocks.
            for symbol, history in list(histories.items())[:5]:

                if history is None or history.empty:
                    print(f"\n{symbol}: no historical data")
                    continue

                print(f"\n{symbol}")
                print("Columns:", history.columns.tolist())

                sample = history.copy()

                sample["timestamp"] = pd.to_datetime(
                    sample["timestamp"],
                    utc=True
                ).dt.tz_convert(TZ)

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

        print(f"Timeframe: {CONFIG.timeframe_minutes} minutes")

        print(
            "Lookback:",
            CONFIG.historical_sessions,
            "trading sessions"
        )

        print(
            f"Trigger: {CONFIG.volume_multiplier:g}x average volume"
        )

        print("Stocks in universe:", len(CONFIG.symbols))
        print("Stocks initialized:", len(manager.initialized_symbols))
        print("Stocks pending history:", len(manager.pending_historical_symbols))

        print("Automated orders: DISABLED")

        print("\nLIVE SIGNAL GENERATOR ACTIVE")

        print(
            f"Waiting for completed {CONFIG.timeframe_minutes}-minute candles..."
        )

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
