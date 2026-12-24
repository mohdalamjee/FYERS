"""
NSE CASH MARKET HIGH-VOLUME STRATEGY
Historical API polling mode (WebSocket muted/off).

- Fetches fresh historical candles from FYERS at startup to seed rolling volume.
- Polls FYERS historical API after each 5-minute candle closes.
- Processes only completed NSE session candles (09:15 through 15:25 starts).
- Uses the previous 20 completed candles per symbol as the volume baseline.
- No WebSocket is started and no automated orders are placed.
"""

from __future__ import annotations

from pathlib import Path
from datetime import time as clock_time, timedelta
from dataclasses import dataclass
from collections import defaultdict
from zoneinfo import ZoneInfo
import sys
import time
import math
import threading
import os

import pandas as pd


# ============================================================
# PROJECT SETUP
# ============================================================

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from BROKER.FYERS.historical_data import FyersHistoricalData
from BROKER.FYERS.token_manager import FyersTokenManager


# ============================================================
# BLOCK 1 — CONFIGURATION
# ============================================================

NSE_SESSION_START = clock_time(9, 15)
NSE_SESSION_END = clock_time(15, 30)
TIMEZONE = "Asia/Kolkata"
TZ = ZoneInfo(TIMEZONE)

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
        raise FileNotFoundError(f"F&O symbol file not found: {FO_CSV_PATH}")

    frame = pd.read_csv(
        FO_CSV_PATH,
        usecols=["SYMBOL"],
        dtype={"SYMBOL": "string"},
    )

    values = (
        frame["SYMBOL"]
        .dropna()
        .astype("string")
        .str.strip()
        .str.upper()
    )
    values = values[values.ne("")].drop_duplicates()

    symbols = []
    for value in values:
        symbol = (
            value
            if value.startswith("NSE:") and value.endswith("-EQ")
            else f"NSE:{value}-EQ"
        )
        if symbol not in symbols:
            symbols.append(symbol)

    if not symbols:
        raise ValueError(f"No valid symbols found in {FO_CSV_PATH}")

    print(f"Loaded {len(symbols)} symbols from {FO_CSV_PATH.name}")
    return tuple(symbols)


@dataclass
class StrategyConfig:
    symbols: tuple
    timeframe_minutes: int = 5
    rolling_window: int = 20
    historical_seed_days: int = 25
    volume_multiplier: float = 3.0
    timezone: str = TIMEZONE

    # Conservative request pacing. 6 requests/sec = at most 360/minute.
    requests_per_second: float = 6.0

    # Wait a few seconds after each 5-minute boundary so FYERS can publish
    # the completed candle.
    candle_close_grace_seconds: int = 8

    # Delay between polling cycles if the previous cycle took longer.
    cycle_retry_seconds: int = 10

    def validate(self):
        if self.timeframe_minutes <= 0:
            raise ValueError("timeframe_minutes must be positive.")
        if self.rolling_window <= 0:
            raise ValueError("rolling_window must be positive.")
        if self.historical_seed_days <= 0:
            raise ValueError("historical_seed_days must be positive.")
        if self.volume_multiplier <= 0:
            raise ValueError("volume_multiplier must be positive.")
        if self.requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive.")
        ZoneInfo(self.timezone)


CONFIG = StrategyConfig(symbols=load_symbols())
CONFIG.validate()

# WebSocket is intentionally muted. No live client is created or started.
ENABLE_WEBSOCKET = True

VOLUME_CSV_PATH = (
    SCRIPT_DIR
    / f"CASH_MARKET_HIGH_VOLUME_{CONFIG.timeframe_minutes}MIN_"
      f"ROLLING{CONFIG.rolling_window}_{CONFIG.volume_multiplier:g}X.csv"
)
HISTORICAL_EXPORT_PATH = SCRIPT_DIR / "fresh_historical_snapshot.csv"
ROLLING_AUDIT_PATH = SCRIPT_DIR / "rolling20_calculation_audit.csv"


# ============================================================
# BLOCK 2 — OUTPUT STORAGE
# ============================================================

def update_volume_csv(rows):
    if not rows:
        return

    columns = [
        "timestamp", "symbol", "open", "high", "low", "close",
        "volume", "average_volume", "volume_ratio", "signal",
    ]
    new_rows = pd.DataFrame(rows).reindex(columns=columns)
    new_rows["timestamp"] = pd.to_datetime(
        new_rows["timestamp"], utc=True
    ).dt.tz_convert(TZ)

    if VOLUME_CSV_PATH.exists() and VOLUME_CSV_PATH.stat().st_size > 0:
        existing = pd.read_csv(VOLUME_CSV_PATH)
        existing["timestamp"] = pd.to_datetime(
            existing["timestamp"], utc=True
        ).dt.tz_convert(TZ)
        combined = pd.concat([existing, new_rows], ignore_index=True)
    else:
        combined = new_rows

    combined = (
        combined.drop_duplicates(
            subset=["symbol", "timestamp"], keep="last"
        )
        .sort_values(["symbol", "timestamp"])
        .reset_index(drop=True)
    )
    combined.to_csv(VOLUME_CSV_PATH, index=False)


def write_historical_snapshot(histories):
    frames = [
        frame.assign(symbol=symbol)
        for symbol, frame in histories.items()
        if frame is not None and not frame.empty
    ]
    if not frames:
        return

    combined = pd.concat(frames, ignore_index=True)
    combined["timestamp"] = pd.to_datetime(
        combined["timestamp"], utc=True, errors="coerce"
    ).dt.tz_convert(TZ)
    combined = (
        combined.dropna(subset=["timestamp"])
        .drop_duplicates(["symbol", "timestamp"], keep="last")
        .sort_values(["symbol", "timestamp"])
        .reset_index(drop=True)
    )
    combined.to_csv(HISTORICAL_EXPORT_PATH, index=False)
    print(
        f"Fresh historical seed snapshot written: {HISTORICAL_EXPORT_PATH} "
        f"({len(combined):,} rows)"
    )


# ============================================================
# BLOCK 3 — ROLLING VOLUME SIGNAL ENGINE
# ============================================================

class HighVolumeSignalEngine:
    def __init__(self, config=CONFIG):
        self.config = config
        self.timezone = ZoneInfo(config.timezone)
        self.history = defaultdict(list)
        self.last_timestamp = {}
        self.processed_candles = 0
        self.lock = threading.RLock()

    def _normalise_history(self, frame):
        data = frame[["timestamp", "volume"]].copy()
        data["timestamp"] = pd.to_datetime(
            data["timestamp"], utc=True, errors="coerce"
        )
        data["volume"] = pd.to_numeric(data["volume"], errors="coerce")
        data = data.dropna(subset=["timestamp", "volume"])
        data = data[data["volume"] >= 0]
        data = (
            data.drop_duplicates(subset=["timestamp"], keep="last")
            .sort_values("timestamp")
        )
        return [
            (row.timestamp, float(row.volume))
            for row in data.itertuples(index=False)
        ]

    def seed(self, histories):
        print("\nSEEDING ROLLING VOLUME ENGINE FROM FRESH FYERS HISTORY")
        with self.lock:
            for symbol, frame in histories.items():
                if frame is None or frame.empty:
                    print(f"WARNING: No historical data for {symbol}.")
                    continue

                incoming = self._normalise_history(frame)
                self.history[symbol] = incoming[-self.config.rolling_window:]
                if self.history[symbol]:
                    self.last_timestamp[symbol] = self.history[symbol][-1][0]

                print(
                    f"{symbol}: fetched={len(incoming)}; "
                    f"seeded={len(self.history[symbol])}/"
                    f"{self.config.rolling_window}; "
                    f"latest={self.last_timestamp.get(symbol)}"
                )
        print("ROLLING VOLUME ENGINE READY")

    def on_completed_candles(self, candles):
        if not candles:
            return []

        results = []
        ordered = sorted(
            candles,
            key=lambda item: pd.to_datetime(item["timestamp"], utc=True),
        )

        with self.lock:
            for candle in ordered:
                symbol = candle.get("symbol")
                if symbol not in self.config.symbols:
                    continue
                if candle.get("timestamp") is None or candle.get("volume") is None:
                    continue

                timestamp = pd.to_datetime(candle["timestamp"], utc=True)
                local = timestamp.tz_convert(self.timezone)
                if not (NSE_SESSION_START <= local.time() < NSE_SESSION_END):
                    continue

                current_volume = float(candle["volume"])
                if not math.isfinite(current_volume) or current_volume < 0:
                    continue

                previous_timestamp = self.last_timestamp.get(symbol)
                if previous_timestamp is not None and timestamp <= previous_timestamp:
                    continue

                observations = self.history[symbol]
                baseline = observations[-self.config.rolling_window:]

                if len(baseline) < self.config.rolling_window:
                    print(
                        f"{symbol} | {local} | WARMING WINDOW "
                        f"{len(baseline)}/{self.config.rolling_window}"
                    )
                    observations.append((timestamp, current_volume))
                    self.history[symbol] = observations[-self.config.rolling_window:]
                    self.last_timestamp[symbol] = timestamp
                    continue

                baseline_volumes = [volume for _, volume in baseline]
                average_volume = sum(baseline_volumes) / len(baseline_volumes)


                if average_volume <= 0:
                    observations.append((timestamp, current_volume))
                    self.history[symbol] = observations[-self.config.rolling_window:]
                    self.last_timestamp[symbol] = timestamp
                    continue

                volume_ratio = current_volume / average_volume

                signal = (
                    "HIGH_VOLUME"
                    if volume_ratio >= self.config.volume_multiplier
                    else None
                )

                audit_rows = []
                for position, (history_ts, history_volume) in enumerate(
                    baseline, start=1
                ):
                    audit_rows.append({
                        "symbol": symbol,
                        "current_timestamp": local,
                        "current_volume": current_volume,
                        "window_position_oldest_to_newest": position,
                        "historical_timestamp": history_ts.tz_convert(self.timezone),
                        "historical_volume": history_volume,
                        "baseline_count": len(baseline),
                        "baseline_sum": sum(baseline_volumes),
                        "calculated_average": average_volume,
                        "volume_ratio": volume_ratio,
                    })

                audit_df = pd.DataFrame(audit_rows)
                audit_df.to_csv(
                    ROLLING_AUDIT_PATH,
                    mode="a",
                    header=not ROLLING_AUDIT_PATH.exists(),
                    index=False,
                )

                results.append({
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
                })

                # Add the current candle only after calculating its baseline.
                observations.append((timestamp, current_volume))
                self.history[symbol] = observations[-self.config.rolling_window:]
                self.last_timestamp[symbol] = timestamp
                self.processed_candles += 1

        return results


# ============================================================
# BLOCK 4 — HISTORICAL API POLLER (WEBSOCKET MUTED)
# ============================================================

class HistoricalPollingDataSource:
    """
    Fetches OHLCV directly from FYERS historical API.

    The downloader is called with save=False, so old Parquet files are
    neither read nor used as input. Historical snapshots are held in memory.
    """

    def __init__(self, downloader, config=CONFIG):
        self.downloader = downloader
        self.config = config
        self._last_request_time = 0.0

    def _pace_request(self):
        minimum_gap = 1.0 / self.config.requests_per_second
        elapsed = time.monotonic() - self._last_request_time
        if elapsed < minimum_gap:
            time.sleep(minimum_gap - elapsed)
        self._last_request_time = time.monotonic()

    @staticmethod
    def _completed_session_candles(frame, now):
        if frame is None or frame.empty:
            return pd.DataFrame()

        data = frame.copy()
        data["timestamp"] = pd.to_datetime(
            data["timestamp"], utc=True, errors="coerce"
        )
        data["volume"] = pd.to_numeric(data["volume"], errors="coerce")
        data = data.dropna(subset=["timestamp", "volume"])

        local = data["timestamp"].dt.tz_convert(TZ)
        minute_of_day = local.dt.hour * 60 + local.dt.minute
        start_minute = 9 * 60 + 15
        end_minute = 15 * 60 + 30

        data = data[
            (minute_of_day >= start_minute)
            & (minute_of_day < end_minute)
        ].copy()

        # Candle timestamp is its START. It is complete only when
        # timestamp + timeframe <= current time.
        now_utc = pd.Timestamp(now).tz_convert("UTC")
        candle_end = (
            pd.to_datetime(data["timestamp"], utc=True)
            + pd.Timedelta(minutes=CONFIG.timeframe_minutes)
        )
        data = data[candle_end <= now_utc]

        return (
            data.drop_duplicates(["timestamp"], keep="last")
            .sort_values("timestamp")
            .reset_index(drop=True)
        )

    def fetch_symbol(self, symbol, start_date, end_date, now):
        self._pace_request()
        frame = self.downloader.get_history(
            symbol=symbol,
            resolution=str(self.config.timeframe_minutes),
            start_date=start_date,
            end_date=end_date,
            save=False,
            session_only=True,
        )
        return self._completed_session_candles(frame, now)

    def fetch_all(self, start_date, end_date, now):
        histories = {}
        failures = []

        for index, symbol in enumerate(self.config.symbols, start=1):
            try:
                frame = self.fetch_symbol(
                    symbol=symbol,
                    start_date=start_date,
                    end_date=end_date,
                    now=now,
                )
                histories[symbol] = frame
                print(
                    f"\rHistorical fetch {index}/{len(self.config.symbols)} "
                    f"| {symbol} | {len(frame)} completed candles",
                    end="",
                    flush=True,
                )
            except Exception as error:
                failures.append((symbol, repr(error)))
                print(f"\nHistorical fetch failed for {symbol}: {error!r}")

        print()
        if failures:
            print(f"Fetch failures this cycle: {len(failures)}")
        return histories, failures


# ============================================================
# BLOCK 5 — SIGNAL OUTPUT
# ============================================================

def handle_signal_rows(rows):
    if not rows:
        return

    update_volume_csv(rows)

    for candle in rows:
        local = candle["timestamp"].to_pydatetime().astimezone(TZ)
        print("\n" + "=" * 60)
        print(f"CASH MARKET VOLUME MONITOR | {local:%Y-%m-%d %H:%M}")
        print("=" * 60)
        print("Symbol:", candle["symbol"])
        print("Current Volume:", f"{candle['volume']:,.0f}")
        print("Average Volume:", f"{candle['average_volume']:,.0f}")
        print("Volume Ratio:", f"{candle['volume_ratio']:.2f}x")

        if candle["signal"] == "HIGH_VOLUME":
            print("\n*** HIGH VOLUME SIGNAL ***")
            print("ACTION: HIGH VOLUME ALERT")
        else:
            print("Signal: NO SIGNAL")
        print("=" * 60)


# ============================================================
# BLOCK 6 — SCHEDULER
# ============================================================

def next_poll_time(now=None):
    """Next 5-minute boundary plus the configured candle-close grace period."""
    now = now or pd.Timestamp.now(tz=TZ)
    now = now.tz_convert(TZ)

    minute = now.minute
    next_boundary_minute = ((minute // CONFIG.timeframe_minutes) + 1) * CONFIG.timeframe_minutes

    boundary = now.replace(second=0, microsecond=0, nanosecond=0)
    if next_boundary_minute >= 60:
        boundary = boundary.replace(minute=0) + pd.Timedelta(hours=1)
    else:
        boundary = boundary.replace(minute=next_boundary_minute)

    return boundary + pd.Timedelta(seconds=CONFIG.candle_close_grace_seconds)


def wait_until(target):
    while True:
        now = pd.Timestamp.now(tz=TZ)
        remaining = (target - now).total_seconds()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 1.0))


def is_weekday(now):
    return now.weekday() < 5


def is_market_day_session(now):
    return (
        is_weekday(now)
        and NSE_SESSION_START <= now.time() < NSE_SESSION_END
    )


class NSESessionMessages:
    def __init__(self):
        self.open_message_date = None
        self.close_message_date = None

    def check(self):
        now = pd.Timestamp.now(tz=TZ)
        today = now.date()

        if (
            now.time() >= NSE_SESSION_START
            and now.time() < NSE_SESSION_END
            and self.open_message_date != today
        ):
            print("\nMARKET OPEN — ALL THE BEST!")
            self.open_message_date = today

        if (
            now.time() >= NSE_SESSION_END
            and self.close_message_date != today
        ):
            print("\nMARKET IS CLOSED — HAPPY TRADING NEXT DAY!")
            self.close_message_date = today


# ============================================================
# BLOCK 7 — MAIN
# ============================================================

def main():
    print("=" * 65)
    print("CASH MARKET HIGH VOLUME STRATEGY — HISTORICAL POLLING")
    print("=" * 65)
    print("WebSocket:", "ENABLED" if ENABLE_WEBSOCKET else "MUTED / OFF")
    print("Symbols:", len(CONFIG.symbols))
    print("Timeframe:", CONFIG.timeframe_minutes, "minutes")
    print("Baseline:", CONFIG.rolling_window, "previous completed candles")
    print("Trigger:", f"{CONFIG.volume_multiplier:g}x average volume")
    print("Historical request pace:", CONFIG.requests_per_second, "requests/sec")
    print("Automated orders: DISABLED")

    token_manager = FyersTokenManager()
    token_manager.ensure_valid_token()

    downloader = FyersHistoricalData()
    poller = HistoricalPollingDataSource(downloader)
    engine = HighVolumeSignalEngine(CONFIG)
    messages = NSESessionMessages()

    # New run outputs. They are never loaded as input.
    for output_path in (
        VOLUME_CSV_PATH,
        HISTORICAL_EXPORT_PATH,
        ROLLING_AUDIT_PATH,
    ):
        if output_path.exists():
            output_path.unlink()

    today = pd.Timestamp.now(tz=TZ).date()
    seed_start = (
        today - pd.offsets.BDay(CONFIG.historical_seed_days - 1)
    ).date().isoformat()
    today_string = today.isoformat()

    print("\nFetching fresh historical seed data from FYERS...")
    seed_now = pd.Timestamp.now(tz=TZ)
    seed_histories, failures = poller.fetch_all(
        start_date=seed_start,
        end_date=today_string,
        now=seed_now,
    )

    if not seed_histories:
        raise RuntimeError("No historical data was returned by FYERS.")

    write_historical_snapshot(seed_histories)
    engine.seed(seed_histories)

    if failures:
        print(
            f"WARNING: {len(failures)} symbols could not be seeded. "
            "They will be attempted again in the next polling cycle."
        )

    print("\nHISTORICAL POLLING ENGINE READY")
    print("No WebSocket connection has been started.")
    print("Waiting for completed 5-minute candles...")

    # If started mid-session, immediately fetch today's completed candles.
    # The signal engine ignores timestamps already included in its seed.
    while True:
        now = pd.Timestamp.now(tz=TZ)
        messages.check()

        if not is_weekday(now):
            next_day = (now + pd.Timedelta(days=1)).normalize() + pd.Timedelta(hours=9, minutes=15)
            print(f"Weekend/market closed. Next check: {next_day}")
            wait_until(next_day)
            continue

        if now.time() < NSE_SESSION_START:
            next_open = now.normalize() + pd.Timedelta(
                hours=9, minutes=15
            )
            print(f"Pre-market. Waiting until {next_open}.")
            wait_until(next_open)
            continue

        if now.time() >= NSE_SESSION_END:
            messages.check()
            tomorrow = (now + pd.Timedelta(days=1)).normalize() + pd.Timedelta(
                hours=9, minutes=15
            )
            print(f"Market closed. Waiting until next weekday session: {tomorrow}")
            wait_until(tomorrow)
            continue

        target = next_poll_time(now)
        print(f"\nNext historical poll scheduled for {target:%H:%M:%S} IST")
        wait_until(target)

        cycle_now = pd.Timestamp.now(tz=TZ)
        if cycle_now.time() >= NSE_SESSION_END:
            messages.check()
            continue

        cycle_date = cycle_now.date().isoformat()
        print(
            f"\nPolling FYERS historical candles at "
            f"{cycle_now:%Y-%m-%d %H:%M:%S} IST"
        )

        current_histories, cycle_failures = poller.fetch_all(
            start_date=cycle_date,
            end_date=cycle_date,
            now=pd.Timestamp.now(tz=TZ),
        )

        new_candles = []
        for symbol, frame in current_histories.items():
            if frame is None or frame.empty:
                continue
            for row in frame.itertuples(index=False):
                new_candles.append({
                    "timestamp": row.timestamp,
                    "symbol": symbol,
                    "open": getattr(row, "open", None),
                    "high": getattr(row, "high", None),
                    "low": getattr(row, "low", None),
                    "close": getattr(row, "close", None),
                    "volume": row.volume,
                })

        processed = engine.on_completed_candles(new_candles)
        handle_signal_rows(processed)

        print(
            f"Polling cycle complete | fetched symbols: "
            f"{len(current_histories) - len(cycle_failures)}/"
            f"{len(CONFIG.symbols)} | new candles processed: {len(processed)}"
        )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStrategy stopped by user.")
