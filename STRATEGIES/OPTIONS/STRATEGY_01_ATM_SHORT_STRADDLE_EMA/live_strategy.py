# ============================================================
# NIFTY SHORT STRADDLE EMA — MULTI-STRIKE LIVE STRATEGY
# ============================================================
# SCANNING: NIFTY spot + ATM, ATM-50 and ATM+50 straddles
# ENTRY: EMA 5 crosses below EMA 20
# EXIT : EMA 5 crosses above EMA 20
# One active trade at a time. No target / no stop-loss.
# Alerts only; no broker orders are placed.
# ============================================================

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import csv
import json
import sys
import time
import uuid

import pandas as pd

STRATEGY_DIR = Path(__file__).resolve().parent
TRADE_FILE = STRATEGY_DIR / "active_trade.json"
TRADESHEET_FILE = STRATEGY_DIR / "tradesheet.csv"
STRADDLE_CSV_PATH = STRATEGY_DIR / "straddle_candles.csv"

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from LIVE.historical_live_manager_backup import HistoricalLiveManager
from BROKER.FYERS.token_manager import FyersTokenManager

IST = ZoneInfo("Asia/Kolkata")


@dataclass
class StrategyConfig:
    underlying: str = "NSE:NIFTY50-INDEX"
    timeframe_minutes: int = 1
    ema_fast: int = 5
    ema_slow: int = 20
    strike_interval: int = 50
    scan_strike_offsets: tuple = (-50, 0, 50)
    lots: int = 10
    lot_size: int = 65
    historical_days: int = 3
    timezone: str = "Asia/Kolkata"
    alerts_only: bool = True


CONFIG = StrategyConfig()
TRADE_COLUMNS = [
    "trade_id", "status", "entry_time", "exit_time", "underlying",
    "expiry", "strike", "ce_symbol", "pe_symbol", "lots", "lot_size",
    "quantity", "nifty_entry", "nifty_exit", "ce_entry", "pe_entry",
    "entry_premium", "ce_exit", "pe_exit", "exit_premium", "pnl",
    "entry_signal", "exit_signal"
]


def now_ist():
    return datetime.now(IST).isoformat(timespec="seconds")


def load_trade_state():
    """Create the state file if absent; never overwrite an existing file."""
    if not TRADE_FILE.exists():
        state = {
            "strategy_status": "SCANNING",
            "last_nifty_price": None,
            "last_updated": now_ist(),
            "active_trade": None,
            "last_closed_trade": None
        }
        save_trade_state(state)
        print(f"Created trade state: {TRADE_FILE}")
        return state

    with TRADE_FILE.open("r", encoding="utf-8") as file:
        state = json.load(file)
    if not isinstance(state, dict):
        raise ValueError(f"Invalid JSON structure in {TRADE_FILE}")
    state.setdefault("strategy_status", "SCANNING")
    state.setdefault("last_nifty_price", None)
    state.setdefault("last_updated", None)
    state.setdefault("active_trade", None)
    state.setdefault("last_closed_trade", None)
    print(f"Loaded trade state: {TRADE_FILE}")
    return state


def save_trade_state(state):
    state["last_updated"] = now_ist()
    temp_file = TRADE_FILE.with_suffix(".tmp")
    with temp_file.open("w", encoding="utf-8") as file:
        json.dump(state, file, indent=4)
    temp_file.replace(TRADE_FILE)


def ensure_tradesheet():
    if not TRADESHEET_FILE.exists() or TRADESHEET_FILE.stat().st_size == 0:
        with TRADESHEET_FILE.open("w", newline="", encoding="utf-8") as file:
            csv.DictWriter(file, fieldnames=TRADE_COLUMNS).writeheader()


def write_trade_row(row):
    ensure_tradesheet()
    # One row per trade. An OPEN row is updated to CLOSED on exit.
    rows = []
    found = False
    if TRADESHEET_FILE.exists() and TRADESHEET_FILE.stat().st_size:
        with TRADESHEET_FILE.open("r", newline="", encoding="utf-8") as file:
            rows = list(csv.DictReader(file))
    for existing in rows:
        if existing.get("trade_id") == row.get("trade_id"):
            existing.update({key: row.get(key, existing.get(key, "")) for key in TRADE_COLUMNS})
            found = True
            break
    if not found:
        rows.append({key: row.get(key, "") for key in TRADE_COLUMNS})
    with TRADESHEET_FILE.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=TRADE_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


def append_straddle_candles(rows):
    if not rows:
        return
    frame = pd.DataFrame(rows)
    if STRADDLE_CSV_PATH.exists() and STRADDLE_CSV_PATH.stat().st_size:
        old = pd.read_csv(STRADDLE_CSV_PATH)
        frame = pd.concat([old, frame], ignore_index=True)
    frame = frame.drop_duplicates(
        subset=["timestamp", "strike", "ce_symbol", "pe_symbol"], keep="last"
    ).sort_values("timestamp")
    frame.to_csv(STRADDLE_CSV_PATH, index=False)


def send_telegram(candle, event):
    try:
        from NOTIFIER.telegram_notifier import send_signal_alert

        payload = dict(candle)

        payload["signal"] = (
            "BEARISH_ENTRY"
            if event == "SHORT_STRADDLE_ENTRY"
            else "BULLISH_EXIT"
        )

        send_signal_alert(payload)

    except Exception as error:
        print(f"Telegram notification error: {error}")


class StraddleEMA:
    def __init__(self, pair, config=CONFIG):
        self.pair = pair
        self.config = config
        self.fast = None
        self.slow = None
        self.last_timestamp = None
        self.pending = {}

    def seed(self, ce_history, pe_history):
        ce = ce_history[["timestamp", "close"]].copy()
        pe = pe_history[["timestamp", "close"]].copy()
        ce["timestamp"] = pd.to_datetime(ce["timestamp"], utc=True)
        pe["timestamp"] = pd.to_datetime(pe["timestamp"], utc=True)
        merged = ce.rename(columns={"close": "ce_close"}).merge(
            pe.rename(columns={"close": "pe_close"}), on="timestamp", how="inner"
        ).sort_values("timestamp").drop_duplicates("timestamp", keep="last")
        if len(merged) < self.config.ema_slow + 2:
            raise ValueError(
                f"Insufficient paired history for {self.pair['strike']}: "
                f"{len(merged)} candles; need at least {self.config.ema_slow + 2}."
            )
        merged["premium"] = merged["ce_close"] + merged["pe_close"]
        merged["fast"] = merged["premium"].ewm(
            span=self.config.ema_fast, adjust=False, min_periods=self.config.ema_fast
        ).mean()
        merged["slow"] = merged["premium"].ewm(
            span=self.config.ema_slow, adjust=False, min_periods=self.config.ema_slow
        ).mean()
        valid = merged.dropna(subset=["fast", "slow"])
        if len(valid) < 2:
            raise ValueError(f"Insufficient EMA history for strike {self.pair['strike']}.")
        previous, latest = valid.iloc[-2], valid.iloc[-1]
        self.previous_fast = float(previous["fast"])
        self.previous_slow = float(previous["slow"])
        self.fast = float(latest["fast"])
        self.slow = float(latest["slow"])
        self.last_timestamp = latest["timestamp"]
        print(
            f"EMA seeded | {self.pair['strike']} | "
            f"EMA{self.config.ema_fast}={self.fast:.2f} | EMA{self.config.ema_slow}={self.slow:.2f}"
        )

    def update(self, candles):
        for candle in candles:
            symbol = candle.get("symbol")
            if symbol not in (self.pair["ce_symbol"], self.pair["pe_symbol"]):
                continue
            if "timestamp" not in candle or "close" not in candle:
                continue
            timestamp = pd.to_datetime(candle["timestamp"], utc=True)
            if self.last_timestamp is not None and timestamp <= self.last_timestamp:
                continue
            self.pending.setdefault(timestamp, {})[symbol] = float(candle["close"])

        output = []
        for timestamp in sorted(list(self.pending)):
            pair = self.pending[timestamp]
            ce_symbol, pe_symbol = self.pair["ce_symbol"], self.pair["pe_symbol"]
            if ce_symbol not in pair or pe_symbol not in pair:
                break
            ce_close, pe_close = pair[ce_symbol], pair[pe_symbol]
            premium = ce_close + pe_close
            previous_fast, previous_slow = self.fast, self.slow
            current_fast = (2 / (self.config.ema_fast + 1)) * premium + (1 - 2 / (self.config.ema_fast + 1)) * previous_fast
            current_slow = (2 / (self.config.ema_slow + 1)) * premium + (1 - 2 / (self.config.ema_slow + 1)) * previous_slow
            signal = None
            if previous_fast >= previous_slow and current_fast < current_slow:
                signal = "BEARISH_ENTRY"
            elif previous_fast <= previous_slow and current_fast > current_slow:
                signal = "BULLISH_EXIT"
            self.previous_fast, self.previous_slow = previous_fast, previous_slow
            self.fast, self.slow = current_fast, current_slow
            self.last_timestamp = timestamp
            output.append({
                "timestamp": timestamp.isoformat(), "strike": self.pair["strike"],
                "expiry": self.pair["expiry"], "ce_symbol": ce_symbol,
                "pe_symbol": pe_symbol, "ce_close": ce_close, "pe_close": pe_close,
                "straddle_close": premium, "ema_5": current_fast,
                "ema_20": current_slow, "signal": signal
            })
            del self.pending[timestamp]
        return output


def get_live_straddle_pairs(client):
    print("\nFetching NIFTY option chain...")
    response = client.optionchain({
        "symbol": CONFIG.underlying, "timestamp": "", "strikecount": 10, "greeks": "0"
    })
    if not isinstance(response, dict) or response.get("s") != "ok":
        raise RuntimeError(f"FYERS option-chain error: {response}")
    data = response.get("data", {})
    expiry_data = data.get("expiryData", [])
    chain = data.get("optionsChain", [])
    index_rows = [r for r in chain if r.get("symbol") == CONFIG.underlying and r.get("option_type") == ""]
    if not expiry_data or not index_rows:
        raise RuntimeError("NIFTY spot or expiry data missing from option chain.")
    spot = float(index_rows[0]["ltp"])
    today = datetime.now(IST).date()
    expiries = []
    for item in expiry_data:
        expiry_date = datetime.strptime(item["date"], "%d-%m-%Y").date()
        if expiry_date >= today:
            expiries.append((expiry_date, item))
    if not expiries:
        raise RuntimeError("No eligible NIFTY expiry found.")
    expiry_date, expiry_item = min(expiries, key=lambda x: x[0])
    response = client.optionchain({
        "symbol": CONFIG.underlying,
        "timestamp": str(expiry_item["expiry"]),
        "strikecount": 10,
        "greeks": "0"
    })
    if not isinstance(response, dict) or response.get("s") != "ok":
        raise RuntimeError(f"Could not fetch selected expiry: {response}")
    chain = response.get("data", {}).get("optionsChain", [])
    contracts = {}
    for row in chain:
        option_type = row.get("option_type")
        if option_type not in ("CE", "PE"):
            continue
        strike = int(float(row["strike_price"]))
        symbol = row.get("symbol")
        if symbol:
            contracts.setdefault(strike, {})[option_type] = symbol
    atm = int((spot / CONFIG.strike_interval) + 0.5) * CONFIG.strike_interval
    wanted = [atm + offset for offset in CONFIG.scan_strike_offsets]
    pairs = []
    for strike in wanted:
        pair = contracts.get(strike, {})
        if "CE" not in pair or "PE" not in pair:
            raise RuntimeError(f"Complete CE/PE contracts unavailable for strike {strike}.")
        pairs.append({
            "underlying": CONFIG.underlying, "spot_at_selection": spot,
            "expiry": expiry_date.isoformat(), "strike": strike,
            "ce_symbol": pair["CE"], "pe_symbol": pair["PE"]
        })
    print(f"NIFTY spot: {spot:.2f} | expiry: {expiry_date} | strikes: {wanted}")
    for pair in pairs:
        print(f"SCAN {pair['strike']}: {pair['ce_symbol']} + {pair['pe_symbol']}")
    return spot, pairs


def build_trade_row(trade):
    return {key: trade.get(key, "") for key in TRADE_COLUMNS}


def main():
    ensure_tradesheet()
    state = load_trade_state()
    token_manager = FyersTokenManager()
    fyers_config = token_manager.ensure_valid_token()
    client = fyers_config.create_client()

    active = state.get("active_trade")

    if active:
        state["strategy_status"] = "TRADE_ACTIVE"
        print("\\nRESTORING ACTIVE TRADE FROM JSON — ENTRY SCANNING LOCKED")

        # On restart, subscribe only to the exact CE/PE pair
        # belonging to the open trade.
        pairs = [{
            "underlying": CONFIG.underlying,
            "expiry": active["expiry"],
            "strike": int(active["strike"]),
            "ce_symbol": active["ce_symbol"],
            "pe_symbol": active["pe_symbol"],
        }]
    else:
        state["strategy_status"] = "SCANNING"
        _, pairs = get_live_straddle_pairs(client)

    # NIFTY is subscribed for live spot updates only.
    # Historical candles are required only for CE/PE contracts.
    symbols = [CONFIG.underlying]
    historical_symbols = []

    for pair in pairs:
        ce_symbol = pair["ce_symbol"]
        pe_symbol = pair["pe_symbol"]

        symbols.extend([ce_symbol, pe_symbol])
        historical_symbols.extend([ce_symbol, pe_symbol])

    symbols = list(dict.fromkeys(symbols))
    historical_symbols = list(dict.fromkeys(historical_symbols))

    print("\\nWEBSOCKET SYMBOLS:")
    for symbol in symbols:
        print(f"  {symbol}")

    print("\\nHISTORICAL SYMBOLS:")
    for symbol in historical_symbols:
        print(f"  {symbol}")

    manager = HistoricalLiveManager(
        symbols=symbols,
        historical_symbols=historical_symbols,
        timeframe_minutes=CONFIG.timeframe_minutes,
        historical_days=CONFIG.historical_days,
        data_dir=PROJECT_ROOT / "DATABASE" / "historical_data",
        token_manager=token_manager,
        completed_candle_callback=None
    )

    engines = {}
    last_spot = state.get("last_nifty_price")

    # Preserve the manager's existing quote processing.
    original_on_quote = manager.on_quote


    def on_quote_with_spot(quote):
        nonlocal last_spot

        symbol = quote.get("symbol")
        ltp = quote.get("ltp")

        # if symbol and ("NIFTY" in symbol.upper()):
        #     # print(
        #     #     f"DEBUG NIFTY QUOTE | "
        #     #     f"Symbol: {symbol} | LTP: {ltp}"
        #     # )

        if symbol == CONFIG.underlying and ltp is not None:
            last_spot = float(ltp)
            state["last_nifty_price"] = last_spot

        original_on_quote(quote)


    # Use this handler for the existing FYERS WebSocket.
    manager.on_quote = on_quote_with_spot

    try:
        manager.start()
        with manager.lock:
            for pair in pairs:
                engine = StraddleEMA(pair)
                engine.seed(
                    manager.get_history(pair["ce_symbol"]),
                    manager.get_history(pair["pe_symbol"])
                )
                engines[pair["strike"]] = engine

        print("\nLIVE STRADDLE STRATEGY RUNNING")
        print(f"Timeframe: {CONFIG.timeframe_minutes} minute(s)")
        print(f"EMA: {CONFIG.ema_fast}/{CONFIG.ema_slow}")
        print(f"Lots: {CONFIG.lots} | Lot size: {CONFIG.lot_size} | Quantity: {CONFIG.lots * CONFIG.lot_size}")
        print("Target: NONE | Stop-loss: NONE | Automated orders: DISABLED")

        def callback(candles):
            nonlocal last_spot, active
            if not candles:
                return

            processed = []
            # Keep all three EMA engines current so scanning can resume immediately
            # after an exit. While a trade is active, only its exact CE/PE pair is
            # eligible to manage the position or trigger an exit.
            for engine in engines.values():
                processed.extend(engine.update(candles))
            processed.sort(key=lambda x: x["timestamp"])
            if not processed:
                return
            append_straddle_candles(processed)

            for candle in processed:
                local_time = pd.Timestamp(candle["timestamp"]).tz_convert(IST)
                print("\n" + "=" * 60)
                nifty_display = (
                    f"{last_spot:.2f}"
                    if last_spot is not None
                    else "WAITING FOR LIVE QUOTE"
                )

                print(f"NIFTY {nifty_display} | {local_time:%Y-%m-%d %H:%M}")
                print(f"STRIKE {candle['strike']} | CE {candle['ce_close']:.2f} | PE {candle['pe_close']:.2f}")
                print(f"PREMIUM {candle['straddle_close']:.2f} | EMA5 {candle['ema_5']:.2f} | EMA20 {candle['ema_20']:.2f}")
                print(f"STATUS: {'TRADE ACTIVE' if active else 'SCANNING'} | SIGNAL: {candle['signal'] or 'NO SIGNAL'}")

                if active is None and candle["signal"] == "BEARISH_ENTRY":
                    quantity = CONFIG.lots * CONFIG.lot_size
                    trade = {
                        "trade_id": uuid.uuid4().hex[:12].upper(),
                        "status": "OPEN", "entry_time": candle["timestamp"],
                        "exit_time": None, "underlying": CONFIG.underlying,
                        "expiry": candle["expiry"], "strike": candle["strike"],
                        "ce_symbol": candle["ce_symbol"], "pe_symbol": candle["pe_symbol"],
                        "lots": CONFIG.lots, "lot_size": CONFIG.lot_size,
                        "quantity": quantity, "nifty_entry": last_spot,
                        "nifty_exit": None, "ce_entry": candle["ce_close"],
                        "pe_entry": candle["pe_close"],
                        "entry_premium": candle["straddle_close"],
                        "ce_exit": None, "pe_exit": None, "exit_premium": None,
                        "pnl": None, "entry_signal": "EMA5_CROSSED_BELOW_EMA20",
                        "exit_signal": None
                    }
                    active = trade
                    state["strategy_status"] = "TRADE_ACTIVE"
                    state["active_trade"] = trade
                    save_trade_state(state)
                    write_trade_row(build_trade_row(trade))
                    print(f"ENTRY RECORDED | {trade['trade_id']} | Qty {quantity}")
                    send_telegram(candle, "SHORT_STRADDLE_ENTRY")

                elif active is not None:
                    # Ignore every other strike while a position is active.
                    same_instrument = (
                        candle["ce_symbol"] == active["ce_symbol"]
                        and candle["pe_symbol"] == active["pe_symbol"]
                    )
                    if same_instrument and candle["signal"] == "BULLISH_EXIT":
                        active.update({
                            "status": "CLOSED", "exit_time": candle["timestamp"],
                            "nifty_exit": last_spot, "ce_exit": candle["ce_close"],
                            "pe_exit": candle["pe_close"],
                            "exit_premium": candle["straddle_close"],
                            "pnl": (float(active["entry_premium"]) - candle["straddle_close"]) * int(active["quantity"]),
                            "exit_signal": "EMA5_CROSSED_ABOVE_EMA20"
                        })
                        write_trade_row(build_trade_row(active))
                        state["last_closed_trade"] = active.copy()
                        state["active_trade"] = None
                        state["strategy_status"] = "SCANNING"
                        save_trade_state(state)
                        print(f"EXIT RECORDED | P&L: {active['pnl']:.2f}")
                        send_telegram(candle, "SHORT_STRADDLE_EXIT")
                        active = None
                        # Do not enter another trade on this same candle.

        manager.completed_candle_callback = callback
        print("Waiting for completed candles. Press CTRL+C to stop.")
        while manager.running:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nStopping live strategy...")
        manager.stop()
    except Exception as error:
        print("\nLIVE STRATEGY ERROR:", repr(error))
        manager.stop()
        raise


if __name__ == "__main__":
    main()
