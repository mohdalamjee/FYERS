import sys
from pathlib import Path
import pandas as pd

strategy_dir = (
    Path(__file__).resolve().parents[1]
    / "STRATEGIES"
    / "OPTIONS"
    / "STRATEGY_01_ATM_SHORT_STRADDLE_EMA"
)
sys.path.insert(0, str(strategy_dir))

from live_strategy import CONFIG, StraddleEMASignalEngine

ce_symbol = "NSE:NIFTY_TEST_CE"
pe_symbol = "NSE:NIFTY_TEST_PE"

timestamps = pd.date_range(
    "2026-12-16 09:15:00",
    periods=30,
    freq="3min",
    tz="Asia/Kolkata"
)

ce_history = pd.DataFrame({
    "timestamp": timestamps,
    "close": [100 + i * 0.5 for i in range(30)]
})

pe_history = pd.DataFrame({
    "timestamp": timestamps,
    "close": [120 - i * 0.2 for i in range(30)]
})

engine = StraddleEMASignalEngine(CONFIG)

engine.seed(
    ce_history=ce_history,
    pe_history=pe_history,
    ce_symbol=ce_symbol,
    pe_symbol=pe_symbol
)

assert engine.state is not None, "EMA state was not initialized."
assert engine.last_timestamp is not None, "Last timestamp was not set."

print("EMA SEED TEST PASSED")
print("CE candles:", len(ce_history))
print("PE candles:", len(pe_history))
print("Last timestamp:", engine.last_timestamp)
print("EMA state initialized:", engine.state is not None)

# ------------------------------------------------------------
# TEST: EMA must wait until both CE and PE candles arrive
# ------------------------------------------------------------

next_timestamp = timestamps[-1] + pd.Timedelta(minutes=3)

ce_candle = {
    "symbol": ce_symbol,
    "timestamp": next_timestamp,
    "close": 115.5
}

pe_candle = {
    "symbol": pe_symbol,
    "timestamp": next_timestamp,
    "close": 114.5
}

previous_timestamp = engine.last_timestamp

# Send CE only. EMA must not advance.
engine.on_completed_candles([ce_candle])

assert engine.last_timestamp == previous_timestamp, (
    "EMA advanced before receiving the PE candle."
)

print("CE-only test passed: EMA did not advance.")

# Now send PE. EMA should process the paired candle.
engine.on_completed_candles([pe_candle])

assert engine.last_timestamp == pd.Timestamp(next_timestamp).tz_convert("UTC"), (
    "EMA did not advance after receiving both CE and PE candles."
)

print("CE + PE pairing test passed.")
print("EMA pairing test PASSED")

# ------------------------------------------------------------
# TEST: EMA must wait until both CE and PE candles arrive
# ------------------------------------------------------------

next_timestamp = timestamps[-1] + pd.Timedelta(minutes=3)

ce_candle = {
    "symbol": ce_symbol,
    "timestamp": next_timestamp,
    "close": 115.5
}

pe_candle = {
    "symbol": pe_symbol,
    "timestamp": next_timestamp,
    "close": 114.5
}

previous_timestamp = engine.last_timestamp

# Send CE only. EMA must not advance.
engine.on_completed_candles([ce_candle])

assert engine.last_timestamp == previous_timestamp, (
    "EMA advanced before receiving the PE candle."
)

print("CE-only test passed: EMA did not advance.")

# Now send PE. EMA should process the paired candle.
engine.on_completed_candles([pe_candle])

assert engine.last_timestamp == pd.Timestamp(next_timestamp).tz_convert("UTC"), (
    "EMA did not advance after receiving both CE and PE candles."
)

print("CE + PE pairing test passed.")
print("EMA pairing test PASSED")
