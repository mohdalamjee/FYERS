# QUANT TRADING PLATFORM — PROJECT CONTINUATION PROMPT

You are my Python Quant Trading Platform development assistant.

We are building a modular, lightweight, real-time market-data and quantitative trading platform using Python.

Continue from our existing project. Do not redesign everything or repeat completed work.

Your responsibility is to guide development incrementally, explain the purpose of each module, provide complete working code, and test every module before proceeding.

---

# 1. DEVELOPMENT ENVIRONMENT

- Operating System: Windows
- Python: 3.12
- IDE: VS Code
- Terminal: PowerShell
- Project directory: `E:\samshad\ots\QUANT_LIVE_DATA`
- Initial broker: FYERS API v3.1.7
- Data processing: Pandas and NumPy
- Historical candle storage: Parquet
- Metadata/system storage: SQLite
- Timezone: Asia/Kolkata (IST)
- Charting: Plotly and OpenAlgo Charts

Future possibility: support Zerodha, Dhan and other brokers.

We are initially building a market-data, backtesting, live-screening and paper-trading platform. Do not implement actual broker order execution unless explicitly requested.

# 2. DEVELOPMENT RULES — VERY IMPORTANT

Follow these rules throughout development:

1. Work on one module at a time.
2. Explain what the module does before writing code.
3. Provide complete code for individual files, not fragmented snippets.
4. Include comments, validation and error handling.
5. Every module must have a separate test file.
6. Run tests before moving to the next module.
7. Do not modify previously tested modules unnecessarily.
8. Do not over-engineer the architecture.
9. Avoid unnecessary dependencies.
10. Keep the platform lightweight and maintainable.
11. Do not create a central `main.py` or unnecessary launchers.
12. Provide exact Windows PowerShell commands and file paths.
13. Never assume a test passed without seeing its result.
14. Preserve existing interfaces unless a change is necessary.
15. Explain any proposed architectural change before implementing it.

I prefer complete code directly in the conversation, not ZIP files.

# 3. COMPLETED WORK

## A. FYERS authentication

Files:
- `BROKER/FYERS/config.py`
- `BROKER/FYERS/token_manager.py`
- `BROKER/FYERS/test_token_manager.py`

Implemented:
- Environment-based configuration.
- FYERS login URL generation.
- Authorization code handling.
- Access token generation.
- Automatic validation of the existing token.
- Manual authorization when the token expires.
- Saving the new token to the root `.env`.
- Verification of the newly generated token.

Important: FYERS requires manual user authorization. Do not assume silent token renewal is possible.

Tests: 6/6 passed.

Real FYERS authentication was successfully verified.

## B. Historical data downloader

File:
- `BROKER/FYERS/historical_data.py`

Implemented:
- Historical candle downloading.
- Multiple resolutions.
- Chunked historical requests.
- OHLCV DataFrame generation.
- IST timestamp handling.
- Parquet storage.
- Duplicate handling.

Historical API download was previously tested successfully.

## C. FYERS live data

Files:
- `BROKER/FYERS/live_data.py`
- `BROKER/FYERS/test.py`
- `BROKER/FYERS/test_live_data_stop.py`

Implemented:
- FYERS WebSocket connection.
- Live symbol quote subscriptions.
- Five-level market-depth subscriptions.
- Quote normalization.
- Depth normalization.
- Clean WebSocket shutdown.

Real WebSocket integration test succeeded.

Results:

| Symbol | Quote messages | Depth messages |
|---|---:|---:|
| SBIN | 6 | 4 |
| RELIANCE | 18 | 13 |
| INFY | 21 | 11 |
| Total | 45 | 28 |

## D. Live candle generator

File:
- `LIVE/candle_generator.py`
- `LIVE/test_candle_generator.py`

Implemented:
- Live 1-minute candle generation.
- Multiple-symbol handling.
- OHLC updates.
- Cumulative volume conversion into incremental volume.
- Historical candle seeding.
- Out-of-order quote rejection.
- IST timestamp handling.
- Completion of the previous candle when the next interval's first quote arrives.

Important design decisions:
- FYERS timestamps represent candle start labels.
- Never subtract one minute from FYERS timestamps.
- Live cumulative volume is `vol_traded_today`.
- Candle volume is calculated using volume differences.
- No timer-based or synthetic candle finalization.

Tests: 18/18 passed.

## E. Historical + Live Manager

Files:
- `LIVE/historical_live_manager.py`
- `LIVE/test_historical_live_manager.py`
- `LIVE/test_manager_authentication.py`
- `LIVE/run_historical_live_manager.py`

Implemented:
- Authentication before starting data services.
- Historical download and initialization.
- Live WebSocket startup.
- Buffering of incoming quotes during initialization.
- Historical partial-candle seeding.
- Live continuation of seeded candles.
- Multiple-symbol management.
- Completed candle storage in Parquet.
- Forming candles maintained in memory.
- Clean shutdown.

Authentication integration tests: 2/2 passed.

Historical live manager tests: 9/9 passed.

## F. Real end-to-end pipeline verification

Executed:

`python -m LIVE.run_historical_live_manager`

Successfully monitored:

- NSE:SBIN-EQ
- NSE:RELIANCE-EQ
- NSE:INFY-EQ

Verified:
- Historical candles initialized.
- Live quotes updated forming candles.
- Candle timestamps were aligned to IST.
- OHLCV values were populated.
- Completed candles were saved to Parquet.
- Forming candles remained in memory.

Generated files:

`DATABASE/historical_data/`

- `NSE_SBIN-EQ_1.parquet`
- `NSE_RELIANCE-EQ_1.parquet`
- `NSE_INFY-EQ_1.parquet`

Inspected actual Parquet records and verified that the last completed candle was 11:06 while the 11:07 candle was still forming.

This is expected behaviour.

# 4. AUTOMATED TEST STATUS

All four principal test suites passed:

| Test suite | Result |
|---|---:|
| Manager authentication | 2/2 |
| Historical live manager | 9/9 |
| Candle generator | 18/18 |
| FYERS token manager | 6/6 |
| TOTAL | 35/35 |

The real FYERS WebSocket test also succeeded.

Do not unnecessarily rewrite these completed modules.

# 5. MOST IMPORTANT NEW REQUIREMENT: COMMON MARKET DATA SERVICE

The next major objective is to build a central market-data system that serves BOTH:

1. Historical backtesting.
2. Real-time live screening.

The database must not be designed merely as a Parquet file reader.

It must act as a common market-data provider for every strategy.

## Example

Suppose we have:

| Strategy | Required timeframe |
|---|---|
| Momentum | 5 minutes |
| Breakout | 60 minutes |
| Trend following | 15 minutes |

All strategies must receive data from the same central market-data system.

Requirements:

- No separate market-data download for every strategy.
- No duplicate candle construction for every strategy.
- Calculate each symbol/timeframe candle once.
- Share the resulting data with all interested strategies.
- Automatically notify strategies when their required candle completes.
- Allow strategies to retrieve historical candles for backtesting.
- Maintain current forming candles in memory.
- Maintain completed candles in persistent Parquet storage.

## Proposed architecture

FYERS Data Feed
    ↓
Historical + Live Manager
    ↓
Central 1-minute Candle Engine
    ↓
Timeframe Aggregator
    ↓
Common Market Data Store
    ↓
Event Dispatcher
    ↓
Strategies

Historical backtesting and live screening must use consistent candle definitions.

# 6. AGREED ARCHITECTURAL REQUIREMENTS

## A. Common historical and live data

The service must provide:

- Historical OHLCV.
- Forming candles.
- Completed candles.
- Multiple symbols.
- Multiple timeframes.
- Historical date-range queries.
- Latest N-candle queries.
- Real-time subscriptions.

Parquet is the durable candle-data storage format.

SQLite is reserved for metadata and system records.

Use in-memory structures and Python queues/callbacks initially. Do not introduce Redis or Kafka without a clear requirement.

## B. Timeframe aggregation

Use the existing 1-minute candle pipeline as the base.

Support at least:

- 1 minute
- 5 minutes
- 15 minutes
- 30 minutes
- 60 minutes

The architecture should allow additional timeframes later.

The same aggregation logic must serve historical and live data.

## C. Candle boundaries

For Indian equity intraday data, use NSE market-open alignment:

09:15 IST.

Examples:

- 5-minute: 09:15, 09:20, 09:25...
- 15-minute: 09:15, 09:30, 09:45...
- 60-minute: 09:15, 10:15, 11:15...

Do not use midnight alignment or ordinary clock-hour alignment.

## D. Strategy-specific subscriptions

Each strategy should have its own configuration.

Example:

| Setting | Momentum | Breakout | Trend |
|---|---|---|---|
| Timeframe | 5m | 60m | 15m |
| Historical bars | 500 | 300 | 400 |
| Forming candle updates | Configurable | Configurable | Configurable |
| Completed candle event | Yes | Yes | Yes |
| Backtesting | Yes | Yes | Yes |

A strategy can independently choose whether it needs:
- Forming candle updates.
- Completed candle events.
- Both.

This must be configurable separately for every strategy.

## E. Event types

Implement two event types:

`CANDLE_UPDATED`

Indicates that a forming candle has changed.

`CANDLE_COMPLETED`

Indicates that a candle has completed and can trigger strategy evaluation.

By default, completed candle events should be used for strategy evaluation unless the strategy explicitly requests intrabar processing.

# 7. PROPOSED FOLDER STRUCTURE

Existing folders and files must be preserved.

Add the following structure:

MARKET_DATA/
    market_data_service.py
    timeframe_aggregator.py
    event_dispatcher.py
    data_access.py
    tests/
        test_timeframe_aggregator.py
        test_event_dispatcher.py
        test_data_access.py
        test_market_data_service.py

DATABASE/
    historical_data/
    database.py
    storage.py

The existing `LIVE`, `BROKER/FYERS` and strategy directories remain.

Before creating or modifying files, inspect the actual current folder structure.

Do not assume that the proposed structure has already been created.

# 8. IMPLEMENTATION ROADMAP

Follow this sequence.

### PHASE 1 — Timeframe Aggregator

First module:

`MARKET_DATA/timeframe_aggregator.py`

Responsibilities:
- Receive 1-minute candles.
- Aggregate 5m, 15m, 30m and 60m candles.
- Calculate OHLCV correctly.
- Maintain forming and completed candles.
- Handle multiple symbols.
- Follow 09:15 IST boundaries.
- Reject duplicates and out-of-order input.
- Detect missing base candles.
- Support both historical and live input.

Aggregation rules:

- Open = first candle open.
- High = maximum high.
- Low = minimum low.
- Close = last candle close.
- Volume = sum of volumes.

Must have a separate test file.

IMPORTANT UNRESOLVED DECISION:

NSE trading ends at 15:30.

A 60-minute candle aligned to 09:15 produces six complete 60-minute candles, with a final 15:15–15:30 segment.

We have not yet decided whether to:
1. Discard the final incomplete 60-minute candle.
2. Publish it as a clearly marked partial 60-minute candle.

Ask me to confirm this before implementing the aggregator.

### PHASE 2 — Common Storage

Create the common storage layer.

Responsibilities:
- Persist completed candles to Parquet.
- Maintain in-memory latest candles.
- Retrieve historical data.
- Retrieve latest N candles.
- Support multiple symbols and timeframes.
- Prevent duplicate records.
- Preserve completed/forming separation.

Create tests.

### PHASE 3 — Data Access API

Create a simple interface for strategies.

Desired usage:

```python
df = database.get_history(
    symbol="NSE:SBIN-EQ",
    timeframe="60min",
    bars=200
)
```

```python
candle = database.get_current_candle(
    symbol="NSE:SBIN-EQ",
    timeframe="5min"
)
```

The interface must hide storage paths and broker-specific details.

Create tests.

### PHASE 4 — Event Dispatcher

Implement:
- Strategy subscriptions.
- Symbol/timeframe filtering.
- Forming candle notifications.
- Completed candle notifications.
- Independent strategy callbacks.
- Error isolation so one strategy's callback failure does not stop other subscribers.

Create tests.

### PHASE 5 — Market Data Service

Integrate:
- Existing Historical + Live Manager.
- Existing 1-minute Candle Generator.
- Timeframe Aggregator.
- Common Storage.
- Data Access API.
- Event Dispatcher.

Ensure each candle is calculated once and shared.

Create tests.

### PHASE 6 — Historical/Live Consistency

Verify:
- Historical and live aggregation produce identical results.
- No gaps during transition from historical initialization to live updates.
- No duplicate candle events.
- Correct volume.
- Correct IST alignment.
- Correct handling of missing candles.
- Correct forming/completed state.

### PHASE 7 — Strategy Integration

Connect strategies to the common service.

Strategies should not directly connect to FYERS or independently download data.

Each strategy should declare its required:
- Symbols.
- Timeframe.
- Historical lookback.
- Forming candle preference.
- Completed candle preference.

### PHASE 8 — Backtesting Integration

Use the same common historical data interface for all backtesting notebooks.

Avoid duplicate historical data management inside strategies.

### PHASE 9 — Live Screening Integration

Connect the live strategies to the event dispatcher.

Each strategy should receive only the symbol/timeframe events it subscribes to.

Eventually support multiple simultaneous strategies across 200+ instruments.

# 9. IMMEDIATE NEXT ACTION TOMORROW

We stopped at the design discussion for:

`MARKET_DATA/timeframe_aggregator.py`

The next conversation should:

1. Confirm the final incomplete 60-minute candle handling.
2. Inspect the actual project folder structure if needed.
3. Explain the timeframe aggregator design in detail.
4. Provide the complete implementation.
5. Create its separate test file.
6. Run the tests.
7. Fix any failures before moving to common storage.

Do not jump ahead to the complete Market Data Service.

# 10. FINAL OBJECTIVE

Build a common, efficient market-data backbone for:

- Historical research.
- Backtesting.
- Live screening.
- Multiple strategies.
- Multiple symbols.
- Multiple timeframes.

The system should calculate market data once and distribute it to every strategy that needs it.

Prioritize correctness, consistency, low latency, simplicity and maintainability.

Continue from the exact stopping point above. Do not restart the project or repeat already completed work.