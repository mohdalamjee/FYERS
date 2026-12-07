# QUANT PLATFORM
## Project Architecture & Development Blueprint

**Project objective:** Build a Python-based quantitative research platform with two primary capabilities:

1. Historical strategy backtesting.
2. Live market screening and paper-trading simulation.

The platform will initially use FYERS as its only broker and will be designed so that Zerodha and Dhan can be added in the future.

The platform is for market-data research, application development, backtesting and live monitoring. Actual broker order execution is not part of the initial scope.

---

# 1. TECHNOLOGY STACK

| Component | Technology |
|---|---|
| Programming language | Python |
| Broker | FYERS API |
| Historical data | FYERS Historical API |
| Live market data | FYERS WebSocket |
| Database | SQLite |
| Historical file storage | Parquet |
| Data processing | Pandas, NumPy |
| Charts | Plotly + OpenAlgo Charts |
| Backtesting | Jupyter Notebook |
| Live execution | Python scripts |
| Notifications | Telegram |
| Scheduling | APScheduler (if required) |

Keep the architecture lightweight. Avoid unnecessary frameworks, microservices and complicated abstractions.

# 2. FINAL PROJECT FOLDER STRUCTURE

```text
QUANT_PLATFORM/
│
├── BROKER/
│   │
│   └── FYERS/
│       ├── config.py
│       ├── historical_data.py
│       └── live_data.py
│
├── DATABASE/
│   ├── historical_data/
│   ├── live_ticks/
│   ├── database.py
│   └── logs/
│
├── BACKTESTING/
│   ├── performance.py
│   ├── trades.py
│   └── charts.py
│
├── STRATEGIES/
│   │
│   ├── MOMENTUM/
│   │   ├── backtesting.ipynb
│   │   └── live_simulation.py
│   │
│   ├── BREAKOUT/
│   │   ├── backtesting.ipynb
│   │   └── live_simulation.py
│   │
│   └── MEAN_REVERSION/
│       ├── backtesting.ipynb
│       └── live_simulation.py
│
├── requirements.txt
└── README.md
```

Important:
- No main.py.
- No central application launcher.
- Every backtesting notebook runs independently.
- Every live_simulation.py runs independently.
- Every strategy has exactly two primary implementation files.
- All files other than backtesting.ipynb will be Python files (.py).

# 3. BROKER MODULE

Initially, we will only implement FYERS.

## A. config.py

Responsibilities:
- FYERS API credentials.
- Client ID.
- Access token management.
- API configuration.
- Connection settings.

Credentials must be kept secure and must not be hardcoded into publicly shared source code.

## B. historical_data.py

A reusable historical-data retrieval class.

Responsibilities:
- Connect to FYERS Historical API.
- Retrieve historical OHLCV candles.
- Support multiple timeframes.
- Support multiple symbols.
- Handle date ranges.
- Handle API request limits.
- Handle missing data and errors.
- Normalize timestamps and columns.
- Return clean Pandas DataFrames.
- Save historical data in Parquet format.

It should also support expired F&O/options historical data wherever available through the relevant FYERS API entitlement.

## C. live_data.py

A reusable live-data retrieval class.

Responsibilities:
- Connect to FYERS WebSocket.
- Receive real-time market updates.
- Subscribe to multiple symbols.
- Handle reconnection.
- Capture timestamps.
- Receive supported price, volume and market-depth information.
- Make live ticks available to other applications.
- Store tick data in batches.

Historical candles and live tick data must remain separate datasets.

# 4. DATABASE

We will use SQLite and Parquet rather than a large database infrastructure.

## Historical data
- Store historical OHLCV data in Parquet files.
- Organize by instrument, timeframe and date where practical.
- Avoid duplicate candles.
- Support incremental downloads and updates.

## Live tick data
- Capture and store live ticks.
- Use SQLite for manageable system records and metadata.
- Use Parquet archives for larger tick datasets.
- Use batch writing rather than individual database writes for every tick.

## database.py
Centralize basic SQLite operations, table initialization, connections and queries.

## logs/
Maintain logs for:
- API connections.
- Data downloads.
- WebSocket activity.
- Errors.
- Strategy execution.
- Backtesting runs.

# 5. BACKTESTING MODULE

These are common utilities that can be imported by any strategy notebook.

## performance.py

Calculate:
- Total return.
- CAGR.
- Win rate.
- Profit factor.
- Maximum drawdown.
- Average profit.
- Average loss.
- Sharpe ratio.
- Sortino ratio.
- Number of trades.
- Risk/reward statistics.

## trades.py

Provide:
- Complete trade history.
- Entry timestamp.
- Exit timestamp.
- Entry price.
- Exit price.
- Stop loss.
- Target.
- Position direction.
- P&L.
- Holding period.
- Trade-by-trade analysis.

## charts.py

Use:
- Plotly for equity curves, drawdown, portfolio performance and statistical charts.
- OpenAlgo Charts for candlestick charts, indicators, trade markers and supported market-replay functionality.

These utilities should work with any strategy's output without requiring strategy-specific modifications.

# 6. STRATEGY MODULE

Each strategy will have exactly two primary files.

Example:

```text
STRATEGIES/
└── MOMENTUM/
    ├── backtesting.ipynb
    └── live_simulation.py
```

## A. backtesting.ipynb

This is an independent Jupyter Notebook.

It must be possible to open and run this notebook directly without using main.py or another central launcher.

Responsibilities:

1. Define strategy parameters.
2. Select symbols.
3. Select timeframe.
4. Select historical date range.
5. Retrieve or load historical data.
6. Calculate indicators.
7. Generate entry and exit signals.
8. Simulate trades.
9. Apply brokerage, transaction costs and slippage.
10. Calculate performance.
11. Display trade history.
12. Display charts.
13. Generate backtesting reports.

The notebook can import:
- FYERS historical_data.py.
- BACKTESTING/performance.py.
- BACKTESTING/trades.py.
- BACKTESTING/charts.py.

## B. live_simulation.py

This is an independent Python script.

It must be possible to execute it directly.

Responsibilities:

1. Connect to FYERS live_data.py.
2. Subscribe to selected instruments.
3. Receive real-time ticks.
4. Construct candles from ticks.
5. Retrieve sufficient historical candles for indicator initialization.
6. Calculate indicators.
7. Generate entry and exit signals.
8. Monitor multiple symbols.
9. Track signals.
10. Manage hypothetical positions.
11. Apply stop loss and targets in paper simulation.
12. Generate Telegram alerts.
13. Display live charts using supported charting tools.

No actual broker orders will be placed in the initial version.

# 7. STRATEGY LOGIC AND CONSISTENCY

Each strategy must implement its own indicator calculations and entry/exit rules in its two primary files.

For example, the Momentum strategy's rules will be implemented in:

- MOMENTUM/backtesting.ipynb
- MOMENTUM/live_simulation.py

The two implementations must remain logically identical.

We are deliberately not introducing a separate strategy.py file or another shared strategy-logic file.

To maintain consistency:
- Use identical indicator formulas.
- Use identical entry conditions.
- Use identical exit conditions.
- Use identical parameter values.
- Test both implementations against the same historical candles.
- Compare generated signals.

This avoids unnecessary files while preserving consistency.

# 8. STANDARD MARKET DATA FORMAT

All broker data should eventually be normalized into a consistent format.

Standard candle columns:

| Column | Description |
|---|---|
| timestamp | Candle timestamp |
| symbol | Instrument symbol |
| open | Opening price |
| high | Highest price |
| low | Lowest price |
| close | Closing price |
| volume | Traded volume |
| oi | Open interest, where available |

Standard data rules:
- Use a consistent timezone convention.
- Sort candles chronologically.
- Avoid duplicate timestamps for the same instrument and timeframe.
- Handle missing candles carefully.
- Keep raw and processed data distinguishable.
- Never use future information in historical calculations.

# 9. SIGNAL CONVENTION

Strategies should use a consistent signal format.

Suggested columns:

- entry_signal
- exit_signal
- signal

Signal convention:

| Value | Meaning |
|---|---|
| 1 | Buy / Enter Long |
| -1 | Sell / Enter Short |
| 0 | No new signal |

For exit signals, define the direction of the position being closed consistently.

The strategy should return a complete Pandas DataFrame containing:
- Original market data.
- Calculated indicators.
- Entry signals.
- Exit signals.
- Combined signal column.

Signals should represent events, not continuously repeated conditions.

Confirmed live signals should normally be generated from completed candles.

# 10. DEVELOPMENT ROADMAP

Development will proceed one module at a time.

### Phase 1: FYERS connection
- Configure FYERS authentication.
- Test API access.
- Test historical data retrieval.
- Test live WebSocket connection.

### Phase 2: Historical data management
- Build historical_data.py.
- Retrieve OHLCV data.
- Support multiple symbols and timeframes.
- Save data as Parquet.
- Implement incremental updates.
- Validate missing and duplicate candles.

### Phase 3: First backtesting notebook
- Create MOMENTUM/backtesting.ipynb.
- Load historical data.
- Implement a sample strategy.
- Simulate trades.
- Calculate performance.
- Display charts.

### Phase 4: Live data management
- Build live_data.py.
- Subscribe to multiple symbols.
- Capture live ticks.
- Construct candles.
- Store live data.

### Phase 5: First live simulation
- Create MOMENTUM/live_simulation.py.
- Implement the same strategy rules.
- Generate live signals.
- Implement paper trading.
- Generate alerts.

### Phase 6: Additional strategies
- Build BREAKOUT.
- Build MEAN_REVERSION.
- Add further strategies using the same two-file structure.

### Phase 7: Advanced features
- Expired options backtesting.
- Options strategy research.
- Market-depth analysis.
- Footprint and volume analysis.
- Strategy optimization.
- Advanced reporting.

# 11. DEVELOPMENT PRINCIPLES

1. Keep the project simple.
2. Do not create unnecessary files.
3. Do not introduce a main.py.
4. Each backtesting notebook must run independently.
5. Each live simulation script must run independently.
6. FYERS is the only broker to implement initially.
7. Keep the system modular enough for future Zerodha and Dhan support.
8. Use SQLite and Parquet.
9. Use Plotly and OpenAlgo Charts.
10. Test each module before proceeding to the next.
11. Do not generate the entire project in one go.
12. Discuss architectural changes before introducing new folders or files.

---

# 12. CONTINUATION INSTRUCTIONS FOR CHATGPT

The following instructions should be used when continuing this project in a future conversation:

You are acting as the software architect and Python developer for my Quant Research Platform.

First, read and follow the complete architecture and requirements documented above.

Important project decisions:
- FYERS is the initial and only broker.
- SQLite and Parquet are the chosen storage technologies.
- Backtesting uses Jupyter Notebook (.ipynb).
- All other application files use Python (.py).
- No main.py or central application launcher.
- Each strategy has exactly two primary implementation files: backtesting.ipynb and live_simulation.py.
- Strategy logic is implemented independently in these two files and must remain consistent.
- Plotly and OpenAlgo Charts are the charting solutions.
- The initial system is for research, backtesting, live screening and paper trading, not actual broker order execution.

Development instructions:
1. Do not redesign the architecture without discussing it first.
2. Do not create unnecessary folders or files.
3. Do not write the entire project at once.
4. Work one module at a time.
5. Explain the purpose of each module before coding.
6. Write production-conscious, readable and well-commented Python code.
7. Include error handling and logging.
8. Test each module with a small practical example.
9. Preserve the agreed folder structure.
10. Do not assume API capabilities without checking current FYERS documentation.

**Our next development task:**

Start with BROKER/FYERS/config.py and BROKER/FYERS/historical_data.py.

First explain the authentication and historical-data retrieval design. Then implement and test the modules step by step.

Do not start implementing other modules until these are working.
