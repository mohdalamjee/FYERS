# FYERS Expired Options Historical Data System
## Technical Documentation — Version 1.0

**Project:** QUANT_LIVE_DATA  
**Broker:** FYERS  
**Language:** Python 3.12  
**Data format:** Parquet  
**Progress tracking:** JSON  
**Timezone:** Asia/Kolkata (IST)

---

## 1. Project Objective

The objective is to build a historical options data collection system for:

- NIFTY
- BANKNIFTY
- All available expired option contracts
- Call Options (CE)
- Put Options (PE)
- Approximately two years of historical data

The system collects one-minute historical candles from the FYERS API.

Higher timeframes will be generated later using a common timeframe aggregation engine.

## 2. System Architecture

The system has two main modules.

### A. `expired_options_data.py`

Location:

`BROKER/FYERS/expired_options_data.py`

This is the API and historical data access layer.

Responsibilities:

1. Authenticate through the existing FYERS token manager.
2. Connect to the FYERS API.
3. Retrieve historical expiry dates.
4. Retrieve expired option contracts.
5. Download historical option candles.
6. Parse OHLCV, OI, IV and Greeks.
7. Save historical data into Parquet files.
8. Load previously saved historical data.

Important class:

`FyersExpiredOptionsData`

Main methods:

| Method | Responsibility |
|---|---|
| `get_expiry_dates()` | Retrieves expiry dates for an underlying |
| `get_expired_option_contracts()` | Retrieves expired option contracts for an expiry |
| `get_expired_option_history()` | Downloads historical candles |
| `load_saved_history()` | Loads saved historical data |

### B. `expired_options_downloader.py`

Location:

`BROKER/FYERS/expired_options_downloader.py`

This is the bulk download orchestration layer.

Important class:

`ExpiredOptionsDownloader`

Responsibilities:

1. Discover expiry dates.
2. Discover CE and PE contracts.
3. Download historical data for each contract.
4. Divide downloads into manageable date chunks.
5. Maintain download progress.
6. Skip previously completed chunks.
7. Retry failed chunks.
8. Generate download summaries.

Main methods:

| Method | Responsibility |
|---|---|
| `download_contract()` | Downloads data for an individual contract |
| `download_expiry()` | Processes all contracts for one expiry |
| `download_underlying()` | Processes all expiries for NIFTY or BANKNIFTY |
| `download_all()` | Starts downloads for selected underlyings |
| `get_progress()` | Returns current progress |
| `default_date_range()` | Generates the default two-year date range |

## 3. Data Configuration

The downloader currently uses:

| Parameter | Configuration |
|---|---|
| Underlyings | NIFTY, BANKNIFTY |
| Resolution | 1 minute |
| API resolution | `"1"` |
| Include OI | True |
| Include Greeks | True |
| Historical range | Approximately 2 years |
| Storage | Parquet |
| Timezone | IST |

### Historical data fields

**Core fields**

- timestamp
- symbol
- open
- high
- low
- close
- volume

**Optional fields**

- open_interest
- implied_volatility
- delta
- gamma
- theta
- vega

## 4. Historical Download Workflow

The workflow is:

1. Start `download_all()`.
2. Retrieve expiry dates for NIFTY.
3. Retrieve contracts for each expiry.
4. Process each option contract.
5. Divide its historical date range into chunks.
6. Request one-minute historical data from FYERS.
7. Parse the response.
8. Save successful data into Parquet.
9. Update the JSON progress manifest.
10. Repeat for BANKNIFTY.

## 5. Date Chunking

The existing FYERS historical data module uses:

| Resolution | Maximum request range |
|---|---:|
| Intraday | 100 days |
| Daily / Weekly | 366 days |
| 5-second | 30 days |

The current downloader uses one-minute candles, so it uses 100-day chunks.

Date chunks are inclusive and non-overlapping.

Example:

Requested range:

2025-01-01 to 2025-04-11

Generated chunks:

- 2025-01-01 to 2025-04-10
- 2025-04-11 to 2025-04-11

This prevents missing or overlapping dates.

## 6. Data Storage Structure

The existing default data directory is:

`DATABASE/historical_data/expired_options/`

Example:

```text
DATABASE/
└── historical_data/
    └── expired_options/
        ├── NSE_NIFTY25MAR23000CE/
        │   └── 1/
        │       └── history.parquet
        │
        ├── NSE_NIFTY25MAR23000PE/
        │   └── 1/
        │       └── history.parquet
        │
        └── NSE_BANKNIFTY25MAR48000CE/
            └── 1/
                └── history.parquet
```

Each contract has its own directory.

Each timeframe has a separate directory. Currently, only one-minute data is downloaded.

## 7. Progress Management

The downloader maintains a JSON progress file:

`DATABASE/historical_data/expired_options/download_progress.json`

Progress is tracked using:

- Contract symbol
- Resolution
- Start date
- End date
- OI configuration
- Greeks configuration

### Current status values

| Status | Meaning |
|---|---|
| running | Download is in progress |
| completed | All chunks processed, with at least one containing data |
| no_data | No historical candles returned |
| failed | A download chunk failed |
| skipped | Previously completed or previously empty download was skipped |

The downloader also maintains individual chunk records.

**Important:** Chunk-level recovery has been implemented in the downloader, but dedicated interruption-and-restart tests are still pending.

## 8. Test Files

### Historical data tests

`BROKER/FYERS/test_expired_options_data.py`

Latest confirmed result:

**16/16 tests passed.**

### Bulk downloader tests

`BROKER/FYERS/test_expired_options_downloader.py`

Tests cover:

- Initialization
- Date normalization
- Invalid date ranges
- Successful downloads
- Skipping completed contracts
- Failed download retries
- Empty API responses
- No-data handling
- Progress persistence
- Expiry discovery
- Contract discovery
- Underlying validation
- Download summary

The test setup uses mock API responses.

Latest reported result: test execution successful after updating the mock date-chunking configuration.

## 9. Running the Tests

From the project root:

```powershell
python -m BROKER.FYERS.test_expired_options_data
```

```powershell
python -m BROKER.FYERS.test_expired_options_downloader
```

Do not start the full historical download until the remaining recovery tests are completed.

## 10. Planned Timeframe Aggregation

Only one-minute data will be downloaded.

A future module will convert it into:

- 2-minute
- 3-minute
- 5-minute
- 10-minute
- 15-minute
- 20-minute
- 30-minute
- 45-minute
- 60-minute
- 120-minute
- 180-minute
- 240-minute
- Daily
- Weekly

The aggregation engine will use:

| Field | Aggregation rule |
|---|---|
| Open | First candle |
| High | Maximum |
| Low | Minimum |
| Close | Last candle |
| Volume | Sum |
| OI | Last available value |
| IV | Last available value |
| Greeks | Last available value |

Intraday candles must align with the Indian market session beginning at 09:15 IST.

## 11. Remaining Development Tasks

### Next development session

1. Add multi-chunk interruption tests.
2. Simulate two successful chunks followed by one failed chunk.
3. Restart the downloader.
4. Verify that successful chunks are skipped.
5. Verify that only the failed chunk is retried.
6. Test mixed successful and no-data chunks.

### Before real bulk downloading

1. Verify the chunk-level recovery behaviour.
2. Add controlled API retry and backoff.
3. Strengthen saved-data validation.
4. Run a small real-data test.
5. Verify the downloaded Parquet files.
6. Only then start the larger NIFTY and BANKNIFTY historical collection.

### Future modules

- `timeframe_aggregator.py`
- `test_timeframe_aggregator.py`

These will eventually connect to the Common Market Data Service.

---

## 12. Current Development Status

| Component | Status |
|---|---|
| FYERS authentication | Completed |
| Expiry date retrieval | Completed |
| Expired contract retrieval | Completed |
| Historical API integration | Completed |
| OHLCV parsing | Completed |
| OI and Greeks parsing | Completed |
| Parquet storage | Completed |
| IST timestamp handling | Completed |
| Bulk downloader | Initial implementation completed |
| Basic downloader tests | Successful |
| Multi-chunk recovery tests | Pending |
| Full historical collection | Not started |
| Timeframe aggregation | Planned |

**Current stopping point:** The next task is to test multi-chunk interruption and recovery in `ExpiredOptionsDownloader`.

**Development principle:** Keep the system modular, test each component independently, reuse the existing FYERS infrastructure, and avoid unnecessary complexity.