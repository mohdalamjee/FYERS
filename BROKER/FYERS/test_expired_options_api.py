
from datetime import date, timedelta
import traceback

from BROKER.FYERS.expired_options_data import (
    FyersExpiredOptionsData,
)
from BROKER.FYERS.token_manager import FyersTokenManager


def main():

    print("=" * 65)
    print("FYERS EXPIRED OPTIONS - LIVE API INTEGRATION TEST")
    print("=" * 65)

    underlying = "NIFTY"

    # ---------------------------------------------------------
    # 1. Authenticate
    # ---------------------------------------------------------

    print("\n[1/4] Authenticating with FYERS...")

    token_manager = FyersTokenManager()

    api = FyersExpiredOptionsData(
        token_manager=token_manager
    )

    print("Authentication successful.")

    # ---------------------------------------------------------
    # 2. Fetch expiry dates
    # ---------------------------------------------------------

    print("\n[2/4] Fetching expired NIFTY expiry dates...")

    end_date = date.today() - timedelta(days=1)
    start_date = end_date - timedelta(days=730)

    print(f"Underlying : {underlying}")
    print(f"From       : {start_date}")
    print(f"To         : {end_date}")

    expiry_dates = api.get_expiry_dates(
        underlying=underlying,
        start_date=start_date,
        end_date=end_date,
    )

    if not expiry_dates:
        print("\nNo expiry dates returned by FYERS.")
        return

    print(f"\nTotal expiry dates found: {len(expiry_dates)}")
    print("Recent expiry dates:")

    for expiry in expiry_dates[-10:]:
        print("  ", expiry)

    # ---------------------------------------------------------
    # 3. Fetch expired option contracts
    # ---------------------------------------------------------

    print("\n[3/4] Fetching expired option contracts...")

    expired_expiries = [
        expiry
        for expiry in expiry_dates
        if date.fromisoformat(expiry) < end_date
    ]

    if not expired_expiries:
        print("No past expiry dates available.")
        return

    selected_expiry = expired_expiries[-1]

    print(f"Selected expiry: {selected_expiry}")

    contracts = api.get_expired_option_contracts(
        underlying=underlying,
        expiry_date=selected_expiry,
    )

    if not contracts:
        print("No contracts returned for this expiry.")
        return

    print(f"\nTotal contracts found: {len(contracts)}")

    ce_contracts = [
        contract for contract in contracts
        if contract.upper().endswith("CE")
    ]

    pe_contracts = [
        contract for contract in contracts
        if contract.upper().endswith("PE")
    ]

    print(f"CE contracts: {len(ce_contracts)}")
    print(f"PE contracts: {len(pe_contracts)}")

    print("\nSample contracts:")

    for contract in contracts[:10]:
        print("  ", contract)

    # ---------------------------------------------------------
    # 4. Download one contract's historical data
    # ---------------------------------------------------------

    print("\n[4/4] Downloading historical option candles...")

    sample_contracts = ce_contracts or pe_contracts

    if not sample_contracts:
        print("No CE/PE contract symbols found.")
        return

    contract_symbol = sample_contracts[0]

    print(f"Selected contract: {contract_symbol}")

    expiry = date.fromisoformat(selected_expiry)

    history_start = expiry - timedelta(days=7)
    history_end = expiry

    print(f"History start: {history_start}")
    print(f"History end  : {history_end}")

    df = api.get_expired_option_history(
        contract_symbol=contract_symbol,
        resolution="1",
        start_date=history_start,
        end_date=history_end,
        include_oi=True,
        include_greeks=True,
        save=True,
    )

    if df.empty:
        print("\nFYERS returned no historical candles.")
        return

    print("\n" + "=" * 65)
    print("HISTORICAL DATA DOWNLOAD SUCCESSFUL")
    print("=" * 65)

    print(f"\nContract       : {contract_symbol}")
    print(f"Total candles  : {len(df)}")
    print(f"First timestamp: {df['timestamp'].min()}")
    print(f"Last timestamp : {df['timestamp'].max()}")

    print("\nAvailable columns:")
    print(df.columns.tolist())

    print("\nFirst five candles:")
    print(df.head().to_string(index=False))

    print("\nLast five candles:")
    print(df.tail().to_string(index=False))

    file_path = api._get_history_file_path(
        contract_symbol,
        "1",
    )

    print("\nParquet saved at:")
    print(file_path)

    print("\nLIVE API TEST COMPLETED SUCCESSFULLY.")


if __name__ == "__main__":

    try:
        main()

    except Exception as exc:
        print("\nLIVE API TEST FAILED")
        print(f"Error: {exc}")
        traceback.print_exc()
