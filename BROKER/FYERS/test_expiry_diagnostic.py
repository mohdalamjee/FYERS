
from BROKER.FYERS.expired_options_data import FyersExpiredOptionsData
from BROKER.FYERS.token_manager import FyersTokenManager


def main():
    print("=" * 65)
    print("FYERS EXPIRY DATE HISTORICAL RANGE DIAGNOSTIC")
    print("=" * 65)

    token_manager = FyersTokenManager()

    api = FyersExpiredOptionsData(
        token_manager=token_manager,
        debug=False
    )

    tests = [
        ("Original failed range",
         "2024-12-08", "2025-12-08"),

        ("Same start, shorter range",
         "2024-12-08", "2025-03-31"),

        ("December 2024 only",
         "2024-12-08", "2024-12-31"),

        ("January 2025 only",
         "2025-01-01", "2025-01-31"),

        ("Start one day later",
         "2024-12-09", "2025-12-09"),
    ]

    for name, start, end in tests:
        print("\n" + "=" * 65)
        print(name)
        print(f"From: {start}")
        print(f"To  : {end}")
        print("=" * 65)

        request_data = {
            "symbol": "NSE:NIFTY50-INDEX",
            "range_from": start,
            "range_to": end,
            "date_format": "1",
        }

        try:
            response = api.client.expiry_dates(request_data)

            print("Response status:", response.get("s"))
            print("Response code:", response.get("code"))
            print("Message:", response.get("message"))

            if response.get("s") == "ok":
                expiry_dates = (
                    response.get("data", {})
                    .get("expiry_dates", {})
                    .get("options", [])
                )

                unique_dates = sorted(set(expiry_dates))

                print("Total expiries:", len(expiry_dates))
                print("Unique expiries:", len(unique_dates))
                print("First expiry:", unique_dates[0] if unique_dates else None)
                print("Last expiry:", unique_dates[-1] if unique_dates else None)
            else:
                print("Full response:", response)

        except Exception as exc:
            print("EXCEPTION:", repr(exc))


if __name__ == "__main__":
    main()
