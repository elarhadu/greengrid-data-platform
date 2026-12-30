import json
from datetime import timedelta

import numpy as np
import pandas as pd

from greengrid.utils.config import ROOT_DIR
from greengrid.utils.http import create_session


URL = (
    "https://data.elexon.co.uk"
    "/bmrs/api/v1/datasets/MID/stream"
)

RAW_DIRECTORY = ROOT_DIR / "data/raw/prices"

RAW_DIRECTORY.mkdir(
    parents=True,
    exist_ok=True,
)

PROVIDERS = [
    "APXMIDP",
    "N2EXMIDP",
]

REQUIRED_COLUMNS = {
    "dataset",
    "startTime",
    "dataProvider",
    "settlementDate",
    "settlementPeriod",
    "price",
    "volume",
}

BUSINESS_KEY = [
    "settlementDate",
    "settlementPeriod",
    "dataProvider",
]

TEST_WINDOWS = [
    ("winter_day", "2025-01-01", 1),
    ("spring_dst", "2025-03-30", 1),
    ("summer_day", "2025-07-15", 1),
    ("autumn_dst", "2025-10-26", 1),
    ("christmas_day", "2025-12-25", 1),
    ("summer_2026", "2026-06-15", 1),
    ("seven_days", "2025-01-01", 7),
    ("thirty_one_days", "2025-01-01", 31),
    ("ninety_days", "2025-04-01", 90),
]


# ============================================================
# 1. SETTLEMENT WINDOW CONSTRUCTION
# ============================================================

def build_window(
    start_date: str,
    number_of_days: int,
):
    local_start = pd.Timestamp(start_date)

    local_end = (
        local_start
        + timedelta(days=number_of_days)
    )

    start_utc = (
        local_start
        .tz_localize("Europe/London")
        .tz_convert("UTC")
    )

    end_utc = (
        local_end
        .tz_localize("Europe/London")
        .tz_convert("UTC")
    )

    expected_timestamps = pd.date_range(
        start=start_utc,
        end=end_utc,
        freq="30min",
        inclusive="left",
    )

    parameters = {
        "from": start_utc.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "to": (
            end_utc - pd.Timedelta(minutes=30)
        ).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    return parameters, expected_timestamps


# ============================================================
# 2. API REQUEST AND RESPONSE VALIDATION
# ============================================================

def fetch_window(
    session,
    name: str,
    start_date: str,
    number_of_days: int,
):
    parameters, expected_timestamps = build_window(
        start_date,
        number_of_days,
    )

    print("\n" + "=" * 70)
    print(f"TEST: {name.upper()}")
    print("=" * 70)

    print(f"Local start date: {start_date}")
    print(f"Number of days: {number_of_days}")
    print(f"Request parameters: {parameters}")

    response = session.get(
        URL,
        params=parameters,
        timeout=60,
    )

    print(f"HTTP status: {response.status_code}")

    print(
        "Response time: "
        f"{response.elapsed.total_seconds():.3f}s"
    )

    print(
        f"Response size: "
        f"{len(response.content):,} bytes"
    )

    if not response.ok:
        print(f"API error: {response.text}")

        return {
            "test": name,
            "status": response.status_code,
            "days": number_of_days,
            "expected": (
                len(expected_timestamps)
                * len(PROVIDERS)
            ),
            "observed": None,
            "missing": None,
            "unexpected": None,
            "duplicate_keys": None,
        }

    payload = response.json()

    if not isinstance(payload, list):
        raise ValueError(
            "Expected a JSON array."
        )

    output_file = (
        RAW_DIRECTORY
        / f"mid_probe_{name}.json"
    )

    output_file.write_bytes(response.content)

    df = pd.DataFrame(payload)

    if df.empty:
        df = pd.DataFrame(
            columns=sorted(REQUIRED_COLUMNS)
        )

    missing_columns = (
        REQUIRED_COLUMNS - set(df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    print(f"Raw records: {len(df):,}")
    print(f"Sample saved: {output_file.name}")

    # ========================================================
    # 3. SCHEMA AND BUSINESS KEY VALIDATION
    # ========================================================

    print("\nSchema and key validation:")

    print(
        "Missing required values: "
        f"{df[list(REQUIRED_COLUMNS)].isna().sum().sum():,}"
    )

    print(
        "Unexpected dataset identifiers: "
        f"{df['dataset'].ne('MID').sum():,}"
    )

    print(
        "Exact duplicate records: "
        f"{df.duplicated().sum():,}"
    )

    duplicate_keys = int(
        df.duplicated(BUSINESS_KEY).sum()
    )

    print(
        f"Repeated business keys: "
        f"{duplicate_keys:,}"
    )

    df["timestamp"] = pd.to_datetime(
        df["startTime"],
        errors="coerce",
        utc=True,
    )

    print(
        "Invalid start timestamps: "
        f"{df['timestamp'].isna().sum():,}"
    )

    unknown_providers = sorted(
        set(df["dataProvider"].dropna())
        - set(PROVIDERS)
    )

    print(
        f"Unknown providers: "
        f"{unknown_providers}"
    )

    # ========================================================
    # 4. EXPECTED SETTLEMENT CALENDAR
    # ========================================================

    calendar = pd.DataFrame({
        "timestamp": expected_timestamps,
    })

    calendar["settlementDate"] = (
        calendar["timestamp"]
        .dt.tz_convert("Europe/London")
        .dt.strftime("%Y-%m-%d")
    )

    calendar["settlementPeriod"] = (
        calendar.groupby("settlementDate")
        .cumcount()
        + 1
    )

    expected = calendar.merge(
        pd.DataFrame({
            "dataProvider": PROVIDERS,
        }),
        how="cross",
    )

    expected_keys = pd.MultiIndex.from_frame(
        expected[BUSINESS_KEY]
    )

    observed_keys = pd.MultiIndex.from_frame(
        df[BUSINESS_KEY]
    ).unique()

    missing_keys = expected_keys.difference(
        observed_keys
    )

    unexpected_keys = observed_keys.difference(
        expected_keys
    )

    matched_keys = expected_keys.intersection(
        observed_keys
    )

    completeness = (
        len(matched_keys)
        / len(expected_keys)
        * 100
    )

    print("\nSettlement coverage:")

    print(
        "Expected settlement periods: "
        f"{len(expected_timestamps):,}"
    )

    print(
        f"Expected records: "
        f"{len(expected_keys):,}"
    )

    print(
        f"Observed unique keys: "
        f"{len(observed_keys):,}"
    )

    print(
        f"Missing keys: {len(missing_keys):,}"
    )

    print(
        "Unexpected keys: "
        f"{len(unexpected_keys):,}"
    )

    print(
        f"Completeness: {completeness:.4f}%"
    )

    if len(missing_keys):
        print("\nFirst missing keys:")
        print(missing_keys[:10].tolist())

    if len(unexpected_keys):
        print("\nFirst unexpected keys:")
        print(unexpected_keys[:10].tolist())

    # ========================================================
    # 5. TIMESTAMP RECONCILIATION
    # ========================================================

    timestamp_check = df.merge(
        calendar,
        on=[
            "settlementDate",
            "settlementPeriod",
        ],
        how="left",
        suffixes=("_actual", "_expected"),
    )

    timestamp_mismatches = int(
        (
            timestamp_check["timestamp_actual"]
            != timestamp_check["timestamp_expected"]
        ).sum()
    )

    print(
        "Settlement timestamp mismatches: "
        f"{timestamp_mismatches:,}"
    )

    # ========================================================
    # 6. PRICE AND VOLUME QUALITY
    # ========================================================

    print("\nNumeric quality:")

    for column in ["price", "volume"]:

        original = df[column]

        numeric = pd.Series(
            pd.to_numeric(
                original,
                errors="coerce",
            ),
            index=df.index,
        )

        invalid = int(
            (
                original.notna()
                & numeric.isna()
            ).sum()
        )

        non_finite = int(
            (
                numeric.notna()
                & ~np.isfinite(numeric)
            ).sum()
        )

        print(
            f"{column}: "
            f"missing={original.isna().sum():,}, "
            f"invalid={invalid:,}, "
            f"non_finite={non_finite:,}"
        )

        df[column] = numeric.replace(
            [np.inf, -np.inf],
            np.nan,
        )

    print(
        "Negative volumes: "
        f"{df['volume'].lt(0).sum():,}"
    )

    print(
        "Non-zero prices with zero volume: "
        f"{(df['price'].notna() & df['price'].ne(0) & df['volume'].eq(0)).sum():,}"
    )

    # ========================================================
    # 7. PROVIDER ACTIVITY
    # ========================================================

    provider_summary = []

    for provider, group in df.groupby(
        "dataProvider"
    ):

        active = group.loc[
            group["volume"].gt(0)
            & group["price"].notna()
        ]

        total_volume = active["volume"].sum()

        weighted_price = (
            (
                active["price"]
                * active["volume"]
            ).sum()
            / total_volume
            if total_volume > 0
            else np.nan
        )

        provider_summary.append({
            "provider": provider,
            "records": len(group),
            "active_records": len(active),
            "zero_volume": int(
                group["volume"].eq(0).sum()
            ),
            "zero_price_positive_volume": int(
                (
                    group["price"].eq(0)
                    & group["volume"].gt(0)
                ).sum()
            ),
            "negative_active_prices": int(
                active["price"].lt(0).sum()
            ),
            "min_active_price": (
                active["price"].min()
            ),
            "max_active_price": (
                active["price"].max()
            ),
            "mean_active_price": (
                active["price"].mean()
            ),
            "weighted_active_price": (
                weighted_price
            ),
            "total_active_volume": (
                total_volume
            ),
        })

    print("\nProvider activity summary:")

    if provider_summary:
        print(
            pd.DataFrame(provider_summary)
            .round(4)
            .to_string(index=False)
        )
    else:
        print("No provider records returned.")

    return {
        "test": name,
        "status": response.status_code,
        "days": number_of_days,
        "expected": len(expected_keys),
        "observed": len(observed_keys),
        "missing": len(missing_keys),
        "unexpected": len(unexpected_keys),
        "duplicate_keys": duplicate_keys,
    }


# ============================================================
# 8. EXECUTE EXPLORATION
# ============================================================

def main():

    results = []

    with create_session() as session:

        for name, start_date, days in TEST_WINDOWS:

            try:
                result = fetch_window(
                    session,
                    name,
                    start_date,
                    days,
                )

                results.append(result)

            except Exception as exc:

                print(
                    f"\nTest failed: {name}"
                )

                print(
                    f"{type(exc).__name__}: {exc}"
                )

                results.append({
                    "test": name,
                    "status": "ERROR",
                    "days": days,
                    "error": str(exc),
                })

    print("\n" + "=" * 70)
    print("9. EXTENDED EXPLORATION SUMMARY")
    print("=" * 70)

    summary = pd.DataFrame(results)

    print(
        summary.to_string(index=False)
    )

    print(
        "\nExtended MID exploration completed."
    )


if __name__ == "__main__":
    main()