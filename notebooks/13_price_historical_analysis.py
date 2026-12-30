import hashlib
import json
import re

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.ingestion.prices import validate_payload


# ============================================================
# 1. CONFIGURATION
# ============================================================

config = load_config()["sources"]["prices"]

RAW_DIR = ROOT_DIR / config["raw_directory"]

START_DATE = date.fromisoformat(
    config["historical"]["start_date"]
)

END_DATE = date.fromisoformat(
    config["historical"]["end_date"]
)

PROVIDERS = config["data_providers"]

SETTLEMENT_TZ = ZoneInfo(
    config["settlement_timezone"]
)

BUSINESS_KEY = [
    "settlementDate",
    "settlementPeriod",
    "dataProvider",
]

PERIOD_KEY = [
    "settlementDate",
    "settlementPeriod",
]

FILE_PATTERN = re.compile(
    r"mid_(\d{8})_(\d{8})\.json"
)

pd.set_option("display.max_columns", None)
pd.set_option("display.width", 200)
pd.set_option("display.max_rows", 100)

checks = []
file_issues = []
batch_records = []
frames = []


def section(title):

    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def check(name, condition):

    passed = bool(condition)

    checks.append({
        "check": name,
        "passed": passed,
    })

    status = "PASS" if passed else "FAIL"

    print(f"[{status}] {name}")


# ============================================================
# 2. INDEPENDENT SETTLEMENT CALENDAR
# ============================================================

def create_expected_calendar(start_date, end_date):

    rows = []

    current_date = start_date

    while current_date <= end_date:

        local_start = datetime.combine(
            current_date,
            time.min,
            tzinfo=SETTLEMENT_TZ,
        )

        local_end = datetime.combine(
            current_date + timedelta(days=1),
            time.min,
            tzinfo=SETTLEMENT_TZ,
        )

        current_timestamp = local_start.astimezone(
            timezone.utc
        )

        end_timestamp = local_end.astimezone(
            timezone.utc
        )

        period = 1

        while current_timestamp < end_timestamp:

            rows.append({
                "settlementDate": (
                    current_date.isoformat()
                ),
                "settlementPeriod": period,
                "expected_timestamp": current_timestamp,
            })

            current_timestamp += timedelta(minutes=30)

            period += 1

        current_date += timedelta(days=1)

    return pd.DataFrame(rows)


section("HISTORICAL SETTLEMENT CALENDAR")

calendar = create_expected_calendar(
    START_DATE,
    END_DATE,
)

expected_records = calendar.merge(
    pd.DataFrame({
        "dataProvider": PROVIDERS,
    }),
    how="cross",
)

expected_period_count = len(calendar)

expected_record_count = len(expected_records)

print(f"Start date: {START_DATE}")
print(f"End date: {END_DATE}")

print(
    f"Calendar days: "
    f"{(END_DATE - START_DATE).days + 1:,}"
)

print(
    f"Expected settlement periods: "
    f"{expected_period_count:,}"
)

print(
    f"Expected provider records: "
    f"{expected_record_count:,}"
)


# ============================================================
# 3. RAW FILE DISCOVERY
# ============================================================

section("RAW FILE DISCOVERY")

raw_files = []

excluded_files = []

for path in sorted(RAW_DIR.glob("*.json")):

    if path.name.endswith(".metadata.json"):
        continue

    match = FILE_PATTERN.fullmatch(path.name)

    if match is None:

        excluded_files.append(path.name)

        continue

    batch_start = datetime.strptime(
        match.group(1),
        "%Y%m%d",
    ).date()

    batch_end = datetime.strptime(
        match.group(2),
        "%Y%m%d",
    ).date()

    if (
        batch_start < START_DATE
        or batch_end > END_DATE
        or batch_start > batch_end
    ):

        excluded_files.append(path.name)

        continue

    raw_files.append((
        path,
        batch_start,
        batch_end,
    ))

metadata_files = list(
    RAW_DIR.glob("mid_*.metadata.json")
)

orphan_metadata = [
    path.name
    for path in metadata_files
    if not path.with_name(
        path.name.replace(
            ".metadata.json",
            ".json",
        )
    ).exists()
]

print(f"Historical batches: {len(raw_files)}")

print(f"Excluded files: {len(excluded_files)}")

print(f"Orphan metadata: {len(orphan_metadata)}")

if excluded_files:

    print("\nExcluded files:")

    for filename in excluded_files:

        print(f"  {filename}")

if orphan_metadata:

    print("\nOrphan metadata files:")

    for filename in orphan_metadata:

        print(f"  {filename}")

check(
    "Historical raw files discovered",
    len(raw_files) > 0,
)

check(
    "No orphan metadata files",
    not orphan_metadata,
)


# ============================================================
# 4. FILE INTEGRITY AND METADATA VALIDATION
# ============================================================

section("FILE INTEGRITY AND METADATA VALIDATION")

for path, batch_start, batch_end in raw_files:

    try:

        metadata_path = path.with_suffix(
            ".metadata.json"
        )

        if not metadata_path.exists():

            raise FileNotFoundError(
                "Metadata file missing"
            )

        metadata = json.loads(
            metadata_path.read_text(
                encoding="utf-8"
            )
        )

        raw_bytes = path.read_bytes()

        checksum = hashlib.sha256(
            raw_bytes
        ).hexdigest()

        if checksum != metadata["sha256"]:

            raise ValueError(
                "SHA-256 checksum mismatch"
            )

        if len(raw_bytes) != metadata["file_size_bytes"]:

            raise ValueError(
                "File size mismatch"
            )

        if metadata["filename"] != path.name:

            raise ValueError(
                "Metadata filename mismatch"
            )

        if metadata["source_url"] != config["url"]:

            raise ValueError(
                "Source URL mismatch"
            )

        if metadata["dataset"] != config["dataset"]:

            raise ValueError(
                "Dataset identifier mismatch"
            )

        if metadata["units"] != config["units"]:

            raise ValueError(
                "Measurement units mismatch"
            )

        if metadata["data_providers"] != PROVIDERS:

            raise ValueError(
                "Provider configuration mismatch"
            )

        if (
            metadata["settlement_timezone"]
            != config["settlement_timezone"]
        ):

            raise ValueError(
                "Settlement timezone mismatch"
            )

        if (
            metadata["storage_timezone"]
            != config["storage_timezone"]
        ):

            raise ValueError(
                "Storage timezone mismatch"
            )

        if (
            metadata["settlement_start_date"]
            != batch_start.isoformat()
        ):

            raise ValueError(
                "Batch start date mismatch"
            )

        if (
            metadata["settlement_end_date"]
            != batch_end.isoformat()
        ):

            raise ValueError(
                "Batch end date mismatch"
            )

        batch_calendar = create_expected_calendar(
            batch_start,
            batch_end,
        )

        expected_parameters = {
            "from": (
                batch_calendar["expected_timestamp"]
                .iloc[0]
                .strftime("%Y-%m-%dT%H:%M:%SZ")
            ),
            "to": (
                batch_calendar["expected_timestamp"]
                .iloc[-1]
                .strftime("%Y-%m-%dT%H:%M:%SZ")
            ),
        }

        if (
            metadata["request_parameters"]
            != expected_parameters
        ):

            raise ValueError(
                "Request parameter mismatch"
            )

        ingested_at = pd.Timestamp(
            metadata["ingested_at_utc"]
        )

        if pd.isna(ingested_at) or ingested_at.tzinfo is None:

            raise ValueError(
                "Invalid ingestion timestamp"
            )

        payload = json.loads(raw_bytes)

        if len(payload) != metadata["row_count"]:

            raise ValueError(
                "Row count mismatch"
            )

        recalculated_metrics = validate_payload(
            payload,
            config,
            batch_start,
            batch_end,
        )

        for metric, value in recalculated_metrics.items():

            if metadata.get(metric) != value:

                raise ValueError(
                    f"Metadata metric mismatch: {metric}"
                )

        if recalculated_metrics["empty_response"]:

            raise ValueError(
                "Empty historical batch"
            )

        frame = pd.DataFrame(payload)

        frame["source_file"] = path.name

        frame["ingested_at_utc"] = (
            ingested_at.tz_convert("UTC")
        )

        frames.append(frame)

        batch_records.append({
            "filename": path.name,
            "start_date": batch_start,
            "end_date": batch_end,
            "row_count": len(frame),
            "expected_records": (
                recalculated_metrics["expected_records"]
            ),
            "missing_provider_records": (
                recalculated_metrics[
                    "missing_provider_records"
                ]
            ),
            "missing_settlement_periods": (
                recalculated_metrics[
                    "missing_settlement_periods"
                ]
            ),
            "periods_without_active_price": (
                recalculated_metrics[
                    "periods_without_active_price"
                ]
            ),
            "record_completeness_pct": (
                recalculated_metrics[
                    "record_completeness_pct"
                ]
            ),
            "active_price_coverage_pct": (
                recalculated_metrics[
                    "active_price_coverage_pct"
                ]
            ),
        })

        print(
            f"[PASS] {path.name}: "
            f"{len(frame):,} records"
        )

    except Exception as exc:

        file_issues.append({
            "filename": path.name,
            "error": str(exc),
        })

        print(
            f"[FAIL] {path.name}: {exc}"
        )

check(
    "All discovered batches passed integrity validation",
    len(batch_records) == len(raw_files),
)

check(
    "No file integrity issues",
    not file_issues,
)

if file_issues:

    print(
        pd.DataFrame(file_issues).to_string(index=False)
    )

    raise RuntimeError(
        "Historical file validation failed."
    )

if not frames:

    raise RuntimeError(
        "No valid historical data available."
    )

batch_summary: pd.DataFrame = pd.DataFrame(batch_records)

raw: pd.DataFrame = pd.concat(
    frames,
    ignore_index=True,
)

print(f"\nVerified batches: {len(batch_summary):,}")  # pyright: ignore[reportUndefinedVariable]

print(f"Combined raw records: {len(raw):,}")


# ============================================================
# 5. BATCH WINDOW RECONCILIATION
# ============================================================

section("BATCH WINDOW RECONCILIATION")

batch_summary = batch_summary.sort_values(
    "start_date"
).reset_index(drop=True)

covered_dates = []

for batch in batch_records:

    current_date = batch["start_date"]

    while current_date <= batch["end_date"]:

        covered_dates.append(current_date)

        current_date += timedelta(days=1)

expected_dates = {
    START_DATE + timedelta(days=offset)
    for offset in range(
        (END_DATE - START_DATE).days + 1
    )
}

missing_batch_dates = (
    expected_dates - set(covered_dates)
)

unexpected_batch_dates = (
    set(covered_dates) - expected_dates
)

overlapping_batch_dates = (
    len(covered_dates) - len(set(covered_dates))
)

check(
    "No missing historical batch dates",
    not missing_batch_dates,
)

check(
    "No unexpected historical batch dates",
    not unexpected_batch_dates,
)

check(
    "No overlapping historical batch dates",
    overlapping_batch_dates == 0,
)

check(
    "Combined row count matches batch metadata",
    len(raw) == batch_summary["row_count"].sum(),
)

print(
    batch_summary.to_string(
        index=False,
        float_format=lambda value: f"{value:.4f}",
    )
)


# ============================================================
# 6. SCHEMA AND NUMERIC VALIDATION
# ============================================================

section("SCHEMA AND NUMERIC VALIDATION")

required_columns = config["required_columns"]

missing_columns = (
    set(required_columns) - set(raw.columns)
)

check(
    "All required columns present",
    not missing_columns,
)

missing_values = raw[
    required_columns
].isna().sum()

print("\nMissing required values:")

print(missing_values.to_string())

check(
    "No missing required values",
    missing_values.sum() == 0,
)

raw["timestamp"] = pd.to_datetime(
    raw["startTime"],
    utc=True,
    errors="coerce",
)

raw["price"] = pd.to_numeric(
    raw["price"],
    errors="coerce",
)

raw["volume"] = pd.to_numeric(
    raw["volume"],
    errors="coerce",
)

invalid_timestamps = raw["timestamp"].isna().sum()

invalid_prices = (
    ~np.isfinite(raw["price"])
).sum()

invalid_volumes = (
    ~np.isfinite(raw["volume"])
).sum()

negative_volumes = (
    raw["volume"] < 0
).sum()

check(
    "No invalid timestamps",
    invalid_timestamps == 0,
)

check(
    "No invalid or non-finite prices",
    invalid_prices == 0,
)

check(
    "No invalid or non-finite volumes",
    invalid_volumes == 0,
)

check(
    "No negative trading volumes",
    negative_volumes == 0,
)

check(
    "All dataset identifiers are MID",
    raw["dataset"].eq("MID").all(),
)

check(
    "All providers are recognised",
    raw["dataProvider"].isin(PROVIDERS).all(),
)


# ============================================================
# 7. DUPLICATE AND CONFLICT ANALYSIS
# ============================================================

section("DUPLICATE AND CONFLICT ANALYSIS")

exact_duplicate_count = raw.duplicated(
    subset=required_columns
).sum()

repeated_key_count = raw.duplicated(
    subset=BUSINESS_KEY
).sum()

key_versions = (
    raw[
        BUSINESS_KEY + ["price", "volume"]
    ]
    .drop_duplicates()
    .groupby(BUSINESS_KEY)
    .size()
)

conflicting_keys = key_versions[
    key_versions > 1
]

print(
    f"Exact duplicate records: "
    f"{exact_duplicate_count:,}"
)

print(
    f"Repeated business key excess rows: "
    f"{repeated_key_count:,}"
)

print(
    f"Conflicting business keys: "
    f"{len(conflicting_keys):,}"
)

check(
    "No exact duplicate records",
    exact_duplicate_count == 0,
)

check(
    "No repeated business keys",
    repeated_key_count == 0,
)

check(
    "No conflicting price or volume versions",
    conflicting_keys.empty,
)

if not conflicting_keys.empty:

    print("\nConflicting business key sample:")

    print(conflicting_keys.head(20).to_string())

    raise RuntimeError(
        "Conflicting historical price records require review."
    )

data = raw.drop_duplicates(
    subset=BUSINESS_KEY
).copy()

print(
    f"Unique provider records: {len(data):,}"
)


# ============================================================
# 8. TIMESTAMP RECONCILIATION
# ============================================================

section("TIMESTAMP RECONCILIATION")

timestamp_check = data.merge(
    calendar,
    on=PERIOD_KEY,
    how="left",
    validate="many_to_one",
)

timestamp_mismatches = timestamp_check[
    timestamp_check["timestamp"]
    != timestamp_check["expected_timestamp"]
]

print(
    f"Settlement timestamp mismatches: "
    f"{len(timestamp_mismatches):,}"
)

check(
    "All timestamps match independent settlement calendar",
    timestamp_mismatches.empty,
)


# ============================================================
# 9. PROVIDER RECORD COMPLETENESS
# ============================================================

section("PROVIDER RECORD COMPLETENESS")

expected_keys = pd.MultiIndex.from_frame(
    expected_records[BUSINESS_KEY]
)

observed_keys = pd.MultiIndex.from_frame(
    data[BUSINESS_KEY]
)

missing_keys = expected_keys.difference(
    observed_keys
)

unexpected_keys = observed_keys.difference(
    expected_keys
)

missing_provider_records = (
    missing_keys.to_frame(index=False)
)

record_completeness = (
    len(observed_keys.intersection(expected_keys))
    / len(expected_keys)
    * 100
)

print(
    f"Expected provider records: "
    f"{len(expected_keys):,}"
)

print(
    f"Observed provider records: "
    f"{len(observed_keys):,}"
)

print(
    f"Missing provider records: "
    f"{len(missing_keys):,}"
)

print(
    f"Unexpected provider records: "
    f"{len(unexpected_keys):,}"
)

print(
    f"Record completeness: "
    f"{record_completeness:.6f}%"
)

check(
    "No unexpected provider business keys",
    len(unexpected_keys) == 0,
)

check(
    "Missing provider count matches batch metadata",
    len(missing_keys)
    == batch_summary["missing_provider_records"].sum(),
)

if not missing_provider_records.empty:

    print("\nMissing records by provider:")

    print(
        missing_provider_records
        .groupby("dataProvider")
        .size()
        .to_string()
    )

    print("\nMissing provider record sample:")

    print(
        missing_provider_records
        .head(20)
        .to_string(index=False)
    )


# ============================================================
# 10. ACTIVE PRICE COVERAGE
# ============================================================

section("ACTIVE PRICE COVERAGE")

data["is_active"] = data["volume"] > 0

data["is_negative_price"] = data["price"] < 0

data["is_zero_price"] = data["price"] == 0

data["is_zero_volume"] = data["volume"] == 0

active = data[
    data["is_active"]
].copy()

expected_periods = pd.MultiIndex.from_frame(
    calendar[PERIOD_KEY]
)

observed_periods = pd.MultiIndex.from_frame(
    data[PERIOD_KEY].drop_duplicates()
)

active_periods = pd.MultiIndex.from_frame(
    active[PERIOD_KEY].drop_duplicates()
)

missing_periods = expected_periods.difference(
    observed_periods
)

inactive_periods = expected_periods.difference(
    active_periods
)

active_coverage = (
    len(active_periods.intersection(expected_periods))
    / len(expected_periods)
    * 100
)

print(
    f"Expected settlement periods: "
    f"{len(expected_periods):,}"
)

print(
    f"Observed settlement periods: "
    f"{len(observed_periods):,}"
)

print(
    f"Missing entire settlement periods: "
    f"{len(missing_periods):,}"
)

print(
    f"Periods with active prices: "
    f"{len(active_periods):,}"
)

print(
    f"Periods without active prices: "
    f"{len(inactive_periods):,}"
)

print(
    f"Active price coverage: "
    f"{active_coverage:.6f}%"
)

check(
    "No entirely missing settlement periods",
    len(missing_periods) == 0,
)

check(
    "Missing settlement count matches batch metadata",
    len(missing_periods)
    == batch_summary["missing_settlement_periods"].sum(),
)

check(
    "Inactive period count matches batch metadata",
    len(inactive_periods)
    == batch_summary[
        "periods_without_active_price"
    ].sum(),
)

inactive_details = inactive_periods.to_frame(
    index=False
)

if not inactive_details.empty:

    inactive_details = inactive_details.merge(
        calendar,
        on=PERIOD_KEY,
        how="left",
    )

    inactive_details = inactive_details.merge(
        data.groupby(PERIOD_KEY).agg(
            observed_providers=("dataProvider", "nunique"),
            total_volume=("volume", "sum"),
        ).reset_index(),
        on=PERIOD_KEY,
        how="left",
    )

    inactive_details["observed_providers"] = (
        inactive_details["observed_providers"]
        .fillna(0)
        .astype(int)
    )

    inactive_details["reason"] = np.select(
        [
            inactive_details["observed_providers"].eq(0),
            inactive_details["observed_providers"].lt(
                len(PROVIDERS)
            ),
        ],
        [
            "All provider records missing",
            "Partial provider coverage; no positive volume",
        ],
        default="All providers reported; no positive volume",
    )

    print("\nSettlement periods without active prices:")

    print(
        inactive_details.to_string(index=False)
    )

    print("\nReasons:")

    print(
        inactive_details["reason"]
        .value_counts()
        .to_string()
    )


# ============================================================
# 11. DAYLIGHT SAVING TIME VALIDATION
# ============================================================

section("DAYLIGHT SAVING TIME VALIDATION")

daily_calendar = (
    calendar.groupby("settlementDate")
    .size()
    .rename("expected_periods")
    .reset_index()
)

dst_days = daily_calendar[
    daily_calendar["expected_periods"] != 48
]

dst_summary = []

for _, day in dst_days.iterrows():

    settlement_date = day["settlementDate"]

    expected_count = int(
        day["expected_periods"]
    )

    day_data = data[
        data["settlementDate"] == settlement_date
    ]

    day_active = active[
        active["settlementDate"] == settlement_date
    ]

    dst_summary.append({
        "settlement_date": settlement_date,
        "expected_periods": expected_count,
        "observed_periods": (
            day_data["settlementPeriod"].nunique()
        ),
        "expected_provider_records": (
            expected_count * len(PROVIDERS)
        ),
        "observed_provider_records": len(day_data),
        "active_periods": (
            day_active["settlementPeriod"].nunique()
        ),
    })

dst_summary = pd.DataFrame(dst_summary)

print(
    dst_summary.to_string(index=False)
)

check(
    "Expected DST days have 46 or 50 periods",
    dst_days["expected_periods"]
    .isin([46, 50])
    .all(),
)

check(
    "All DST settlement periods are represented",
    (
        dst_summary["expected_periods"]
        == dst_summary["observed_periods"]
    ).all(),
)


# ============================================================
# 12. PROVIDER ACTIVITY
# ============================================================

section("PROVIDER ACTIVITY")

provider_statistics = []

for provider in PROVIDERS:

    provider_data = data[
        data["dataProvider"] == provider
    ]

    provider_active = provider_data[
        provider_data["is_active"]
    ]

    provider_statistics.append({
        "provider": provider,
        "expected_records": expected_period_count,
        "observed_records": len(provider_data),
        "missing_records": (
            expected_period_count - len(provider_data)
        ),
        "active_records": len(provider_active),
        "zero_volume_records": (
            provider_data["is_zero_volume"].sum()
        ),
        "negative_active_prices": (
            provider_active["is_negative_price"].sum()
        ),
        "record_completeness_pct": (
            len(provider_data)
            / expected_period_count
            * 100
        ),
        "active_coverage_pct": (
            len(provider_active)
            / expected_period_count
            * 100
        ),
        "total_reported_volume_mwh": (
            provider_active["volume"].sum()
        ),
        "mean_active_price": (
            provider_active["price"].mean()
        ),
        "minimum_active_price": (
            provider_active["price"].min()
        ),
        "maximum_active_price": (
            provider_active["price"].max()
        ),
    })

provider_summary = pd.DataFrame(
    provider_statistics
)

print(
    provider_summary.to_string(
        index=False,
        float_format=lambda value: f"{value:,.4f}",
    )
)

active_provider_counts = (
    active.groupby(PERIOD_KEY)["dataProvider"]
    .nunique()
)

print("\nActive providers per settlement period:")

print(
    active_provider_counts
    .value_counts()
    .sort_index()
    .to_string()
)

print(
    f"\nPeriods with no active provider: "
    f"{len(inactive_periods):,}"
)


# ============================================================
# 13. PRICE AND VOLUME BUSINESS RULES
# ============================================================

section("PRICE AND VOLUME BUSINESS RULES")

negative_active = active[
    active["price"] < 0
]

zero_price_positive_volume = data[
    (data["price"] == 0)
    & (data["volume"] > 0)
]

zero_price_zero_volume = data[
    (data["price"] == 0)
    & (data["volume"] == 0)
]

nonzero_price_zero_volume = data[
    (data["price"] != 0)
    & (data["volume"] == 0)
]

print(f"Active provider records: {len(active):,}")

print(
    f"Negative active prices: "
    f"{len(negative_active):,}"
)

print(
    f"Zero prices with positive volume: "
    f"{len(zero_price_positive_volume):,}"
)

print(
    f"Zero prices with zero volume: "
    f"{len(zero_price_zero_volume):,}"
)

print(
    f"Non-zero prices with zero volume: "
    f"{len(nonzero_price_zero_volume):,}"
)

check(
    "No non-zero prices paired with zero volume",
    nonzero_price_zero_volume.empty,
)

print("\nActive provider price distribution (GBP/MWh):")

print(
    active["price"].describe(
        percentiles=[
            0.01,
            0.05,
            0.25,
            0.50,
            0.75,
            0.95,
            0.99,
        ]
    ).to_string()
)

print("\nPositive trading volume distribution (MWh):")

print(
    active["volume"].describe(
        percentiles=[
            0.01,
            0.05,
            0.25,
            0.50,
            0.75,
            0.95,
            0.99,
        ]
    ).to_string()
)

print("\nTen lowest active provider prices:")

print(
    active.nsmallest(10, "price")[
        BUSINESS_KEY + ["price", "volume"]
    ].to_string(index=False)
)

print("\nTen highest active provider prices:")

print(
    active.nlargest(10, "price")[
        BUSINESS_KEY + ["price", "volume"]
    ].to_string(index=False)
)


# ============================================================
# 14. ANALYTICAL SETTLEMENT PRICE SERIES
# ============================================================

section("ANALYTICAL SETTLEMENT PRICE SERIES")

# This is a project-defined volume-weighted price.
# It is not presented as Elexon's official calculated
# Market Index Price or an individual asset's revenue.

active["price_volume"] = (
    active["price"] * active["volume"]
)

settlement_prices = (
    active.groupby(PERIOD_KEY)
    .agg(
        total_reported_volume_mwh=("volume", "sum"),
        total_price_volume=("price_volume", "sum"),
        active_provider_count=("dataProvider", "nunique"),
    )
    .reset_index()
)

settlement_prices["analytical_price_gbp_mwh"] = (
    settlement_prices["total_price_volume"]
    / settlement_prices["total_reported_volume_mwh"]
)

market = calendar.merge(
    settlement_prices,
    on=PERIOD_KEY,
    how="left",
    validate="one_to_one",
)

market["has_active_price"] = (
    market["analytical_price_gbp_mwh"].notna()
)

market["active_provider_count"] = (
    market["active_provider_count"]
    .fillna(0)
    .astype(int)
)

market["is_negative_price"] = (
    market["analytical_price_gbp_mwh"] < 0
)

market["is_zero_price"] = (
    market["analytical_price_gbp_mwh"] == 0
)

market["year"] = (
    market["settlementDate"].str[:4]
)

market["month"] = (
    market["settlementDate"].str[:7]
)

check(
    "Analytical series has one row per expected period",
    len(market) == expected_period_count,
)

check(
    "Analytical series has unique settlement keys",
    not market.duplicated(PERIOD_KEY).any(),
)

check(
    "Unavailable prices remain null",
    market["analytical_price_gbp_mwh"].isna().sum()
    == len(inactive_periods),
)

check(
    "Analytical active coverage matches provider coverage",
    market["has_active_price"].sum()
    == len(active_periods),
)

print("\nAnalytical settlement price distribution:")

print(
    market["analytical_price_gbp_mwh"]
    .describe(
        percentiles=[
            0.01,
            0.05,
            0.25,
            0.50,
            0.75,
            0.95,
            0.99,
        ]
    )
    .to_string()
)

print(
    f"\nNegative-price settlement periods: "
    f"{market['is_negative_price'].sum():,}"
)


# ============================================================
# 15. MONTHLY AND ANNUAL MARKET STATISTICS
# ============================================================

section("MONTHLY AND ANNUAL MARKET STATISTICS")


def calculate_market_summary(frame, group_column):

    summary = (
        frame.groupby(group_column)
        .agg(
            expected_periods=(
                "settlementPeriod",
                "size",
            ),
            active_periods=(
                "has_active_price",
                "sum",
            ),
            mean_price=(
                "analytical_price_gbp_mwh",
                "mean",
            ),
            median_price=(
                "analytical_price_gbp_mwh",
                "median",
            ),
            minimum_price=(
                "analytical_price_gbp_mwh",
                "min",
            ),
            maximum_price=(
                "analytical_price_gbp_mwh",
                "max",
            ),
            price_std=(
                "analytical_price_gbp_mwh",
                "std",
            ),
            negative_price_periods=(
                "is_negative_price",
                "sum",
            ),
            zero_price_periods=(
                "is_zero_price",
                "sum",
            ),
            total_reported_volume_mwh=(
                "total_reported_volume_mwh",
                lambda values: values.sum(min_count=1),
            ),
            total_price_volume=(
                "total_price_volume",
                lambda values: values.sum(min_count=1),
            ),
        )
        .reset_index()
    )

    summary["missing_active_prices"] = (
        summary["expected_periods"]
        - summary["active_periods"]
    )

    summary["active_coverage_pct"] = (
        summary["active_periods"]
        / summary["expected_periods"]
        * 100
    )

    summary["negative_price_pct"] = (
        summary["negative_price_periods"]
        / summary["active_periods"].replace(0, np.nan)
        * 100
    )

    summary["volume_weighted_price"] = (
        summary["total_price_volume"]
        / summary["total_reported_volume_mwh"]
    )

    return summary.drop(
        columns=["total_price_volume"]
    )


monthly_summary = calculate_market_summary(
    market,
    "month",
)

annual_summary = calculate_market_summary(
    market,
    "year",
)

print("\nMonthly market statistics:")

print(
    monthly_summary.to_string(
        index=False,
        float_format=lambda value: f"{value:,.4f}",
    )
)

print("\nAnnual market statistics:")

print(
    annual_summary.to_string(
        index=False,
        float_format=lambda value: f"{value:,.4f}",
    )
)

check(
    "Monthly expected periods reconcile",
    monthly_summary["expected_periods"].sum()
    == expected_period_count,
)

check(
    "Monthly active periods reconcile",
    monthly_summary["active_periods"].sum()
    == len(active_periods),
)

check(
    "Annual expected periods reconcile",
    annual_summary["expected_periods"].sum()
    == expected_period_count,
)

check(
    "Annual active periods reconcile",
    annual_summary["active_periods"].sum()
    == len(active_periods),
)


# ============================================================
# 16. MONTHLY PROVIDER COVERAGE
# ============================================================

section("MONTHLY PROVIDER COVERAGE")

data["month"] = data["settlementDate"].str[:7]

expected_records["month"] = (
    expected_records["settlementDate"].str[:7]
)

monthly_provider_expected = (
    expected_records.groupby(
        ["month", "dataProvider"]
    )
    .size()
    .rename("expected_records")
    .reset_index()
)

monthly_provider_observed = (
    data.groupby(
        ["month", "dataProvider"]
    )
    .agg(
        observed_records=("dataProvider", "size"),
        active_records=("is_active", "sum"),
        zero_volume_records=("is_zero_volume", "sum"),
    )
    .reset_index()
)

monthly_provider_summary = (
    monthly_provider_expected.merge(
        monthly_provider_observed,
        on=["month", "dataProvider"],
        how="left",
    )
)

count_columns = [
    "observed_records",
    "active_records",
    "zero_volume_records",
]

monthly_provider_summary[count_columns] = (
    monthly_provider_summary[count_columns]
    .fillna(0)
    .astype(int)
)

monthly_provider_summary["missing_records"] = (
    monthly_provider_summary["expected_records"]
    - monthly_provider_summary["observed_records"]
)

monthly_provider_summary["record_completeness_pct"] = (
    monthly_provider_summary["observed_records"]
    / monthly_provider_summary["expected_records"]
    * 100
)

monthly_provider_summary["active_coverage_pct"] = (
    monthly_provider_summary["active_records"]
    / monthly_provider_summary["expected_records"]
    * 100
)

print(
    monthly_provider_summary.to_string(
        index=False,
        float_format=lambda value: f"{value:.4f}",
    )
)

check(
    "Monthly provider gaps reconcile",
    monthly_provider_summary["missing_records"].sum()
    == len(missing_keys),
)


# ============================================================
# 17. PRICE VOLATILITY
# ============================================================

section("PRICE VOLATILITY")

market = market.sort_values(
    "expected_timestamp"
).reset_index(drop=True)

market["price_change_gbp_mwh"] = (
    market["analytical_price_gbp_mwh"].diff()
)

# Missing prices are not forward-filled.
# Changes adjacent to unavailable observations remain null.

market["absolute_price_change"] = (
    market["price_change_gbp_mwh"].abs()
)

print("\nHalf-hourly price change distribution:")

print(
    market["price_change_gbp_mwh"]
    .describe(
        percentiles=[
            0.01,
            0.05,
            0.50,
            0.95,
            0.99,
        ]
    )
    .to_string()
)

print("\nTen largest absolute half-hourly price changes:")

print(
    market.nlargest(
        10,
        "absolute_price_change",
    )[
        [
            "expected_timestamp",
            "analytical_price_gbp_mwh",
            "price_change_gbp_mwh",
            "absolute_price_change",
        ]
    ].to_string(index=False)
)

monthly_volatility = (
    market.groupby("month")
    .agg(
        price_standard_deviation=(
            "analytical_price_gbp_mwh",
            "std",
        ),
        mean_absolute_price_change=(
            "absolute_price_change",
            "mean",
        ),
        maximum_absolute_price_change=(
            "absolute_price_change",
            "max",
        ),
    )
    .reset_index()
)

print("\nMonthly price volatility:")

print(
    monthly_volatility.to_string(
        index=False,
        float_format=lambda value: f"{value:,.4f}",
    )
)


# ============================================================
# 18. DATA QUALITY EXCEPTION SUMMARY
# ============================================================

section("DATA QUALITY EXCEPTION SUMMARY")

quality_exceptions = pd.DataFrame([
    {
        "exception": "Missing provider records",
        "count": len(missing_keys),
    },
    {
        "exception": "Entirely missing settlement periods",
        "count": len(missing_periods),
    },
    {
        "exception": "Periods without active prices",
        "count": len(inactive_periods),
    },
    {
        "exception": "Exact duplicate records",
        "count": exact_duplicate_count,
    },
    {
        "exception": "Repeated business key excess rows",
        "count": repeated_key_count,
    },
    {
        "exception": "Conflicting business keys",
        "count": len(conflicting_keys),
    },
    {
        "exception": "Timestamp mismatches",
        "count": len(timestamp_mismatches),
    },
    {
        "exception": "Negative trading volumes",
        "count": negative_volumes,
    },
    {
        "exception": "Non-zero prices with zero volume",
        "count": len(nonzero_price_zero_volume),
    },
])

print(
    quality_exceptions.to_string(index=False)
)

print(
    "\nNegative prices with positive volume are valid "
    "market observations, not data quality failures."
)

print(
    "Missing provider records and periods without "
    "positive-volume prices are retained as coverage "
    "exceptions."
)


# ============================================================
# 19. FINAL VALIDATION SUMMARY
# ============================================================

section("FINAL HISTORICAL VALIDATION SUMMARY")

check_results = pd.DataFrame(checks)

passed_checks = int(
    check_results["passed"].sum()
)

failed_checks = len(check_results) - passed_checks

check_results["status"] = np.where(
    check_results["passed"],
    "PASS",
    "FAIL",
)

print(
    check_results[
        ["check", "status"]
    ].to_string(index=False)
)

print(f"\nHistorical start: {START_DATE}")

print(f"Historical end: {END_DATE}")

print(f"Verified batches: {len(batch_summary):,}")

print(f"Raw records: {len(raw):,}")

print(f"Unique provider records: {len(data):,}")

print(
    f"Expected provider records: "
    f"{expected_record_count:,}"
)

print(
    f"Missing provider records: "
    f"{len(missing_keys):,}"
)

print(
    f"Record completeness: "
    f"{record_completeness:.6f}%"
)

print(
    f"Expected settlement periods: "
    f"{expected_period_count:,}"
)

print(
    f"Periods with active prices: "
    f"{len(active_periods):,}"
)

print(
    f"Periods without active prices: "
    f"{len(inactive_periods):,}"
)

print(
    f"Active price coverage: "
    f"{active_coverage:.6f}%"
)

print(f"Passed checks: {passed_checks}")

print(f"Failed checks: {failed_checks}")

print(f"Total checks: {len(check_results)}")

if failed_checks:

    raise RuntimeError(
        f"Historical validation failed: "
        f"{failed_checks} checks failed."
    )

print(
    "\nHISTORICAL ELECTRICITY PRICE VALIDATION PASSED"
)