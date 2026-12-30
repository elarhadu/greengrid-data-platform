import hashlib
import json

import pandas as pd

from greengrid.utils.config import ROOT_DIR, load_config


config = load_config()["sources"]["elexon"]

raw_directory = ROOT_DIR / config["raw_directory"]

TARGET_YEAR = 2025

PUBLICATION_START = pd.Timestamp(
    "2024-12-31", tz="UTC"
)

PUBLICATION_END = pd.Timestamp(
    "2026-12-30", tz="UTC"
)

technologies = config["target_technologies"]

candidate_key = [
    "settlementDate",
    "settlementPeriod",
    "psrType"
]


# 1. Load and verify historical batches

print("\n--- HISTORICAL BATCH INVENTORY ---")

frames = []
verified_files = 0

exploration_batches = {
    "agws_20261001T000000Z_20261008T000000Z.json",
    "agws_20261008T000000Z_20261015T000000Z.json"
}

for metadata_path in sorted(
    raw_directory.glob("agws_*.metadata.json")
):

    metadata = json.loads(
        metadata_path.read_text(encoding="utf-8")
    )

    publication_start = pd.Timestamp(
        metadata["request_parameters"]["publishDateTimeFrom"]
    )

    publication_end = pd.Timestamp(
        metadata["request_parameters"]["publishDateTimeTo"]
    )

    if (
        publication_end <= PUBLICATION_START
        or publication_start >= PUBLICATION_END
    ):
        continue

    # Exclude overlapping October exploration batches.
    if metadata["filename"] in exploration_batches:
        continue

    file_path = raw_directory / metadata["filename"]

    content = file_path.read_bytes()

    actual_checksum = hashlib.sha256(
        content
    ).hexdigest()

    if actual_checksum != metadata["sha256"]:
        raise ValueError(
            f"Checksum mismatch: {file_path.name}"
        )

    payload = json.loads(content)

    if len(payload) != metadata["row_count"]:
        raise ValueError(
            f"Row count mismatch: {file_path.name}"
        )

    batch = pd.DataFrame(payload)
    batch["source_file"] = file_path.name

    frames.append(batch)

    verified_files += 1

if not frames:
    raise FileNotFoundError(
        "No historical Elexon batches found."
    )

raw_df = pd.concat(frames, ignore_index=True)

print("Verified batch files:", verified_files)
print("Total raw records:", len(raw_df))


# 2. Validate and filter settlement dates

raw_df["settlementDate"] = pd.to_datetime(
    raw_df["settlementDate"],
    format="%Y-%m-%d",
    errors="coerce"
)

print("\n--- SETTLEMENT DATE VALIDATION ---")

print(
    "Invalid or missing settlement dates:",
    raw_df["settlementDate"].isna().sum()
)

df = raw_df[
    raw_df["settlementDate"].dt.year == TARGET_YEAR
].copy()

print(f"Records within {TARGET_YEAR}:", len(df))
print("Records excluded:", len(raw_df) - len(df))

print(
    "Earliest settlement date:",
    df["settlementDate"].min()
)

print(
    "Latest settlement date:",
    df["settlementDate"].max()
)


# 3. Timestamp validation

print("\n--- TIMESTAMP VALIDATION ---")

for column in ["publishTime", "startTime"]:

    df[column] = pd.to_datetime(
        df[column],
        utc=True,
        errors="coerce"
    )

    print(
        f"{column} invalid or missing:",
        df[column].isna().sum()
    )


# 4. Duplicate and revision analysis

print("\n--- DUPLICATE AND REVISION ANALYSIS ---")

source_columns = [
    column for column in df.columns
    if column != "source_file"
]

print(
    "Exact source duplicates:",
    df.duplicated(subset=source_columns).sum()
)

print(
    "Repeated candidate keys:",
    df.duplicated(subset=candidate_key).sum()
)

print(
    "Unique candidate keys:",
    len(df.drop_duplicates(subset=candidate_key))
)

print(
    "Unique document IDs:",
    df["documentId"].nunique()
)

print("\nRevision distribution:")

print(
    df["documentRevisionNumber"]
    .value_counts(dropna=False)
    .sort_index()
)

repeated = df[
    df.duplicated(
        subset=candidate_key,
        keep=False
    )
]

if not repeated.empty:

    print("\nSample repeated observations:")

    print(
        repeated.sort_values(
            candidate_key + ["publishTime"]
        ).head(20).to_string(index=False)
    )


# 5. Build expected settlement calendar

print("\n--- EXPECTED SETTLEMENT CALENDAR ---")

calendar = pd.date_range(
    start=f"{TARGET_YEAR}-01-01",
    end=f"{TARGET_YEAR}-12-31",
    freq="D"
)

expected_records = []

for date in calendar:

    local_start = date.tz_localize(
        "Europe/London"
    )

    local_end = (
        date + pd.Timedelta(days=1)
    ).tz_localize("Europe/London")

    expected_periods = int(
        (local_end - local_start)
        .total_seconds() / 1800
    )

    for period in range(1, expected_periods + 1):

        for technology in technologies:

            expected_records.append({
                "settlementDate": date,
                "settlementPeriod": period,
                "psrType": technology
            })

expected = pd.DataFrame(expected_records)

print("Expected settlement days:", len(calendar))
print("Expected observations:", len(expected))


# 6. Identify missing and unexpected keys

print("\n--- GENERATION COMPLETENESS ---")

actual = df[candidate_key].drop_duplicates()

comparison = expected.merge(
    actual,
    on=candidate_key,
    how="outer",
    indicator=True
)

missing = comparison[
    comparison["_merge"] == "left_only"
].copy()

unexpected = comparison[
    comparison["_merge"] == "right_only"
].copy()

matched = (
    comparison["_merge"] == "both"
).sum()

completeness = matched / len(expected) * 100

print("Expected observations:", len(expected))
print("Matched observations:", matched)
print("Missing observations:", len(missing))
print("Unexpected observations:", len(unexpected))
print(f"Completeness: {completeness:.4f}%")

print("\nMissing observations by technology:")

print(
    missing["psrType"]
    .value_counts()
)

if not missing.empty:

    print("\nMissing settlement periods:")

    print(
        missing.groupby(
            ["settlementDate", "settlementPeriod"]
        )["psrType"]
        .agg(list)
        .to_string()
    )

if not unexpected.empty:

    print("\nUnexpected observation keys:")

    print(
        unexpected[candidate_key]
        .head(20)
        .to_string(index=False)
    )


# 7. Monthly completeness

print("\n--- MONTHLY COMPLETENESS ---")

expected["month"] = (
    expected["settlementDate"]
    .dt.to_period("M")
)

missing["month"] = (
    missing["settlementDate"]
    .dt.to_period("M")
)

monthly = expected.groupby("month").size().to_frame(
    "expected_records"
)

monthly["missing_records"] = (
    missing.groupby("month")
    .size()
    .reindex(monthly.index, fill_value=0)
)

monthly["observed_records"] = (
    monthly["expected_records"]
    - monthly["missing_records"]
)

monthly["completeness_pct"] = (
    monthly["observed_records"]
    / monthly["expected_records"]
    * 100
).round(4)

print(monthly.to_string())


# 8. Daylight saving transition checks

print("\n--- DAYLIGHT SAVING VALIDATION ---")

for date in ["2025-03-30", "2025-10-26"]:

    expected_day = expected[
        expected["settlementDate"] == pd.Timestamp(date)
    ]

    actual_day = actual[
        actual["settlementDate"] == pd.Timestamp(date)
    ]

    print(f"\nSettlement date: {date}")

    print("Expected periods per technology:")

    print(
        expected_day.groupby("psrType")
        ["settlementPeriod"].nunique()
    )

    print("Observed periods per technology:")

    print(
        actual_day.groupby("psrType")
        ["settlementPeriod"].nunique()
    )


# 9. Publication delay analysis

print("\n--- PUBLICATION DELAY ANALYSIS ---")

df["publication_delay_minutes"] = (
    df["publishTime"] - df["startTime"]
).dt.total_seconds() / 60

print(
    df["publication_delay_minutes"]
    .describe(
        percentiles=[0.5, 0.95, 0.99]
    )
    .round(2)
)

print(
    "\nNegative delays:",
    (df["publication_delay_minutes"] < 0).sum()
)

print(
    "Delays above 180 minutes:",
    (df["publication_delay_minutes"] > 180).sum()
)

print(
    "Delays above 240 minutes:",
    (df["publication_delay_minutes"] > 240).sum()
)

print("\nLongest publication delays:")

print(
    df.nlargest(
        10,
        "publication_delay_minutes"
    )[
        [
            "settlementDate",
            "settlementPeriod",
            "psrType",
            "startTime",
            "publishTime",
            "publication_delay_minutes"
        ]
    ].to_string(index=False)
)


# 10. Generation quantity validation

print("\n--- GENERATION QUANTITY VALIDATION ---")

numeric_quantity = pd.to_numeric(
    df["quantity"],
    errors="coerce"
)

print(
    "Missing quantities:",
    df["quantity"].isna().sum()
)

print(
    "Invalid numeric quantities:",
    (
        df["quantity"].notna()
        & numeric_quantity.isna()
    ).sum()
)

print(
    "Negative quantities:",
    (numeric_quantity < 0).sum()
)

print(
    "Zero quantities:",
    (numeric_quantity == 0).sum()
)

df["quantity"] = numeric_quantity

print("\nGeneration statistics by technology:")

print(
    df.groupby("psrType")["quantity"]
    .agg(["count", "min", "max", "mean"])
    .round(2)
)

print("\nZero quantities by technology:")

print(
    df[df["quantity"] == 0]["psrType"]
    .value_counts()
)

print("\n--- HISTORICAL ANALYSIS COMPLETE ---")