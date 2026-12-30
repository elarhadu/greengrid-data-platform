import json
from pathlib import Path

import pandas as pd

from greengrid.utils.config import ROOT_DIR
from greengrid.utils.http import create_session


URL = (
    "https://data.elexon.co.uk"
    "/bmrs/api/v1/datasets/MID/stream"
)

PARAMETERS = {
    "from": "2025-01-01T00:00:00Z",
    "to": "2025-01-01T23:30:00Z",
}

RAW_DIRECTORY = ROOT_DIR / "data/raw/prices"

RAW_DIRECTORY.mkdir(
    parents=True,
    exist_ok=True,
)

OUTPUT_FILE = (
    RAW_DIRECTORY / "mid_sample_20250101.json"
)


# ============================================================
# 1. API REQUEST
# ============================================================

print("=" * 70)
print("1. API REQUEST")
print("=" * 70)

with create_session() as session:

    response = session.get(
        URL,
        params=PARAMETERS,
        timeout=60,
    )

print(f"Request URL: {response.url}")
print(f"HTTP status: {response.status_code}")

print(
    f"Response time: "
    f"{response.elapsed.total_seconds():.3f} seconds"
)

print(
    f"Content type: "
    f"{response.headers.get('Content-Type')}"
)

print(f"Response size: {len(response.content):,} bytes")

if not response.ok:
    print("\nAPI error response:")
    print(response.text)

response.raise_for_status()

payload = response.json()

print(f"Payload type: {type(payload).__name__}")


# ============================================================
# 2. RESPONSE STRUCTURE
# ============================================================

print("\n" + "=" * 70)
print("2. RESPONSE STRUCTURE")
print("=" * 70)

if isinstance(payload, list):

    records = payload

elif isinstance(payload, dict) and "data" in payload:

    records = payload["data"]

    print(f"Response keys: {list(payload.keys())}")

else:

    raise ValueError(
        "Unexpected API response structure."
    )

if not records:

    raise ValueError(
        "API returned no records."
    )

print(f"Records returned: {len(records):,}")

print("\nFirst raw record:")

print(
    json.dumps(
        records[0],
        indent=4,
    )
)

OUTPUT_FILE.write_bytes(response.content)

print(f"\nRaw sample saved to: {OUTPUT_FILE}")


# ============================================================
# 3. DATASET OVERVIEW
# ============================================================

print("\n" + "=" * 70)
print("3. DATASET OVERVIEW")
print("=" * 70)

df = pd.DataFrame(records)

print(f"Rows: {len(df):,}")
print(f"Columns: {len(df.columns)}")

print("\nColumn names:")

for column in df.columns:

    print(f" - {column}")

print("\nSample records:")

print(
    df.head(10).to_string(index=False)
)


# ============================================================
# 4. SCHEMA AND MISSING VALUES
# ============================================================

print("\n" + "=" * 70)
print("4. SCHEMA AND MISSING VALUES")
print("=" * 70)

schema = pd.DataFrame({
    "dtype": df.dtypes.astype(str),
    "non_null": df.notna().sum(),
    "missing": df.isna().sum(),
    "missing_pct": (
        df.isna().mean() * 100
    ).round(2),
    "unique_values": df.nunique(),
})

print(schema.to_string())


# ============================================================
# 5. DUPLICATE ANALYSIS
# ============================================================

print("\n" + "=" * 70)
print("5. DUPLICATE ANALYSIS")
print("=" * 70)

print(
    f"Exact duplicate records: "
    f"{df.duplicated().sum():,}"
)

candidate_key = [
    "settlementDate",
    "settlementPeriod",
    "dataProvider",
]

if set(candidate_key).issubset(df.columns):

    print(f"Candidate business key: {candidate_key}")

    print(
        f"Repeated candidate keys: "
        f"{df.duplicated(candidate_key).sum():,}"
    )

    duplicates = df.loc[
        df.duplicated(
            candidate_key,
            keep=False,
        )
    ]

    if not duplicates.empty:

        print(
            duplicates.head(20)
            .to_string(index=False)
        )

else:

    print(
        "Candidate business key requires "
        "further schema investigation."
    )


# ============================================================
# 6. CATEGORICAL DISTRIBUTIONS
# ============================================================

print("\n" + "=" * 70)
print("6. CATEGORICAL DISTRIBUTIONS")
print("=" * 70)

categorical_columns = df.select_dtypes(
    include=["object", "string", "category"]
).columns

for column in categorical_columns:

    if df[column].nunique() <= 20:

        print(f"\n{column}:")

        print(
            df[column]
            .value_counts(dropna=False)
            .to_string()
        )


# ============================================================
# 7. NUMERIC STATISTICS
# ============================================================

print("\n" + "=" * 70)
print("7. NUMERIC STATISTICS")
print("=" * 70)

numeric_columns = df.select_dtypes(
    include="number"
).columns

if len(numeric_columns):

    print(
        df[numeric_columns]
        .describe()
        .round(4)
        .to_string()
    )

    print("\nZero and negative values:")

    for column in numeric_columns:

        print(
            f"{column}: "
            f"zeros={df[column].eq(0).sum():,}, "
            f"negatives={df[column].lt(0).sum():,}"
        )


# ============================================================
# 8. TIMESTAMP EXPLORATION
# ============================================================

print("\n" + "=" * 70)
print("8. TIMESTAMP EXPLORATION")
print("=" * 70)

timestamp_candidates = [
    "startTime",
    "publishTime",
    "settlementDate",
    "createdDateTime",
]

for column in timestamp_candidates:

    if column not in df.columns:
        continue

    parsed = pd.to_datetime(
        df[column],
        utc=True,
        errors="coerce",
    )

    invalid = int(
        (
            df[column].notna()
            & parsed.isna()
        ).sum()
    )

    print(f"\n{column}:")
    print(f"  Earliest: {parsed.min()}")
    print(f"  Latest: {parsed.max()}")
    print(f"  Invalid timestamps: {invalid}")


print("\nMarket Index Data exploration completed.")