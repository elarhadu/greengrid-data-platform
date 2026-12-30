import json

import pandas as pd
import requests

from greengrid.utils.config import ROOT_DIR, load_config


config = load_config()["sources"]["elexon"]

params = {
    "publishDateTimeFrom": "2026-10-01T00:00:00Z",
    "publishDateTimeTo": "2026-10-02T00:00:00Z"
}


# 1. Request sample data

print("\n--- API REQUEST ---")

response = requests.get(
    config["url"],
    params=params,
    timeout=config["timeout"]
)

print("Request URL:", response.url)
print("Status code:", response.status_code)
print("Response time:", response.elapsed.total_seconds())
print("Content type:", response.headers.get("Content-Type"))

response.raise_for_status()

payload = response.json()

print("Response type:", type(payload).__name__)


# 2. Preserve the original API response

raw_directory = ROOT_DIR / config["raw_directory"]
raw_directory.mkdir(parents=True, exist_ok=True)

sample_path = raw_directory / "agws_sample_20261001.json"
sample_path.write_bytes(response.content)

print("Raw sample saved:", sample_path)


# 3. Inspect response structure

print("\n--- RESPONSE STRUCTURE ---")

if isinstance(payload, dict):
    print("Response keys:", list(payload.keys()))
    payload = payload.get("data")

if not isinstance(payload, list):
    raise ValueError("Expected a JSON array.")

if not payload:
    raise ValueError("API returned no records.")

print(json.dumps(payload[0], indent=4))


# 4. Convert to DataFrame

df = pd.DataFrame(payload)

print("\n--- DATASET OVERVIEW ---")
print("Rows:", len(df))
print("Columns:", len(df.columns))

print("\n--- COLUMN NAMES ---")
print(df.columns.tolist())

print("\n--- DATA TYPES ---")
print(df.dtypes)

print("\n--- SAMPLE RECORDS ---")
print(df.head(10).to_string(index=False))


# 5. Schema validation

print("\n--- SCHEMA VALIDATION ---")

missing_columns = (
    set(config["required_columns"]) - set(df.columns)
)

print("Missing required columns:", sorted(missing_columns))

if missing_columns:
    raise ValueError("Unexpected API schema.")


# 6. Missing values

print("\n--- MISSING VALUES ---")

missing = pd.DataFrame({
    "missing_count": df.isna().sum(),
    "missing_percentage": (
        df.isna().mean() * 100
    ).round(2)
})

print(missing)


# 7. Technology distribution

print("\n--- TECHNOLOGY DISTRIBUTION ---")
print(df["psrType"].value_counts(dropna=False))

print("\n--- BUSINESS TYPES ---")
print(df["businessType"].value_counts(dropna=False))


# 8. Generation statistics

print("\n--- GENERATION STATISTICS ---")

print(
    df.groupby("psrType")["quantity"]
    .agg(["count", "min", "max", "mean"])
    .round(2)
)

print("Negative quantities:", (df["quantity"] < 0).sum())
print("Zero quantities:", (df["quantity"] == 0).sum())


# 9. Date and time coverage

print("\n--- DATE AND TIME COVERAGE ---")

for column in ["publishTime", "startTime"]:

    timestamps = pd.to_datetime(
        df[column],
        utc=True,
        errors="coerce"
    )

    print(f"\n{column}:")
    print("Earliest:", timestamps.min())
    print("Latest:", timestamps.max())
    print("Invalid or missing:", timestamps.isna().sum())

print("\nSettlement dates:")
print(df["settlementDate"].value_counts().sort_index())


# 10. Duplicate and revision analysis

print("\n--- DUPLICATE ANALYSIS ---")

print("Exact duplicates:", df.duplicated().sum())

candidate_key = [
    "settlementDate",
    "settlementPeriod",
    "psrType"
]

print(
    "Repeated candidate keys:",
    df.duplicated(subset=candidate_key).sum()
)

print("\n--- DOCUMENT REVISIONS ---")

print(
    df["documentRevisionNumber"]
    .value_counts()
    .sort_index()
)

print("\n--- REPEATED GENERATION RECORDS ---")

repeated = df[
    df.duplicated(
        subset=candidate_key,
        keep=False
    )
]

print(
    repeated.sort_values(
        candidate_key + ["publishTime"]
    ).head(15).to_string(index=False)
)


# 11. Settlement period coverage

print("\n--- SETTLEMENT PERIOD COVERAGE ---")

print(
    df.groupby(
        ["settlementDate", "psrType"]
    )["settlementPeriod"]
    .nunique()
    .unstack()
)