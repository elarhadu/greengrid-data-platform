import json

import pandas as pd

from greengrid.utils.config import ROOT_DIR, load_config


config = load_config()["sources"]["elexon"]

raw_directory = ROOT_DIR / config["raw_directory"]

files = sorted(
    file for file in raw_directory.glob("agws_*.json")
    if not file.name.endswith(".metadata.json")
    and not file.name.startswith("agws_sample_")
)

if not files:
    raise FileNotFoundError("No Elexon batch files found.")


# 1. Load all historical batches

print("\n--- BATCH INVENTORY ---")

frames = []

for file in files:

    payload = json.loads(
        file.read_text(encoding="utf-8")
    )

    batch = pd.DataFrame(payload)

    print(f"{file.name}: {len(batch)} records")

    batch["source_file"] = file.name

    frames.append(batch)

df = pd.concat(frames, ignore_index=True)

source_columns = [
    column for column in df.columns
    if column != "source_file"
]

print("\n--- COMBINED DATASET ---")
print("Total batches:", len(files))
print("Total records:", len(df))
print("Source columns:", len(source_columns))


# 2. Convert timestamps

df["publishTime"] = pd.to_datetime(
    df["publishTime"],
    utc=True,
    errors="coerce"
)

df["startTime"] = pd.to_datetime(
    df["startTime"],
    utc=True,
    errors="coerce"
)

print("\n--- TIMESTAMP VALIDATION ---")

print(
    df[["publishTime", "startTime"]]
    .isna()
    .sum()
)

print("\nPublication coverage:")
print(df["publishTime"].min())
print(df["publishTime"].max())

print("\nGeneration coverage:")
print(df["startTime"].min())
print(df["startTime"].max())


# 3. Publication delay analysis

df["publication_delay_minutes"] = (
    df["publishTime"] - df["startTime"]
).dt.total_seconds() / 60

print("\n--- PUBLICATION DELAY (MINUTES) ---")

print(
    df["publication_delay_minutes"]
    .describe(
        percentiles=[0.5, 0.95, 0.99]
    )
    .round(2)
)

print(
    "\nNegative publication delays:",
    (df["publication_delay_minutes"] < 0).sum()
)

print("\nDelay by technology:")

print(
    df.groupby("psrType")["publication_delay_minutes"]
    .agg(["min", "max", "mean", "median"])
    .round(2)
)


# 4. Duplicate analysis

print("\n--- DUPLICATE ANALYSIS ---")

print(
    "Exact source duplicates:",
    df.duplicated(subset=source_columns).sum()
)

candidate_key = [
    "settlementDate",
    "settlementPeriod",
    "psrType"
]

print(
    "Repeated candidate keys:",
    df.duplicated(subset=candidate_key).sum()
)

cross_batch_keys = (
    df.groupby(candidate_key)["source_file"]
    .nunique()
)

print(
    "Keys appearing across multiple batches:",
    (cross_batch_keys > 1).sum()
)

repeated = df[
    df.duplicated(
        subset=candidate_key,
        keep=False
    )
]

if not repeated.empty:

    print("\nRepeated records:")

    print(
        repeated.sort_values(
            candidate_key + ["publishTime"]
        ).head(20).to_string(index=False)
    )


# 5. Document revision analysis

print("\n--- DOCUMENT REVISIONS ---")

print(
    df["documentRevisionNumber"]
    .value_counts()
    .sort_index()
)

print(
    "Unique document IDs:",
    df["documentId"].nunique()
)

print(
    "Records with revision greater than 1:",
    (df["documentRevisionNumber"] > 1).sum()
)


# 6. Technology distribution

print("\n--- TECHNOLOGY DISTRIBUTION ---")

print(df["psrType"].value_counts(dropna=False))

print("\n--- GENERATION STATISTICS ---")

print(
    df.groupby("psrType")["quantity"]
    .agg(["count", "min", "max", "mean"])
    .round(2)
)


# 7. Settlement period completeness

print("\n--- SETTLEMENT PERIOD COVERAGE ---")

coverage = (
    df.groupby(
        ["settlementDate", "psrType"]
    )["settlementPeriod"]
    .nunique()
    .unstack(fill_value=0)
)

coverage = coverage.reindex(
    columns=config["target_technologies"],
    fill_value=0
)

print(coverage.to_string())


# 8. Expected settlement periods

print("\n--- SETTLEMENT COMPLETENESS ---")

for settlement_date, row in coverage.iterrows():

    day = pd.Timestamp(
        settlement_date,
        tz="Europe/London"
    )

    next_day = day + pd.DateOffset(days=1)

    expected_periods = int(
        (next_day - day).total_seconds() / 1800
    )

    incomplete = row[row < expected_periods]

    if not incomplete.empty:

        print(
            f"{settlement_date}: "
            f"Expected {expected_periods} periods; "
            f"observed {row.to_dict()}"
        )


# 9. Generation quantity validation

print("\n--- QUANTITY VALIDATION ---")

print(
    "Missing quantities:",
    df["quantity"].isna().sum()
)

print(
    "Negative quantities:",
    (df["quantity"] < 0).sum()
)

print(
    "Zero quantities:",
    (df["quantity"] == 0).sum()
)

print("\nZero quantities by technology:")

print(
    df[df["quantity"] == 0]["psrType"]
    .value_counts()
)