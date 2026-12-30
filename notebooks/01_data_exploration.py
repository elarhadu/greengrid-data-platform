from pathlib import Path

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[1]

DATA_PATH = (
    ROOT_DIR
    / "data"
    / "raw"
    / "repd"
    / "repd_october_2026.csv"
)

df = pd.read_csv(
    DATA_PATH,
    encoding="cp1252",
    low_memory=False
)

# Dataset overview
print("\n--- DATASET OVERVIEW ---")
print(f"Total records: {len(df):,}")
print(f"Total columns: {len(df.columns)}")

# Column names and data types
print("\n--- SCHEMA ---")
print(df.dtypes.to_string())

# Sample records
print("\n--- SAMPLE RECORDS ---")
print(df.head(3).T)

# Missing values
print("\n--- MISSING VALUES (%) ---")
missing = df.isna().mean().mul(100)
print(missing.sort_values(ascending=False).round(2))

# Duplicate records
print("\n--- DUPLICATES ---")
print(f"Exact duplicates: {df.duplicated().sum()}")

# Technology distribution
print("\n--- TECHNOLOGY TYPES ---")
print(df["Technology Type"].value_counts())

# Development status
print("\n--- DEVELOPMENT STATUS ---")
print(df["Development Status (short)"].value_counts())

# Primary key investigation
print("\n--- PRIMARY KEY VALIDATION ---")

print(f"Total records: {len(df):,}")
print(f"Unique Ref IDs: {df['Ref ID'].nunique():,}")
print(f"Missing Ref IDs: {df['Ref ID'].isna().sum()}")
print(f"Duplicate Ref IDs: {df['Ref ID'].duplicated().sum()}")

duplicate_ids = df[df["Ref ID"].duplicated(keep=False)]

print(
    duplicate_ids[
        [
            "Ref ID",
            "Site Name",
            "Technology Type",
            "Development Status (short)",
            "Record Last Updated (dd/mm/yyyy)"
        ]
    ].to_string(index=False)
)

# Target technology investigation
target_technologies = [
    "Solar Photovoltaics",
    "Wind Onshore",
    "Wind Offshore"
]

target_df = df[
    df["Technology Type"].isin(target_technologies)
].copy()

print("\n--- TECHNOLOGY BY DEVELOPMENT STATUS ---")

print(
    pd.crosstab(
        target_df["Technology Type"],
        target_df["Development Status (short)"]
    ).T
)

# Operational projects
operational_df = target_df[
    target_df["Development Status (short)"] == "Operational"
].copy()

print("\n--- OPERATIONAL WIND AND SOLAR ---")
print(operational_df["Technology Type"].value_counts())

# Numeric field validation
numeric_columns = [
    "Installed Capacity (MWelec)",
    "X-coordinate",
    "Y-coordinate"
]

print("\n--- NUMERIC FIELD VALIDATION ---")

for column in numeric_columns:
    original = operational_df[column]

    cleaned = (
        original.astype("string")
        .str.strip()
        .str.replace(",", "", regex=False)
    )

    converted = pd.to_numeric(
        cleaned,
        errors="coerce"
    )

    invalid = original.notna() & converted.isna()

    print(f"\nColumn: {column}")
    print(f"Missing values: {original.isna().sum()}")
    print(f"Invalid numeric values: {invalid.sum()}")
    print(f"Minimum: {converted.min()}")
    print(f"Maximum: {converted.max()}")

    if invalid.any():
        print("Invalid value examples:")
        print(original[invalid].value_counts().head(10))

# Operational date validation
print("\n--- OPERATIONAL DATE VALIDATION ---")

dates = pd.to_datetime(
    operational_df["Operational"],
    format="%d/%m/%Y",
    errors="coerce"
)

print(f"Missing operational dates: {operational_df['Operational'].isna().sum()}")
print(f"Earliest operational date: {dates.min()}")
print(f"Latest operational date: {dates.max()}")