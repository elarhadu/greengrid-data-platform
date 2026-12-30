import numpy as np
import pandas as pd

from pyproj import Transformer

from greengrid.utils.config import ROOT_DIR, load_config


config = load_config()["sources"]["repd"]

file_path = (
    ROOT_DIR
    / config["raw_directory"]
    / config["filename"]
)

TARGET_YEAR = 2025

ANALYSIS_START = pd.Timestamp(
    f"{TARGET_YEAR}-01-01"
)

ANALYSIS_END = pd.Timestamp(
    f"{TARGET_YEAR}-12-31"
)


# 1. Load renewable energy project data.

print("\n--- REPD DATASET OVERVIEW ---")

df = pd.read_csv(
    file_path,
    encoding=config["encoding"],
    low_memory=False
)

print("Total records:", len(df))
print("Total columns:", len(df.columns))

duplicate_count = df.duplicated().sum()

print("Exact duplicate records:", duplicate_count)

df = df.drop_duplicates().copy()


# 2. Select target renewable technologies.

print("\n--- TARGET TECHNOLOGIES ---")

target_df = df[
    df["Technology Type"].isin(
        config["target_technologies"]
    )
].copy()

print("Target technology records:", len(target_df))

print(
    target_df["Technology Type"].value_counts()
)


# 3. Select operational projects.

print("\n--- OPERATIONAL PROJECTS ---")

operational_df = target_df[
    target_df["Development Status (short)"]
    .str.strip()
    .eq("Operational")
].copy()

print("Operational projects:", len(operational_df))

print(
    operational_df["Technology Type"].value_counts()
)


# 4. Validate numerical fields.

print("\n--- NUMERICAL FIELD VALIDATION ---")

numeric_columns = [
    "Installed Capacity (MWelec)",
    "X-coordinate",
    "Y-coordinate"
]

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

    invalid = (
        cleaned.notna()
        & cleaned.ne("")
        & converted.isna()
    )

    non_finite = (
        converted.notna()
        & ~np.isfinite(converted)
    )

    operational_df[column] = converted.mask(
        non_finite
    )

    print(f"\n{column}")
    print("Missing source values:", original.isna().sum())
    print("Invalid numerical values:", invalid.sum())
    print("Non-finite values:", non_finite.sum())
    print("Minimum:", operational_df[column].min())
    print("Maximum:", operational_df[column].max())


# 5. Validate British National Grid coordinates.

print("\n--- BRITISH NATIONAL GRID VALIDATION ---")

missing_coordinates = (
    operational_df["X-coordinate"].isna()
    | operational_df["Y-coordinate"].isna()
)

# Broad screening bounds, including offshore locations.

valid_easting = operational_df[
    "X-coordinate"
].between(-200000, 1000000)

valid_northing = operational_df[
    "Y-coordinate"
].between(-100000, 1500000)

operational_df["valid_bng_coordinates"] = (
    ~missing_coordinates
    & valid_easting
    & valid_northing
)

print(
    "Projects with missing coordinates:",
    missing_coordinates.sum()
)

print(
    "Projects outside screening bounds:",
    (
        ~missing_coordinates
        & ~operational_df["valid_bng_coordinates"]
    ).sum()
)

print(
    "Projects with valid BNG coordinates:",
    operational_df["valid_bng_coordinates"].sum()
)


# 6. Convert coordinates to latitude and longitude.

print("\n--- COORDINATE TRANSFORMATION ---")

transformer = Transformer.from_crs(
    "EPSG:27700",
    "EPSG:4326",
    always_xy=True
)

operational_df["longitude"] = np.nan
operational_df["latitude"] = np.nan

valid_mask = operational_df[
    "valid_bng_coordinates"
]

longitude, latitude = transformer.transform(
    operational_df.loc[
        valid_mask, "X-coordinate"
    ].to_numpy(dtype=float),
    operational_df.loc[
        valid_mask, "Y-coordinate"
    ].to_numpy(dtype=float)
)

operational_df.loc[
    valid_mask, "longitude"
] = longitude

operational_df.loc[
    valid_mask, "latitude"
] = latitude

print(
    operational_df[
        [
            "Site Name",
            "Technology Type",
            "X-coordinate",
            "Y-coordinate",
            "latitude",
            "longitude"
        ]
    ].head(10).to_string(index=False)
)


# 7. Validate transformed geographical coordinates.

print("\n--- GEOGRAPHICAL VALIDATION ---")

# Broad geographical bounds for GB and offshore waters.
# These are screening bounds, not national boundaries.

valid_latitude = operational_df[
    "latitude"
].between(48, 62)

valid_longitude = operational_df[
    "longitude"
].between(-12, 5)

operational_df["valid_geographical_coordinates"] = (
    valid_mask
    & valid_latitude
    & valid_longitude
)

print(
    "Valid geographical locations:",
    operational_df[
        "valid_geographical_coordinates"
    ].sum()
)

print(
    "Invalid or missing geographical locations:",
    (
        ~operational_df[
            "valid_geographical_coordinates"
        ]
    ).sum()
)

print(
    "\nCoordinate ranges:"
)

print(
    operational_df[
        ["latitude", "longitude"]
    ].describe()
)

print("\nProjects requiring geographical review:")

print(
    operational_df.loc[
        ~operational_df[
            "valid_geographical_coordinates"
        ],
        [
            "Ref ID",
            "Site Name",
            "Technology Type",
            "Country",
            "latitude",
            "longitude"
        ]
    ].to_string(index=False)
)


# 8. Validate operational dates.

print("\n--- HISTORICAL OPERATIONAL DATE VALIDATION ---")

original_dates = (
    operational_df["Operational"]
    .astype("string")
    .str.strip()
)

operational_df["operational_date"] = pd.to_datetime(
    original_dates,
    format="%d/%m/%Y",
    errors="coerce"
)

missing_dates = (
    original_dates.isna()
    | original_dates.eq("").fillna(False)
)

invalid_dates = (
    ~missing_dates
    & operational_df["operational_date"].isna()
)

print("Missing operational dates:", missing_dates.sum())
print("Invalid operational dates:", invalid_dates.sum())

print(
    "Operational by start of 2025:",
    (
        operational_df["operational_date"]
        <= ANALYSIS_START
    ).sum()
)

print(
    "Became operational during 2025:",
    (
        (
            operational_df["operational_date"]
            > ANALYSIS_START
        )
        & (
            operational_df["operational_date"]
            <= ANALYSIS_END
        )
    ).sum()
)

print(
    "Became operational after 2025:",
    (
        operational_df["operational_date"]
        > ANALYSIS_END
    ).sum()
)


# 9. Examine country distribution.

print("\n--- RAW COUNTRY VALUES ---")

for country in operational_df["Country"].unique():
    print(repr(country))


# Standardise geographical category values.

# Standardise geographical category values.

for column in ["Country", "Region"]:
    cleaned = (
        operational_df[column]
        .astype("string")
        .str.strip()
    )

    operational_df[column] = cleaned.mask(
        cleaned.eq("")
    )


print("\n--- COUNTRY DISTRIBUTION ---")

print(
    pd.crosstab(
        operational_df["Country"].fillna("Unknown"),
        operational_df["Technology Type"],
        margins=True
    ).to_string()
)


# 10. Select historical weather candidate locations.

print("\n--- HISTORICAL WEATHER CANDIDATES ---")

gb_countries = [
    "England",
    "Scotland",
    "Wales"
]

historical_df = operational_df[
    (
        operational_df["operational_date"]
        <= ANALYSIS_START
    )
    & operational_df[
        "valid_geographical_coordinates"
    ]
    & operational_df["Country"].isin(gb_countries)
].copy()

print(
    "Historical weather candidate projects:",
    len(historical_df)
)

print(
    historical_df[
        "Technology Type"
    ].value_counts()
)

print(
    "Projects with missing capacity:",
    historical_df[
        "Installed Capacity (MWelec)"
    ].isna().sum()
)

print(
    "Projects with non-positive capacity:",
    (
        historical_df[
            "Installed Capacity (MWelec)"
        ] <= 0
    ).sum()
)


# 11. Profile regional project distribution.

print("\n--- REGIONAL PROJECT DISTRIBUTION ---")

historical_df["Region"] = (
    historical_df["Region"].fillna("Unknown")
)

regional_summary = (
    historical_df
    .groupby(
        ["Region", "Technology Type"],
        dropna=False
    )
    .agg(
        project_count=("Ref ID", "count"),
        known_capacity_count=(
            "Installed Capacity (MWelec)",
            "count"
        ),
        installed_capacity_mw=(
            "Installed Capacity (MWelec)",
            lambda values: values.sum(min_count=1)
        ),
        mean_latitude=("latitude", "mean"),
        mean_longitude=("longitude", "mean")
    )
    .reset_index()
    .sort_values(
        "installed_capacity_mw",
        ascending=False
    )
)

print(
    regional_summary.round(2).to_string(index=False)
)


# 12. Profile capacity by technology.

print("\n--- HISTORICAL CAPACITY BY TECHNOLOGY ---")

technology_summary = (
    historical_df
    .groupby("Technology Type")
    .agg(
        project_count=("Ref ID", "count"),
        known_capacity_count=(
            "Installed Capacity (MWelec)",
            "count"
        ),
        total_capacity_mw=(
            "Installed Capacity (MWelec)",
            lambda values: values.sum(min_count=1)
        ),
        median_capacity_mw=(
            "Installed Capacity (MWelec)",
            "median"
        ),
        maximum_capacity_mw=(
            "Installed Capacity (MWelec)",
            "max"
        )
    )
)

print(
    technology_summary.round(2).to_string()
)


# 13. Identify shared geographical locations.

print("\n--- SHARED GEOGRAPHICAL LOCATIONS ---")

unique_locations = historical_df[
    ["latitude", "longitude"]
].drop_duplicates()

print("Candidate projects:", len(historical_df))

print(
    "Unique coordinate pairs:",
    len(unique_locations)
)

print(
    "Additional projects sharing coordinates:",
    len(historical_df) - len(unique_locations)
)

print("\n--- WEATHER LOCATION EXPLORATION COMPLETE ---")