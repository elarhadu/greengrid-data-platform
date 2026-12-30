import hashlib
import json

import numpy as np
import pandas as pd

from greengrid.utils.config import ROOT_DIR, load_config


config = load_config()["sources"]["weather"]
raw_directory = ROOT_DIR / config["raw_directory"]

TARGET_YEAR = 2025
EXPECTED_LOCATIONS = 50
EXPECTED_BATCHES = 600

EXPECTED_UNITS = {
    "time": "iso8601",
    "temperature_2m": "°C",
    "precipitation": "mm",
    "cloud_cover": "%",
    "wind_speed_10m": "m/s",
    "wind_speed_100m": "m/s",
    "wind_direction_100m": "°",
    "shortwave_radiation": "W/m²",
    "direct_radiation": "W/m²",
    "diffuse_radiation": "W/m²",
}

WEATHER_VARIABLES = [
    variable
    for variable in EXPECTED_UNITS
    if variable != "time"
]

frames = []
metadata_records = []
integrity_issues = []


# ============================================================
# 1. FILE INTEGRITY AND METADATA VALIDATION
# ============================================================

print("\n" + "=" * 70)
print("1. FILE INTEGRITY AND METADATA VALIDATION")
print("=" * 70)

metadata_files = sorted(
    raw_directory.glob("weather_*.metadata.json")
)

for metadata_path in metadata_files:

    try:
        metadata = json.loads(
            metadata_path.read_text(encoding="utf-8")
        )

        params = metadata["request_parameters"]

        start_date = pd.Timestamp(params["start_date"])
        end_date = pd.Timestamp(params["end_date"])

        # Include only complete calendar-month batches
        # within the target historical year.

        if (
            start_date.year != TARGET_YEAR
            or end_date.year != TARGET_YEAR
        ):
            continue

        if start_date.day != 1:
            continue

        expected_month_end = (
            start_date + pd.offsets.MonthEnd(0)
        )

        if end_date != expected_month_end:
            continue

        file_path = raw_directory / metadata["filename"]

        if not file_path.exists():
            raise FileNotFoundError(
                f"Missing raw file: {file_path.name}"
            )

        raw_bytes = file_path.read_bytes()

        actual_checksum = hashlib.sha256(
            raw_bytes
        ).hexdigest()

        if actual_checksum != metadata["sha256"]:
            raise ValueError("SHA-256 checksum mismatch.")

        if len(raw_bytes) != metadata["file_size_bytes"]:
            raise ValueError("File size mismatch.")

        payload = json.loads(raw_bytes)

        if payload["hourly_units"] != EXPECTED_UNITS:
            raise ValueError("Unexpected payload units.")

        if metadata["hourly_units"] != EXPECTED_UNITS:
            raise ValueError("Unexpected metadata units.")

        hourly = payload["hourly"]

        required_fields = {"time", *WEATHER_VARIABLES}

        missing_fields = required_fields - set(hourly)

        if missing_fields:
            raise ValueError(
                f"Missing hourly fields: {missing_fields}"
            )

        batch_df = pd.DataFrame(hourly)

        if len(batch_df) != metadata["row_count"]:
            raise ValueError("Row count mismatch.")

        expected_measurements = (
            len(batch_df) * len(WEATHER_VARIABLES)
        )

        if (
            expected_measurements
            != metadata["measurement_count"]
        ):
            raise ValueError("Measurement count mismatch.")

        batch_df["time"] = pd.to_datetime(
            batch_df["time"],
            errors="coerce",
            utc=True,
        )

        expected_batch_hours = pd.date_range(
            start=start_date,
            end=end_date + pd.Timedelta(hours=23),
            freq="h",
            tz="UTC",
        )

        actual_batch_hours = pd.DatetimeIndex(
            batch_df["time"]
        )

        if not actual_batch_hours.equals(
            expected_batch_hours
        ):
            raise ValueError(
                "Unexpected or incomplete batch timestamps."
            )

        batch_df["cluster_id"] = metadata["cluster_id"]
        batch_df["technology"] = metadata["technology"]

        batch_df["capacity_mw"] = metadata[
            "cluster_capacity_mw"
        ]

        batch_df["capacity_weight"] = metadata[
            "technology_capacity_weight"
        ]

        batch_df["source_file"] = file_path.name

        frames.append(batch_df)
        metadata_records.append(metadata)

    except Exception as exc:

        integrity_issues.append({
            "file": metadata_path.name,
            "error": str(exc),
        })


print(f"Metadata files discovered: {len(metadata_files):,}")
print(f"Expected historical batches: {EXPECTED_BATCHES:,}")
print(f"Verified historical batches: {len(frames):,}")

excluded_batches = (
    len(metadata_files)
    - len(frames)
    - len(integrity_issues)
)

print(f"Excluded batches: {excluded_batches:,}")
print(f"Integrity issues: {len(integrity_issues):,}")

if integrity_issues:
    print(
        pd.DataFrame(integrity_issues).to_string(
            index=False
        )
    )

if not frames:
    raise ValueError("No valid weather batches found.")

df = pd.concat(frames, ignore_index=True)
metadata_df = pd.DataFrame(metadata_records)

print(f"Verified hourly observations: {len(df):,}")


# ============================================================
# 2. LOCATION AND TECHNOLOGY COVERAGE
# ============================================================

print("\n" + "=" * 70)
print("2. LOCATION AND TECHNOLOGY COVERAGE")
print("=" * 70)

location_columns = [
    "cluster_id",
    "technology",
    "cluster_capacity_mw",
    "technology_capacity_weight",
    "requested_latitude",
    "requested_longitude",
    "returned_latitude",
    "returned_longitude",
]

locations = metadata_df[
    location_columns
].drop_duplicates()

location_conflicts = locations[
    locations.duplicated(
        subset=["cluster_id"],
        keep=False,
    )
]

print(f"Expected locations: {EXPECTED_LOCATIONS}")
print(
    f"Observed locations: "
    f"{df['cluster_id'].nunique()}"
)

print(
    f"Locations with inconsistent metadata: "
    f"{location_conflicts['cluster_id'].nunique()}"
)

if not location_conflicts.empty:
    print(location_conflicts.to_string(index=False))

print("\nLocations by technology:")

print(
    locations.groupby("technology")[
        "cluster_id"
    ].nunique()
)

print("\nBatches per location:")

print(
    metadata_df.groupby("cluster_id")
    .size()
    .describe()
)

print("\nHourly observations by technology:")

print(df.groupby("technology").size())


# ============================================================
# 3. HOURLY COMPLETENESS
# ============================================================

print("\n" + "=" * 70)
print("3. HOURLY COMPLETENESS")
print("=" * 70)

expected_hours = pd.date_range(
    start=f"{TARGET_YEAR}-01-01",
    end=f"{TARGET_YEAR}-12-31 23:00:00",
    freq="h",
    tz="UTC",
)

cluster_ids = sorted(df["cluster_id"].unique())

expected_index = pd.MultiIndex.from_product(
    [cluster_ids, expected_hours],
    names=["cluster_id", "time"],
)

actual_index = pd.MultiIndex.from_frame(
    df[["cluster_id", "time"]]
)

unique_actual_index = actual_index.unique()

missing_observations = expected_index.difference(
    unique_actual_index
)

unexpected_observations = unique_actual_index.difference(
    expected_index
)

duplicate_count = actual_index.duplicated().sum()

expected_total = (
    EXPECTED_LOCATIONS * len(expected_hours)
)

matched_observations = len(
    expected_index.intersection(unique_actual_index)
)

completeness = (
    matched_observations / expected_total * 100
)

print(f"Expected hours per location: {len(expected_hours):,}")
print(f"Expected total observations: {expected_total:,}")
print(f"Actual observations: {len(df):,}")
print(f"Matched observations: {matched_observations:,}")
print(f"Missing hours at observed locations: {len(missing_observations):,}")
print(f"Unexpected observations: {len(unexpected_observations):,}")
print(f"Duplicate observations: {duplicate_count:,}")
print(f"Overall completeness: {completeness:.4f}%")

if len(missing_observations):
    print("\nSample missing observations:")

    print(
        missing_observations.to_frame(index=False)
        .head(20)
        .to_string(index=False)
    )

location_coverage = (
    df.groupby(["cluster_id", "technology"])["time"]
    .nunique()
    .reset_index(name="observed_hours")
)

location_coverage["expected_hours"] = len(
    expected_hours
)

location_coverage["missing_hours"] = (
    location_coverage["expected_hours"]
    - location_coverage["observed_hours"]
)

print("\nLocation coverage summary:")

print(
    location_coverage[
        ["observed_hours", "missing_hours"]
    ].describe()
)


# ============================================================
# 4. MONTHLY COMPLETENESS
# ============================================================

print("\n" + "=" * 70)
print("4. MONTHLY COMPLETENESS")
print("=" * 70)

df["month"] = df["time"].dt.strftime("%Y-%m")

monthly_expected = (
    pd.Series(expected_hours.strftime("%Y-%m"))
    .value_counts()
    .sort_index()
    * EXPECTED_LOCATIONS
)

monthly_observed = (
    df.drop_duplicates(["cluster_id", "time"])
    .groupby("month")
    .size()
)

monthly_coverage = pd.DataFrame({
    "expected": monthly_expected,
    "observed": monthly_observed,
}).fillna(0)

monthly_coverage["missing"] = (
    monthly_coverage["expected"]
    - monthly_coverage["observed"]
)

monthly_coverage["completeness_pct"] = (
    monthly_coverage["observed"]
    / monthly_coverage["expected"]
    * 100
)

print(monthly_coverage.to_string())


# ============================================================
# 5. MEASUREMENT QUALITY
# ============================================================

print("\n" + "=" * 70)
print("5. MEASUREMENT QUALITY")
print("=" * 70)

# Broad engineering plausibility thresholds.
# These are project-defined checks, not official ERA5 limits.

RANGES = {
    "temperature_2m": (-90, 60),
    "precipitation": (0, None),
    "cloud_cover": (0, 100),
    "wind_speed_10m": (0, None),
    "wind_speed_100m": (0, None),
    "wind_direction_100m": (0, 360),
    "shortwave_radiation": (0, None),
    "direct_radiation": (0, None),
    "diffuse_radiation": (0, None),
}

quality_records = []

for variable in WEATHER_VARIABLES:

    original = df[variable]

    numeric = pd.Series(
    pd.to_numeric(original, errors="coerce"),
    index=original.index,
    )

    missing = original.isna()

    invalid = (
        original.notna()
        & numeric.isna()
    )

    non_finite = (
        numeric.notna()
        & ~np.isfinite(numeric)
    )

    lower, upper = RANGES[variable]

    range_violation = pd.Series(
        False,
        index=df.index,
    )

    if lower is not None:
        range_violation |= numeric < lower

    if upper is not None:
        range_violation |= numeric > upper

    quality_records.append({
        "variable": variable,
        "missing": int(missing.sum()),
        "invalid_numeric": int(invalid.sum()),
        "non_finite": int(non_finite.sum()),
        "range_violations": int(
            range_violation.sum()
        ),
        "zero_values": int((numeric == 0).sum()),
    })

    df[variable] = numeric.replace(
        [np.inf, -np.inf],
        np.nan,
    )

quality_df = pd.DataFrame(quality_records)

print(quality_df.to_string(index=False))

total_measurements = (
    len(df) * len(WEATHER_VARIABLES)
)

expected_total_measurements = (
    expected_total * len(WEATHER_VARIABLES)
)

print(
    f"\nExpected measurements: "
    f"{expected_total_measurements:,}"
)

print(
    f"Actual measurement slots: "
    f"{total_measurements:,}"
)

print(
    f"Missing measurements: "
    f"{quality_df['missing'].sum():,}"
)

print(
    f"Range violations: "
    f"{quality_df['range_violations'].sum():,}"
)


# ============================================================
# 6. WEATHER GRID DISPLACEMENT
# ============================================================

print("\n" + "=" * 70)
print("6. WEATHER GRID DISPLACEMENT")
print("=" * 70)

grid_columns = [
    "cluster_id",
    "technology",
    "requested_latitude",
    "requested_longitude",
    "returned_latitude",
    "returned_longitude",
    "grid_displacement_km",
    "grid_displacement_warning",
]

grid_df = metadata_df[
    grid_columns
].drop_duplicates()

print("\nGrid displacement statistics (km):")

print(
    grid_df["grid_displacement_km"]
    .describe(percentiles=[0.5, 0.95, 0.99])
    .round(3)
)

print("\nGrid displacement by technology:")

print(
    grid_df.groupby("technology")[
        "grid_displacement_km"
    ]
    .agg(["min", "mean", "max"])
    .round(3)
)

print("\nTen largest grid displacements:")

print(
    grid_df.nlargest(
        10,
        "grid_displacement_km",
    )[
        [
            "cluster_id",
            "technology",
            "grid_displacement_km",
            "grid_displacement_warning",
        ]
    ].to_string(index=False)
)

print(
    "\nLocations with grid displacement warnings: "
    f"{grid_df.loc[grid_df['grid_displacement_warning'], 'cluster_id'].nunique()}"
)

print(
    "Unique returned weather grid points: "
    f"{grid_df[['returned_latitude', 'returned_longitude']].drop_duplicates().shape[0]}"
)


# ============================================================
# 7. CAPACITY WEIGHT VALIDATION
# ============================================================

print("\n" + "=" * 70)
print("7. CAPACITY WEIGHT VALIDATION")
print("=" * 70)

weights = metadata_df[
    [
        "cluster_id",
        "technology",
        "cluster_capacity_mw",
        "technology_capacity_weight",
    ]
].drop_duplicates()

weight_conflicts = weights[
    weights.duplicated(
        subset=["cluster_id"],
        keep=False,
    )
]

print(
    f"Locations with conflicting capacity weights: "
    f"{weight_conflicts['cluster_id'].nunique()}"
)

weight_summary = weights.groupby(
    "technology"
).agg(
    locations=("cluster_id", "nunique"),
    represented_capacity_mw=(
        "cluster_capacity_mw",
        "sum",
    ),
    total_weight=(
        "technology_capacity_weight",
        "sum",
    ),
)

weight_summary["weight_validation"] = np.where(
    np.isclose(
        weight_summary["total_weight"],
        1.0,
        rtol=0,
        atol=1e-6,
    ),
    "passed",
    "failed",
)

print(weight_summary.to_string())


# ============================================================
# 8. WEATHER VARIABLE STATISTICS
# ============================================================

print("\n" + "=" * 70)
print("8. WEATHER VARIABLE STATISTICS")
print("=" * 70)

statistics = df[
    WEATHER_VARIABLES
].describe(
    percentiles=[0.01, 0.5, 0.95, 0.99]
).T

print(statistics.round(3).to_string())


# ============================================================
# 9. MONTHLY WEATHER PATTERNS
# ============================================================

print("\n" + "=" * 70)
print("9. MONTHLY WEATHER PATTERNS")
print("=" * 70)

monthly_weather = df.groupby(
    "month"
).agg(
    mean_temperature_c=("temperature_2m", "mean"),
    mean_cloud_cover_pct=("cloud_cover", "mean"),
    mean_wind_10m_ms=("wind_speed_10m", "mean"),
    mean_wind_100m_ms=("wind_speed_100m", "mean"),
    mean_shortwave_wm2=("shortwave_radiation", "mean"),
    mean_hourly_precipitation_mm=("precipitation", "mean"),
)

print(monthly_weather.round(3).to_string())

print("\nWeather averages by technology:")

print(
    df.groupby("technology")[
        [
            "temperature_2m",
            "cloud_cover",
            "wind_speed_10m",
            "wind_speed_100m",
            "shortwave_radiation",
        ]
    ]
    .mean()
    .round(3)
    .to_string()
)

# ============================================================
# 10. LOCATION MANIFEST AND CAPACITY RECONCILIATION
# ============================================================

print("\n" + "=" * 70)
print("10. LOCATION MANIFEST AND CAPACITY RECONCILIATION")
print("=" * 70)

processed_directory = (
    ROOT_DIR / "data" / "processed" / "weather"
)

manifest = pd.read_csv(
    processed_directory / "weather_locations.csv",
    dtype={"representative_project_id": str},
)

mapping = pd.read_csv(
    processed_directory / "project_cluster_mapping.csv",
    dtype={
        "project_id": str,
        "representative_project_id": str,
    },
)

print(f"Manifest locations: {len(manifest)}")
print(f"Mapped projects: {len(mapping):,}")

manifest_ids = set(manifest["cluster_id"])
ingested_ids = set(metadata_df["cluster_id"])
mapped_ids = set(mapping["cluster_id"])

missing_clusters = manifest_ids - ingested_ids
unexpected_clusters = ingested_ids - manifest_ids
unmapped_clusters = manifest_ids - mapped_ids
unknown_mapping_clusters = mapped_ids - manifest_ids

duplicate_manifest_ids = (
    manifest["cluster_id"].duplicated().sum()
)

duplicate_project_ids = (
    mapping["project_id"].duplicated().sum()
)

print(f"\nMissing clusters: {sorted(missing_clusters)}")
print(f"Unexpected clusters: {sorted(unexpected_clusters)}")
print(f"Unmapped clusters: {sorted(unmapped_clusters)}")

print(
    f"Unknown mapping clusters: "
    f"{sorted(unknown_mapping_clusters)}"
)

print(f"Duplicate manifest IDs: {duplicate_manifest_ids}")
print(f"Duplicate project IDs: {duplicate_project_ids}")


# ------------------------------------------------------------
# A. Manifest versus ingestion metadata
# ------------------------------------------------------------

metadata_columns = [
    "cluster_id",
    "technology",
    "representative_project_id",
    "representative_site_name",
    "requested_latitude",
    "requested_longitude",
    "cluster_capacity_mw",
    "technology_capacity_weight",
]

ingested_locations = metadata_df[
    metadata_columns
].drop_duplicates().copy()

ingested_locations["representative_project_id"] = (
    ingested_locations["representative_project_id"]
    .astype(str)
)

reconciliation = manifest.merge(
    ingested_locations,
    on="cluster_id",
    how="outer",
    suffixes=("_manifest", "_ingested"),
    indicator=True,
)

matched_clusters = reconciliation[
    reconciliation["_merge"] == "both"
].copy()

comparison_results = {}

for column in [
    "technology",
    "representative_project_id",
    "representative_site_name",
]:
    comparison_results[column] = int(
        (
            matched_clusters[f"{column}_manifest"]
            != matched_clusters[f"{column}_ingested"]
        ).sum()
    )

numeric_comparisons = [
    ("latitude", "requested_latitude", 1e-8),
    ("longitude", "requested_longitude", 1e-8),
    (
        "cluster_capacity_mw_manifest",
        "cluster_capacity_mw_ingested",
        1e-6,
    ),
    (
        "technology_capacity_weight_manifest",
        "technology_capacity_weight_ingested",
        1e-8,
    ),
]

for left, right, tolerance in numeric_comparisons:

    comparison_results[left] = int(
        (
            ~np.isclose(
                matched_clusters[left],
                matched_clusters[right],
                rtol=0,
                atol=tolerance,
            )
        ).sum()
    )

print("\nManifest versus ingestion mismatches:")

for field, count in comparison_results.items():
    print(f"{field}: {count}")

metadata_mismatches = sum(
    comparison_results.values()
)


# ------------------------------------------------------------
# B. Reconcile mapped project capacity
# ------------------------------------------------------------

mapped_capacity = mapping.groupby(
    "cluster_id",
    as_index=False,
).agg(
    mapped_project_count=("project_id", "size"),
    mapped_capacity_mw=("capacity_mw", "sum"),
)

capacity_reconciliation = manifest.merge(
    mapped_capacity,
    on="cluster_id",
    how="outer",
)

capacity_reconciliation["capacity_difference_mw"] = (
    capacity_reconciliation["cluster_capacity_mw"]
    - capacity_reconciliation["mapped_capacity_mw"]
)

capacity_reconciliation["project_count_difference"] = (
    capacity_reconciliation["project_count"]
    - capacity_reconciliation["mapped_project_count"]
)

capacity_mismatches = int(
    (
        ~np.isclose(
            capacity_reconciliation["cluster_capacity_mw"],
            capacity_reconciliation["mapped_capacity_mw"],
            rtol=0,
            atol=1e-6,
        )
    ).sum()
)

project_count_mismatches = int(
    (
        capacity_reconciliation["project_count_difference"]
        != 0
    ).sum()
)

print("\nCapacity reconciliation:")

print(
    f"Manifest capacity: "
    f"{manifest['cluster_capacity_mw'].sum():,.2f} MW"
)

print(
    f"Mapped project capacity: "
    f"{mapping['capacity_mw'].sum():,.2f} MW"
)

print(f"Cluster capacity mismatches: {capacity_mismatches}")
print(f"Project count mismatches: {project_count_mismatches}")

invalid_project_capacity = int(
    (
        ~np.isfinite(mapping["capacity_mw"])
        | (mapping["capacity_mw"] <= 0)
    ).sum()
)

print(f"Invalid project capacities: {invalid_project_capacity}")


# ------------------------------------------------------------
# C. Reconcile technology and representative project
# ------------------------------------------------------------

mapping_check = mapping.merge(
    manifest[
        [
            "cluster_id",
            "technology",
            "representative_project_id",
        ]
    ],
    on="cluster_id",
    how="left",
    suffixes=("_project", "_manifest"),
)

technology_mismatches = int(
    (
        mapping_check["technology_project"]
        != mapping_check["technology_manifest"]
    ).sum()
)

representative_mismatches = int(
    (
        mapping_check["representative_project_id_project"]
        != mapping_check["representative_project_id_manifest"]
    ).sum()
)

representative_membership = mapping_check[
    mapping_check["project_id"]
    == mapping_check["representative_project_id_manifest"]
]

missing_representatives = (
    manifest_ids
    - set(representative_membership["cluster_id"])
)

print(f"\nTechnology mismatches: {technology_mismatches}")

print(
    f"Representative project mismatches: "
    f"{representative_mismatches}"
)

print(
    f"Clusters missing their representative project: "
    f"{sorted(missing_representatives)}"
)


# ------------------------------------------------------------
# D. Independently recalculate capacity weights
# ------------------------------------------------------------

manifest["calculated_weight"] = (
    manifest["cluster_capacity_mw"]
    / manifest.groupby("technology")[
        "cluster_capacity_mw"
    ].transform("sum")
)

weight_mismatches = int(
    (
        ~np.isclose(
            manifest["technology_capacity_weight"],
            manifest["calculated_weight"],
            rtol=0,
            atol=1e-8,
        )
    ).sum()
)

print(f"\nCalculated capacity weight mismatches: {weight_mismatches}")


# ------------------------------------------------------------
# E. Historical operational date eligibility
# ------------------------------------------------------------

operational_dates = pd.to_datetime(
    mapping["operational_date"],
    errors="coerce",
)

year_start = pd.Timestamp(f"{TARGET_YEAR}-01-01")
year_end = pd.Timestamp(f"{TARGET_YEAR}-12-31")

missing_operational_dates = int(
    operational_dates.isna().sum()
)

operational_before_year = int(
    (operational_dates < year_start).sum()
)

operational_during_year = int(
    (
        (operational_dates >= year_start)
        & (operational_dates <= year_end)
    ).sum()
)

operational_after_year = int(
    (operational_dates > year_end).sum()
)

print("\nHistorical operational date eligibility:")

print(
    f"Operational before {TARGET_YEAR}: "
    f"{operational_before_year:,}"
)

print(
    f"Operational during {TARGET_YEAR}: "
    f"{operational_during_year:,}"
)

print(
    f"Operational after {TARGET_YEAR}: "
    f"{operational_after_year:,}"
)

print(
    f"Missing or invalid operational dates: "
    f"{missing_operational_dates}"
)


# ------------------------------------------------------------
# F. Reconciliation checks
# ------------------------------------------------------------

reconciliation_checks = {
    "Unique manifest cluster IDs": duplicate_manifest_ids == 0,
    "Unique mapped project IDs": duplicate_project_ids == 0,
    "Complete manifest coverage": (
        not missing_clusters
        and not unexpected_clusters
    ),
    "Complete project mapping": (
        not unmapped_clusters
        and not unknown_mapping_clusters
    ),
    "Manifest metadata agreement": (
        metadata_mismatches == 0
        and not ingested_locations["cluster_id"].duplicated().any()
    ),
    "Mapped capacity reconciliation": capacity_mismatches == 0,
    "Mapped project count reconciliation": project_count_mismatches == 0,
    "Valid mapped project capacities": invalid_project_capacity == 0,
    "Mapped technology consistency": technology_mismatches == 0,
    "Representative project consistency": representative_mismatches == 0,
    "Representative project membership": not missing_representatives,
    "Recalculated capacity weights": weight_mismatches == 0,
    "Historical operational dates present": missing_operational_dates == 0,
    "No post-year operational projects": operational_after_year == 0,
}

# ============================================================
# 11. FINAL VALIDATION SUMMARY
# ============================================================

print("\n" + "=" * 70)
print("11. FINAL VALIDATION SUMMARY")
print("=" * 70)

checks = {
    "File integrity": not integrity_issues,
    "Expected batch count": len(frames) == EXPECTED_BATCHES,
    "Expected location count": len(cluster_ids) == EXPECTED_LOCATIONS,
    "Location metadata consistency": location_conflicts.empty,
    "Expected observation count": len(df) == expected_total,
    "Hourly completeness": matched_observations == expected_total,
    "No unexpected observations": len(unexpected_observations) == 0,
    "No duplicate observations": duplicate_count == 0,
    "No missing measurements": quality_df["missing"].sum() == 0,
    "Valid numeric measurements": quality_df["invalid_numeric"].sum() == 0,
    "Finite measurements": quality_df["non_finite"].sum() == 0,
    "Measurement range validation": quality_df["range_violations"].sum() == 0,
    "Capacity weight consistency": weight_conflicts.empty,
    "Capacity weight totals": (
        weight_summary["weight_validation"] == "passed"
    ).all(),
}

checks.update(reconciliation_checks)

for check, passed in checks.items():
    status = "PASS" if passed else "FAIL"
    print(f"{status:5} | {check}")

passed_count = sum(bool(value) for value in checks.values())

print(
    f"\nValidation checks passed: "
    f"{passed_count}/{len(checks)}"
)

if all(checks.values()):
    print("\nHistorical weather validation PASSED.")
else:
    print("\nHistorical weather validation requires investigation.")
    raise SystemExit(1)