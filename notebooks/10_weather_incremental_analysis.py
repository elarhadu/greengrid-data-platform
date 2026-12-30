import hashlib
import json

import numpy as np
import pandas as pd

from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.utils.watermark import load_watermark


# ============================================================
# 1. CONFIGURATION AND EXPECTED COVERAGE
# ============================================================

config = load_config()["sources"]["weather"]

raw_directory = ROOT_DIR / config["raw_directory"]

state_path = (
    ROOT_DIR / config["incremental"]["state_file"]
)

historical_start = pd.Timestamp(
    config["historical"]["start_date"],
    tz="UTC",
)

watermark = load_watermark(
    state_path=state_path,
    initial_watermark=config["incremental"][
        "initial_watermark"
    ],
)

coverage_end = (
    pd.Timestamp(watermark.date(), tz="UTC")
    + pd.Timedelta(hours=23)
)

weather_variables = config["hourly_variables"]

expected_units = config["expected_units"]

locations = pd.read_csv(
    ROOT_DIR
    / config["location_directory"]
    / "weather_locations.csv",
    dtype={
        "cluster_id": str,
        "representative_project_id": str,
    },
)

expected_clusters = sorted(
    locations["cluster_id"].unique().tolist()
)

expected_hours = pd.date_range(
    start=historical_start,
    end=coverage_end,
    freq="h",
)

business_key = ["cluster_id", "timestamp"]

expected_observations = (
    len(expected_clusters) * len(expected_hours)
)

print("=" * 70)
print("1. EXPECTED DATASET COVERAGE")
print("=" * 70)

print(f"Coverage start: {historical_start}")
print(f"Coverage end: {coverage_end}")
print(f"Expected locations: {len(expected_clusters)}")
print(f"Expected hours per location: {len(expected_hours):,}")
print(f"Expected observations: {expected_observations:,}")


# ============================================================
# 2. FILE INTEGRITY AND METADATA VALIDATION
# ============================================================

print("\n" + "=" * 70)
print("2. FILE INTEGRITY AND METADATA VALIDATION")
print("=" * 70)

metadata_files = sorted(
    raw_directory.glob("weather_*.metadata.json")
)

frames = []
metadata_records = []
integrity_issues = []
verified_raw_files = set()

for metadata_path in metadata_files:

    try:

        metadata = json.loads(
            metadata_path.read_text(encoding="utf-8")
        )

        raw_path = raw_directory / metadata["filename"]

        if not raw_path.is_file():
            raise ValueError("Raw file does not exist.")

        if raw_path in verified_raw_files:
            raise ValueError("Duplicate raw file reference.")

        raw_bytes = raw_path.read_bytes()

        actual_checksum = hashlib.sha256(
            raw_bytes
        ).hexdigest()

        if actual_checksum != metadata["sha256"]:
            raise ValueError("Checksum mismatch.")

        if len(raw_bytes) != metadata["file_size_bytes"]:
            raise ValueError("File size mismatch.")

        payload = json.loads(raw_bytes)

        if payload["hourly_units"] != expected_units:
            raise ValueError("Unexpected measurement units.")

        if metadata["hourly_units"] != expected_units:
            raise ValueError("Metadata unit mismatch.")

        hourly = payload["hourly"]

        required_fields = ["time", *weather_variables]

        if not set(required_fields).issubset(hourly):
            raise ValueError("Missing hourly fields.")

        batch = pd.DataFrame({
            field: hourly[field]
            for field in required_fields
        })

        batch = batch.rename(
            columns={"time": "timestamp"}
        )

        batch["timestamp"] = pd.to_datetime(
            batch["timestamp"],
            utc=True,
            errors="raise",
        )

        parameters = metadata["request_parameters"]

        batch_start = pd.Timestamp(
            parameters["start_date"],
            tz="UTC",
        )

        batch_end = (
            pd.Timestamp(
                parameters["end_date"],
                tz="UTC",
            )
            + pd.Timedelta(hours=23)
        )

        expected_batch_hours = pd.date_range(
            batch_start,
            batch_end,
            freq="h",
        )

        if not pd.DatetimeIndex(
            batch["timestamp"]
        ).equals(expected_batch_hours):
            raise ValueError("Batch timestamp mismatch.")

        if len(batch) != metadata["row_count"]:
            raise ValueError("Row count mismatch.")

        if (
            len(batch) * len(weather_variables)
            != metadata["measurement_count"]
        ):
            raise ValueError("Measurement count mismatch.")

        for validation in [
            "schema_validation",
            "unit_validation",
            "timestamp_validation",
        ]:

            if metadata.get(validation) != "passed":
                raise ValueError(
                    f"Failed metadata validation: {validation}"
                )

        batch["cluster_id"] = str(
            metadata["cluster_id"]
        )

        batch["technology"] = metadata["technology"]

        batch["ingested_at_utc"] = pd.to_datetime(
            metadata["ingested_at_utc"],
            utc=True,
            errors="raise",
        )

        if batch["ingested_at_utc"].isna().any():
            raise ValueError("Missing ingestion timestamp.")

        batch["source_file"] = raw_path.name

        frames.append(batch)

        metadata_records.append(metadata)

        verified_raw_files.add(raw_path)

    except Exception as error:

        integrity_issues.append({
            "file": metadata_path.name,
            "error": str(error),
        })

print(f"Metadata files discovered: {len(metadata_files):,}")
print(f"Verified batches: {len(frames):,}")
print(f"Integrity issues: {len(integrity_issues):,}")

if integrity_issues:

    print(
        pd.DataFrame(integrity_issues)
        .to_string(index=False)
    )

    raise SystemExit(1)

if not frames:
    raise SystemExit("No valid weather batches found.")

df = pd.concat(
    frames,
    ignore_index=True,
)

raw_files = set(
    path
    for path in raw_directory.glob("weather_*.json")
    if not path.name.endswith(".metadata.json")
)

unreferenced_files = (
    raw_files - verified_raw_files
)

exploration_files = {
    path
    for path in unreferenced_files
    if path.name.startswith("weather_sample_")
}

orphan_files = (
    unreferenced_files - exploration_files
)

print(f"Raw observations: {len(df):,}")
print(f"Exploration files excluded: {len(exploration_files)}")
print(f"Unreferenced production files: {len(orphan_files)}")


# ============================================================
# 3. LOCATION AND TECHNOLOGY RECONCILIATION
# ============================================================

print("\n" + "=" * 70)
print("3. LOCATION AND TECHNOLOGY RECONCILIATION")
print("=" * 70)

if locations["cluster_id"].isna().any():
    raise SystemExit("Missing cluster IDs in manifest.")

if locations["cluster_id"].duplicated().any():
    raise SystemExit("Duplicate cluster IDs in manifest.")

observed_clusters = set(
    df["cluster_id"].unique()
)

missing_clusters = (
    set(expected_clusters) - observed_clusters
)

unexpected_clusters = (
    observed_clusters - set(expected_clusters)
)

technology_mapping = locations.set_index(
    "cluster_id"
)["technology"]

expected_technology = df["cluster_id"].map(
    technology_mapping
)

technology_mismatches = int(
    df["technology"].ne(expected_technology).sum()
)

print(f"Observed locations: {len(observed_clusters)}")
print(f"Missing clusters: {sorted(missing_clusters)}")
print(f"Unexpected clusters: {sorted(unexpected_clusters)}")
print(f"Technology mismatches: {technology_mismatches:,}")


# ============================================================
# 3A. DETAILED LOCATION MANIFEST RECONCILIATION
# ============================================================

print("\n" + "=" * 70)
print("3A. LOCATION MANIFEST RECONCILIATION")
print("=" * 70)

manifest = locations.set_index("cluster_id")

metadata_df = pd.DataFrame(metadata_records)

metadata_df["cluster_id"] = (
    metadata_df["cluster_id"].astype(str)
)

manifest_mismatches = {}


# Compare text and identifier fields.

text_fields = {
    "technology": "technology",
    "representative_project_id": "representative_project_id",
    "representative_site_name": "representative_site_name",
}

for metadata_field, manifest_field in text_fields.items():

    actual = metadata_df[metadata_field]

    expected = metadata_df["cluster_id"].map(
        manifest[manifest_field]
    )

    matches = (
        actual.notna()
        & expected.notna()
        & actual.astype(str).eq(expected.astype(str))
    )

    manifest_mismatches[metadata_field] = int(
        (~matches).sum()
    )


# Compare numeric fields using explicit tolerances.

numeric_fields = {
    "requested_latitude": ("latitude", 1e-8),
    "requested_longitude": ("longitude", 1e-8),
    "cluster_capacity_mw": ("cluster_capacity_mw", 1e-6),
    "technology_capacity_weight": (
        "technology_capacity_weight",
        1e-10,
    ),
}

for metadata_field, (
    manifest_field,
    tolerance,
) in numeric_fields.items():

    actual = pd.to_numeric(
        metadata_df[metadata_field],
        errors="coerce",
    ).to_numpy(dtype=float)

    expected = pd.to_numeric(
        metadata_df["cluster_id"].map(
            manifest[manifest_field]
        ),
        errors="coerce",
    ).to_numpy(dtype=float)

    matches = (
        np.isfinite(actual)
        & np.isfinite(expected)
        & np.isclose(
            actual,
            expected,
            rtol=0,
            atol=tolerance,
            equal_nan=False,
        )
    )

    manifest_mismatches[metadata_field] = int(
        (~matches).sum()
    )


# Validate request coordinates against recorded coordinates.

request_coordinate_mismatches = 0

for metadata in metadata_records:

    params = metadata["request_parameters"]

    try:

        coordinates = np.array([
            float(params["latitude"]),
            float(params["longitude"]),
            float(metadata["requested_latitude"]),
            float(metadata["requested_longitude"]),
        ])

        latitude_matches = np.isclose(
            coordinates[0],
            coordinates[2],
            rtol=0,
            atol=1e-8,
        )

        longitude_matches = np.isclose(
            coordinates[1],
            coordinates[3],
            rtol=0,
            atol=1e-8,
        )

        coordinates_valid = (
            np.isfinite(coordinates).all()
            and latitude_matches
            and longitude_matches
        )

    except (KeyError, TypeError, ValueError):

        coordinates_valid = False

    if not coordinates_valid:
        request_coordinate_mismatches += 1


# Validate technology-level capacity weights.

weight_values = pd.to_numeric(
    locations["technology_capacity_weight"],
    errors="coerce",
)

invalid_weight_values = int(
    (
        ~np.isfinite(weight_values)
        | weight_values.le(0)
        | weight_values.gt(1)
    ).sum()
)

weight_totals = (
    locations.assign(
        technology_capacity_weight=weight_values
    )
    .groupby("technology")[
        "technology_capacity_weight"
    ]
    .sum()
)

invalid_weight_totals = int(
    (
        ~np.isclose(
            weight_totals.to_numpy(dtype=float),
            1.0,
            rtol=0,
            atol=1e-8,
        )
    ).sum()
)

total_manifest_mismatches = sum(
    manifest_mismatches.values()
)

print(f"Manifest locations: {len(manifest):,}")
print(f"Metadata records checked: {len(metadata_df):,}")

print("\nManifest field mismatches:")

for field, count in manifest_mismatches.items():
    print(f"{field}: {count:,}")

print(
    "\nTotal manifest field mismatches: "
    f"{total_manifest_mismatches:,}"
)

print(
    "Request coordinate mismatches: "
    f"{request_coordinate_mismatches:,}"
)

print("\nCapacity weight totals by technology:")

print(weight_totals.to_string())

print(
    f"Invalid individual capacity weights: "
    f"{invalid_weight_values:,}"
)

print(
    f"Invalid technology weight totals: "
    f"{invalid_weight_totals:,}"
)


# ============================================================
# 4. RAW MEASUREMENT QUALITY
# ============================================================

print("\n" + "=" * 70)
print("4. RAW MEASUREMENT QUALITY")
print("=" * 70)

valid_ranges = {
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

for variable in weather_variables:

    original = df[variable]

    numeric = pd.Series(
        pd.to_numeric(original, errors="coerce"),
        index=original.index,
    )

    missing = int(original.isna().sum())

    invalid = int(
        (original.notna() & numeric.isna()).sum()
    )

    non_finite = int(
        (
            numeric.notna()
            & ~np.isfinite(numeric)
        ).sum()
    )

    lower, upper = valid_ranges[variable]

    violations = pd.Series(
        False,
        index=df.index,
    )

    if lower is not None:
        violations |= numeric.lt(lower)

    if upper is not None:
        violations |= numeric.gt(upper)

    quality_records.append({
        "variable": variable,
        "missing": missing,
        "invalid_numeric": invalid,
        "non_finite": non_finite,
        "range_violations": int(violations.sum()),
    })

    df[variable] = numeric

quality = pd.DataFrame(quality_records)

print(quality.to_string(index=False))

quality_columns = [
    "missing",
    "invalid_numeric",
    "non_finite",
    "range_violations",
]

total_quality_issues = int(
    quality[quality_columns].sum().sum()
)

print(f"\nTotal quality issues: {total_quality_issues:,}")

if total_quality_issues:
    raise SystemExit("Raw measurement quality failed.")


# ============================================================
# 5. OVERLAP AND REVISION ANALYSIS
# ============================================================

print("\n" + "=" * 70)
print("5. OVERLAP AND REVISION ANALYSIS")
print("=" * 70)

overlap_mask = df.duplicated(
    subset=business_key,
    keep=False,
)

overlapping = df.loc[overlap_mask].copy()

excess_observations = int(
    df.duplicated(
        subset=business_key,
        keep="first",
    ).sum()
)

overlap_key_count = len(
    overlapping[business_key].drop_duplicates()
)

version_counts = (
    overlapping.groupby(business_key)
    .size()
)

print(f"Rows involved in overlaps: {len(overlapping):,}")
print(f"Overlapping business keys: {overlap_key_count:,}")
print(f"Excess observations: {excess_observations:,}")

print("\nVersions per overlapping business key:")

print(
    version_counts.value_counts()
    .sort_index()
    .to_string()
)

variation = (
    overlapping
    .groupby(business_key)[weather_variables]
    .nunique(dropna=False)
)

changed_measurements = variation.gt(1)

changed_keys = int(
    changed_measurements.any(axis=1).sum()
)

unchanged_keys = (
    overlap_key_count - changed_keys
)

print(f"\nUnchanged overlapping keys: {unchanged_keys:,}")
print(f"Changed overlapping keys: {changed_keys:,}")

print("\nChanged keys by weather variable:")

print(
    changed_measurements.sum()
    .to_string()
)

if not overlapping.empty:

    overlap_dates = (
        overlapping["timestamp"]
        .dt.strftime("%Y-%m-%d")
    )

    print("\nOverlapping observation dates:")

    print(
        overlap_dates.value_counts()
        .sort_index()
        .to_string()
    )


# ============================================================
# 6. LATEST-VERSION SELECTION
# ============================================================

print("\n" + "=" * 70)
print("6. LATEST-VERSION SELECTION")
print("=" * 70)

# Check whether conflicting measurements have
# identical ingestion timestamps.

timestamp_variation = (
    overlapping.groupby(
        business_key + ["ingested_at_utc"]
    )[weather_variables]
    .nunique(dropna=False)
)

ambiguous_versions = int(
    timestamp_variation.gt(1)
    .any(axis=1)
    .sum()
)

print(
    "Conflicting versions with identical ingestion "
    f"timestamps: {ambiguous_versions:,}"
)

if ambiguous_versions:
    raise SystemExit("Ambiguous weather versions detected.")

resolved = (
    df.sort_values(
        business_key
        + ["ingested_at_utc", "source_file"]
    )
    .drop_duplicates(
        subset=business_key,
        keep="last",
    )
    .reset_index(drop=True)
)

remaining_duplicates = int(
    resolved.duplicated(
        subset=business_key
    ).sum()
)

print(f"Raw observations: {len(df):,}")
print(f"Resolved observations: {len(resolved):,}")

print(
    f"Removed excess observations: "
    f"{len(df) - len(resolved):,}"
)

print(f"Remaining duplicates: {remaining_duplicates:,}")


# ============================================================
# 7. COMBINED HOURLY COVERAGE
# ============================================================

print("\n" + "=" * 70)
print("7. COMBINED HOURLY COVERAGE")
print("=" * 70)

expected_index = pd.MultiIndex.from_product(
    [
        expected_clusters,
        expected_hours,
    ],
    names=business_key,
)

observed_index = pd.MultiIndex.from_frame(
    resolved[business_key]
)

missing_keys = expected_index.difference(
    observed_index
)

unexpected_keys = observed_index.difference(
    expected_index
)

matched_count = len(
    expected_index.intersection(observed_index)
)

completeness = (
    matched_count / len(expected_index) * 100
)

print(f"Expected observations: {len(expected_index):,}")
print(f"Actual unique observations: {len(observed_index):,}")
print(f"Matched observations: {matched_count:,}")
print(f"Missing observations: {len(missing_keys):,}")
print(f"Unexpected observations: {len(unexpected_keys):,}")
print(f"Overall completeness: {completeness:.4f}%")

if len(missing_keys):

    print("\nFirst missing observations:")
    print(missing_keys[:20])

if len(unexpected_keys):

    print("\nFirst unexpected observations:")
    print(unexpected_keys[:20])


# ============================================================
# 8. MONTHLY AND ANNUAL COVERAGE
# ============================================================

print("\n" + "=" * 70)
print("8. MONTHLY AND ANNUAL COVERAGE")
print("=" * 70)

expected_frame = expected_index.to_frame(
    index=False
)

expected_frame["month"] = (
    expected_frame["timestamp"]
    .dt.strftime("%Y-%m")
)

resolved["month"] = (
    resolved["timestamp"]
    .dt.strftime("%Y-%m")
)

monthly = pd.concat(
    [
        expected_frame.groupby("month")
        .size()
        .rename("expected"),

        resolved.groupby("month")
        .size()
        .rename("observed"),
    ],
    axis=1,
).fillna(0).astype(int)

monthly["missing"] = (
    monthly["expected"] - monthly["observed"]
)

monthly["completeness_pct"] = (
    monthly["observed"]
    / monthly["expected"].replace(0, np.nan)
    * 100
)

print(monthly.to_string())

resolved["year"] = (
    resolved["timestamp"].dt.year
)

print("\nAnnual observations by technology:")

print(
    resolved.groupby(
        ["year", "technology"]
    )
    .size()
    .unstack(fill_value=0)
    .to_string()
)

print("\nAnnual observation totals:")

print(
    resolved.groupby("year")
    .size()
    .to_string()
)


# ============================================================
# 9. CHECKPOINT RECONCILIATION
# ============================================================

print("\n" + "=" * 70)
print("9. CHECKPOINT RECONCILIATION")
print("=" * 70)

location_coverage = (
    resolved.groupby("cluster_id")
    .agg(
        first_observation=("timestamp", "min"),
        last_observation=("timestamp", "max"),
        observation_count=("timestamp", "size"),
    )
)

location_coverage["expected_count"] = len(
    expected_hours
)

location_coverage["missing_count"] = (
    location_coverage["expected_count"]
    - location_coverage["observation_count"]
)

checkpoint_mismatches = int(
    location_coverage["last_observation"]
    .ne(coverage_end)
    .sum()
)

start_mismatches = int(
    location_coverage["first_observation"]
    .ne(historical_start)
    .sum()
)

print(f"Saved checkpoint: {watermark}")

print(
    f"Latest observation: "
    f"{resolved['timestamp'].max()}"
)

print(
    f"Locations with checkpoint mismatches: "
    f"{checkpoint_mismatches}"
)

print(
    f"Locations with start date mismatches: "
    f"{start_mismatches}"
)

print("\nObservation counts per location:")

print(
    location_coverage[
        ["observation_count", "missing_count"]
    ]
    .describe()
    .to_string()
)


# ============================================================
# 10. FINAL VALIDATION SUMMARY
# ============================================================

print("\n" + "=" * 70)
print("10. FINAL VALIDATION SUMMARY")
print("=" * 70)

checks = {
    "File integrity":
        not integrity_issues,

    "All metadata files verified":
        len(frames) == len(metadata_files),

    "No orphan production files":
        not orphan_files,

    "Unique manifest cluster IDs":
        not locations["cluster_id"].duplicated().any(),

    "Complete location coverage":
        not missing_clusters,

    "No unexpected locations":
        not unexpected_clusters,

    "Technology consistency":
        technology_mismatches == 0,

    "Manifest metadata agreement":
        total_manifest_mismatches == 0,

    "Request coordinate consistency":
        request_coordinate_mismatches == 0,

    "Technology capacity weight totals":
        invalid_weight_totals == 0
        and invalid_weight_values == 0,

    "Raw measurement quality":
        total_quality_issues == 0,

    "No ambiguous versions":
        ambiguous_versions == 0,

    "No remaining duplicate keys":
        remaining_duplicates == 0,

    "Expected unique observation count":
        len(resolved) == expected_observations,

    "Complete hourly coverage":
        len(missing_keys) == 0,

    "No unexpected observations":
        len(unexpected_keys) == 0,

    "Historical start reconciliation":
        start_mismatches == 0,

    "Checkpoint reconciliation":
        checkpoint_mismatches == 0,
}

for check, passed in checks.items():

    status = "PASS" if passed else "FAIL"

    print(f"{status:5} | {check}")

passed_count = sum(
    bool(value)
    for value in checks.values()
)

print(
    f"\nValidation checks passed: "
    f"{passed_count}/{len(checks)}"
)

print(
    f"Unique weather measurements: "
    f"{len(resolved) * len(weather_variables):,}"
)

if not all(checks.values()):

    raise SystemExit(
        "Combined weather validation FAILED."
    )

print("\nCombined weather validation PASSED.")