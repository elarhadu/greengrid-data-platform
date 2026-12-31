# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Bronze - Weather Observations
# MAGIC
# MAGIC Transform nested Open-Meteo hourly arrays into
# MAGIC observation-level Bronze Delta records.

# COMMAND ----------

import sys

from pathlib import Path
from pyspark.sql import functions as F

for directory in [Path.cwd(), *Path.cwd().parents]:

    source_directory = directory / "src"

    if (
        source_directory
        / "greengrid"
        / "bronze"
        / "verified_batches.py"
    ).is_file():

        sys.path.insert(
            0,
            str(source_directory),
        )

        break

else:
    raise RuntimeError(
        "GreenGrid source directory not found."
    )

# COMMAND ----------

from greengrid.bronze.verified_batches import (
    load_verified_json_batches,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure weather ingestion

# COMMAND ----------

BRONZE_TABLE = (
    "greengrid.bronze.weather_observations"
)

EXPECTED_BATCHES = 1350

EXPECTED_ROWS = 883200

EXPECTED_CLUSTERS = 50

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

HOURLY_FIELDS = list(EXPECTED_UNITS)

EXPECTED_VARIABLES = len(HOURLY_FIELDS) - 1

dbutils.widgets.text(
    "audit_batch_id",
    "7a1f62862f2d4a75839fd2c84c83d1c8",
)

AUDIT_BATCH_ID = dbutils.widgets.get(
    "audit_batch_id"
).strip()

spark.table(BRONZE_TABLE).schema

print(f"Audit batch: {AUDIT_BATCH_ID}")
print(f"Expected batches: {EXPECTED_BATCHES:,}")
print(f"Expected observations: {EXPECTED_ROWS:,}")
print(f"Expected clusters: {EXPECTED_CLUSTERS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load verified Open-Meteo batches

# COMMAND ----------

batches_df = load_verified_json_batches(
    spark=spark,
    audit_batch_id=AUDIT_BATCH_ID,
    source="weather",
    expected_batches=EXPECTED_BATCHES,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define weather source schemas

# COMMAND ----------

METADATA_SCHEMA = """
    source STRING,
    provider STRING,
    source_url STRING,
    model STRING,
    cluster_id STRING,
    technology STRING,
    representative_project_id STRING,
    representative_site_name STRING,
    cluster_capacity_mw DOUBLE,
    technology_capacity_weight DOUBLE,
    request_parameters STRUCT<
        start_date: STRING,
        end_date: STRING,
        timezone: STRING,
        models: STRING
    >,
    requested_latitude DOUBLE,
    requested_longitude DOUBLE,
    returned_latitude DOUBLE,
    returned_longitude DOUBLE,
    grid_displacement_km DOUBLE,
    hourly_units MAP<STRING, STRING>,
    ingested_at_utc STRING,
    filename STRING,
    file_size_bytes LONG,
    sha256 STRING,
    row_count LONG,
    variable_count LONG,
    measurement_count LONG,
    schema_validation STRING,
    unit_validation STRING,
    timestamp_validation STRING
"""

PAYLOAD_SCHEMA = """
    latitude DOUBLE,
    longitude DOUBLE,
    utc_offset_seconds LONG,
    timezone STRING,
    elevation DOUBLE,
    hourly_units MAP<STRING, STRING>,
    hourly MAP<STRING, ARRAY<STRING>>
"""

HOURLY_SCHEMA = (
    "MAP<STRING, ARRAY<STRING>>"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Parse nested weather JSON

# COMMAND ----------

parsed_df = (
    batches_df
    .withColumn(
        "metadata",
        F.from_json(
            "metadata_text",
            METADATA_SCHEMA,
            {"mode": "FAILFAST"},
        ),
    )
    .withColumn(
        "payload",
        F.from_json(
            "payload_text",
            PAYLOAD_SCHEMA,
            {"mode": "FAILFAST"},
        ),
    )
    .withColumn(
        "source_start_date",
        F.to_date(
            "metadata.request_parameters.start_date"
        ),
    )
    .withColumn(
        "source_end_date",
        F.to_date(
            "metadata.request_parameters.end_date"
        ),
    )
    .withColumn(
        "source_ingested_at_utc",
        F.to_timestamp(
            "metadata.ingested_at_utc"
        ),
    )
    .withColumn(
        "parsed_row_count",
        F.size(
            F.col("payload.hourly")["time"]
        ),
    )
    .withColumn(
        "expected_hours",
        (
            F.datediff(
                "source_end_date",
                "source_start_date",
            ) + 1
        ) * 24,
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate hourly fields, units and array lengths

# COMMAND ----------

expected_field_array = F.array(
    *[
        F.lit(field)
        for field in sorted(HOURLY_FIELDS)
    ]
)

valid_hourly_fields = (
    F.sort_array(
        F.map_keys("payload.hourly")
    )
    == expected_field_array
)

valid_payload_unit_fields = (
    F.sort_array(
        F.map_keys("payload.hourly_units")
    )
    == expected_field_array
)

valid_metadata_unit_fields = (
    F.sort_array(
        F.map_keys("metadata.hourly_units")
    )
    == expected_field_array
)

valid_array_lengths = F.lit(True)

valid_units = F.lit(True)

for field, unit in EXPECTED_UNITS.items():

    valid_array_lengths = (
        valid_array_lengths
        & (
            F.size(
                F.col("payload.hourly")[field]
            )
            == F.col("metadata.row_count")
        )
    )

    valid_units = (
        valid_units
        & (
            F.col("payload.hourly_units")[field]
            == F.lit(unit)
        )
        & (
            F.col("metadata.hourly_units")[field]
            == F.lit(unit)
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate source metadata

# COMMAND ----------

validated_df = (
    parsed_df
    .withColumn(
        "metadata_valid",
        F.coalesce(
            F.col("metadata").isNotNull()
            & F.col("payload").isNotNull()
            & (
                F.col("metadata.provider")
                == "Open-Meteo"
            )
            & (
                F.col("metadata.model")
                == "era5"
            )
            & (
                F.col("metadata.request_parameters.models")
                == "era5"
            )
            & (
                F.col("metadata.request_parameters.timezone")
                == "UTC"
            )
            & (
                F.col("payload.utc_offset_seconds")
                == 0
            )
            & (
                F.col("metadata.filename")
                == F.element_at(
                    F.split("source_file", "/"),
                    -1,
                )
            )
            & (
                F.col("metadata.sha256")
                == F.col("source_sha256")
            )
            & (
                F.col("metadata.file_size_bytes")
                == F.col("source_size_bytes")
            )
            & (
                F.col("metadata.row_count")
                == F.col("parsed_row_count")
            )
            & (
                F.col("expected_hours")
                == F.col("metadata.row_count")
            )
            & (
                F.col("metadata.row_count") > 0
            )
            & (
                F.col("metadata.variable_count")
                == EXPECTED_VARIABLES
            )
            & (
                F.col("metadata.measurement_count")
                == (
                    F.col("metadata.row_count")
                    * EXPECTED_VARIABLES
                )
            )
            & (
                F.col("metadata.schema_validation")
                == "passed"
            )
            & (
                F.col("metadata.unit_validation")
                == "passed"
            )
            & (
                F.col("metadata.timestamp_validation")
                == "passed"
            )
            & (
                F.abs(
                    F.col("payload.latitude")
                    - F.col("metadata.returned_latitude")
                ) < 0.000001
            )
            & (
                F.abs(
                    F.col("payload.longitude")
                    - F.col("metadata.returned_longitude")
                ) < 0.000001
            )
            & F.col("metadata.cluster_id").isNotNull()
            & F.col("metadata.technology").isNotNull()
            & F.col(
                "source_ingested_at_utc"
            ).isNotNull(),
            F.lit(False),
        ),
    )
    .withColumn(
        "hourly_data_valid",
        F.coalesce(
            valid_hourly_fields
            & valid_payload_unit_fields
            & valid_metadata_unit_fields
            & valid_array_lengths
            & valid_units
            & F.forall(
                F.col("payload.hourly")["time"],
                lambda value: value.isNotNull(),
            ),
            F.lit(False),
        ),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Reconcile the source batch inventory

# COMMAND ----------

batch_inventory = (
    validated_df
    .select(
        "source_file",
        "source_sha256",
        F.col("metadata.cluster_id").alias(
            "cluster_id"
        ),
        F.col("metadata.row_count").alias(
            "expected_rows"
        ),
        "parsed_row_count",
        "metadata_valid",
        "hourly_data_valid",
    )
    .collect()
)

batch_count = len(batch_inventory)

unique_batches = len({
    row["source_file"]
    for row in batch_inventory
})

cluster_count = len({
    row["cluster_id"]
    for row in batch_inventory
})

if (
    batch_count != EXPECTED_BATCHES
    or unique_batches != EXPECTED_BATCHES
):

    raise RuntimeError(
        "Weather batch inventory mismatch."
    )

invalid_batches = [
    row.asDict()
    for row in batch_inventory
    if (
        not row["metadata_valid"]
        or not row["hourly_data_valid"]
    )
]

if invalid_batches:

    for batch in invalid_batches[:20]:
        print(batch)

    raise RuntimeError(
        f"Weather batch validation failed: "
        f"{len(invalid_batches)} invalid batches."
    )

expected_rows = sum(
    row["expected_rows"]
    for row in batch_inventory
)

parsed_rows = sum(
    row["parsed_row_count"]
    for row in batch_inventory
)

if (
    expected_rows != EXPECTED_ROWS
    or parsed_rows != EXPECTED_ROWS
    or cluster_count != EXPECTED_CLUSTERS
):

    raise RuntimeError(
        "Weather source inventory validation failed."
    )

print(f"Verified batches: {batch_count:,}")
print(f"Verified clusters: {cluster_count}")
print(f"Expected observations: {expected_rows:,}")
print(f"Parsed observations: {parsed_rows:,}")
print("All weather source validation checks passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Flatten the hourly weather arrays

# COMMAND ----------

source_columns = [
    "source_file",
    "source_sha256",
    "source_metadata_sha256",
    "source_start_date",
    "source_end_date",
    "source_ingested_at_utc",
    "audit_batch_id",
    "audit_run_id",
]

metadata_columns = {
    "cluster_id": "cluster_id",
    "technology": "technology",
    "representative_project_id": (
        "representative_project_id"
    ),
    "representative_site_name": (
        "representative_site_name"
    ),
    "provider": "source_provider",
    "source_url": "source_url",
    "model": "source_model",
    "requested_latitude": "requested_latitude",
    "requested_longitude": "requested_longitude",
    "returned_latitude": "returned_latitude",
    "returned_longitude": "returned_longitude",
    "grid_displacement_km": "grid_displacement_km",
    "cluster_capacity_mw": "cluster_capacity_mw",
    "technology_capacity_weight": (
        "technology_capacity_weight"
    ),
    "hourly_units": "hourly_units",
}

hourly_df = (
    validated_df
    .withColumn(
        "verified_hourly",
        F.when(
            F.col("metadata_valid")
            & F.col("hourly_data_valid"),
            F.col("payload.hourly"),
        ).otherwise(
            F.raise_error(
                F.concat(
                    F.lit("Invalid weather batch: "),
                    F.col("source_file"),
                )
            ).cast(HOURLY_SCHEMA)
        ),
    )
    .select(
        *source_columns,
        *[
            F.col(
                f"metadata.{field}"
            ).alias(alias)
            for field, alias
            in metadata_columns.items()
        ],
        *[
            F.col("verified_hourly")[field].alias(
                field
            )
            for field in HOURLY_FIELDS
        ],
    )
)

# Combine parallel arrays into hourly structures.

zipped_df = hourly_df.withColumn(
    "hourly_observations",
    F.arrays_zip(
        *[
            F.col(field)
            for field in HOURLY_FIELDS
        ]
    ),
)

# Generate one row per hourly observation.

exploded_df = zipped_df.select(
    *source_columns,
    *metadata_columns.values(),
    F.posexplode(
        "hourly_observations"
    ).alias(
        "record_position",
        "observation",
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Prepare Bronze observation records

# COMMAND ----------

staged_df = (
    exploded_df
    .withColumn(
        "source_row_number",
        (
            F.col("record_position") + 1
        ).cast("long"),
    )
    .withColumn(
        "bronze_ingested_at_utc",
        F.current_timestamp(),
    )
    .withColumn(
        "raw_record",
        F.map_from_arrays(
            F.array(
                *[
                    F.lit(field)
                    for field in HOURLY_FIELDS
                ]
            ),
            F.array(
                *[
                    F.col(
                        f"observation.{field}"
                    )
                    for field in HOURLY_FIELDS
                ]
            ),
        ),
    )
    .select(
        "source_file",
        "source_sha256",
        "source_metadata_sha256",
        "source_row_number",
        "cluster_id",
        "technology",
        "representative_project_id",
        "representative_site_name",
        "source_provider",
        "source_url",
        "source_model",
        "requested_latitude",
        "requested_longitude",
        "returned_latitude",
        "returned_longitude",
        "grid_displacement_km",
        "cluster_capacity_mw",
        "technology_capacity_weight",
        "source_start_date",
        "source_end_date",
        "source_ingested_at_utc",
        "bronze_ingested_at_utc",
        "audit_batch_id",
        "audit_run_id",
        "hourly_units",
        "raw_record",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Prepare expected snapshot inventory

# COMMAND ----------

expected_inventory_df = spark.createDataFrame(
    [
        {
            "source_file": row["source_file"],
            "source_sha256": row["source_sha256"],
            "expected_rows": row["expected_rows"],
        }
        for row in batch_inventory
    ],
    schema="""
        source_file STRING,
        source_sha256 STRING,
        expected_rows LONG
    """,
)

snapshot_keys_df = expected_inventory_df.select(
    "source_file",
    "source_sha256",
)

existing_count = (
    spark.table(BRONZE_TABLE)
    .join(
        snapshot_keys_df,
        on=[
            "source_file",
            "source_sha256",
        ],
        how="inner",
    )
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Write using an idempotent Delta MERGE

# COMMAND ----------

staged_df.createOrReplaceTempView(
    "weather_bronze_staging"
)

spark.sql(f"""
    MERGE INTO {BRONZE_TABLE} AS target

    USING weather_bronze_staging AS source

    ON target.source_file = source.source_file

    AND target.source_sha256 = source.source_sha256

    AND target.source_row_number =
        source.source_row_number

    WHEN NOT MATCHED THEN
        INSERT *
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Reconcile persisted weather observations

# COMMAND ----------

bronze_snapshot_df = (
    spark.table(BRONZE_TABLE)
    .join(
        snapshot_keys_df,
        on=[
            "source_file",
            "source_sha256",
        ],
        how="inner",
    )
)

actual_inventory_df = (
    bronze_snapshot_df
    .groupBy(
        "source_file",
        "source_sha256",
    )
    .agg(
        F.count("*").alias(
            "actual_rows"
        ),
        F.countDistinct(
            "source_row_number"
        ).alias("unique_rows"),
        F.min(
            "source_row_number"
        ).alias("first_row"),
        F.max(
            "source_row_number"
        ).alias("last_row"),
        F.min(
            F.size("raw_record")
        ).alias("min_fields"),
        F.max(
            F.size("raw_record")
        ).alias("max_fields"),
    )
)

batch_reconciliation_df = (
    expected_inventory_df
    .join(
        actual_inventory_df,
        on=[
            "source_file",
            "source_sha256",
        ],
        how="left",
    )
    .fillna(
        0,
        subset=[
            "actual_rows",
            "unique_rows",
        ],
    )
    .withColumn(
        "batch_valid",
        F.coalesce(
            (
                F.col("actual_rows")
                == F.col("expected_rows")
            )
            & (
                F.col("unique_rows")
                == F.col("expected_rows")
            )
            & (
                F.col("first_row") == 1
            )
            & (
                F.col("last_row")
                == F.col("expected_rows")
            )
            & (
                F.col("min_fields")
                == len(HOURLY_FIELDS)
            )
            & (
                F.col("max_fields")
                == len(HOURLY_FIELDS)
            ),
            F.lit(False),
        ),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 13. Generate final ingestion metrics

# COMMAND ----------

results = batch_reconciliation_df.collect()

verified_batches = sum(
    row["batch_valid"]
    for row in results
)

persisted_rows = sum(
    row["actual_rows"]
    for row in results
)

unique_rows = sum(
    row["unique_rows"]
    for row in results
)

inserted_rows = (
    persisted_rows - existing_count
)

persisted_clusters = (
    bronze_snapshot_df
    .select("cluster_id")
    .distinct()
    .count()
)

checks = {
    "Expected source batches": (
        len(results) == EXPECTED_BATCHES
    ),
    "All batch reconciliations passed": (
        verified_batches == EXPECTED_BATCHES
    ),
    "Expected source observation count": (
        parsed_rows == EXPECTED_ROWS
    ),
    "Expected persisted observation count": (
        persisted_rows == EXPECTED_ROWS
    ),
    "No duplicate source record identifiers": (
        unique_rows == EXPECTED_ROWS
    ),
    "Expected weather clusters": (
        persisted_clusters == EXPECTED_CLUSTERS
    ),
    "Valid insertion count": (
        0 <= inserted_rows <= EXPECTED_ROWS
    ),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 14. Final Bronze weather ingestion report

# COMMAND ----------

print("=" * 65)
print("GREENGRID BRONZE WEATHER INGESTION")
print("=" * 65)

print(f"Target table: {BRONZE_TABLE}")
print(f"Source batches: {batch_count:,}")
print(f"Verified batches: {verified_batches:,}")
print(f"Weather clusters: {persisted_clusters}")
print(f"Source observations: {parsed_rows:,}")
print(f"Weather variables: {EXPECTED_VARIABLES}")

print(
    f"Weather measurements: "
    f"{persisted_rows * EXPECTED_VARIABLES:,}"
)

print(
    f"Previously ingested observations: "
    f"{existing_count:,}"
)

print(
    f"Newly inserted observations: "
    f"{inserted_rows:,}"
)

print(
    f"Persisted observations: "
    f"{persisted_rows:,}"
)

print("-" * 65)

for name, passed in checks.items():

    status = "PASS" if passed else "FAIL"

    print(f"[{status}] {name}")

print("-" * 65)

print(
    f"Checks passed: "
    f"{sum(checks.values())}/{len(checks)}"
)

if not all(checks.values()):

    raise RuntimeError(
        "Bronze weather ingestion validation failed."
    )

print("BRONZE WEATHER INGESTION PASSED")
print("=" * 65)

# COMMAND ----------

display(
    bronze_snapshot_df
    .select(
        "cluster_id",
        "technology",
        "source_row_number",
        "raw_record",
    )
    .limit(5)
)