# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Bronze - Market Prices
# MAGIC
# MAGIC Ingest verified Elexon Market Index Data into Delta
# MAGIC Lake while preserving source records and lineage.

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
# MAGIC ## 1. Configure market price ingestion

# COMMAND ----------

BRONZE_TABLE = "greengrid.bronze.market_prices"

EXPECTED_BATCHES = 24

EXPECTED_ROWS = 69690

EXPECTED_FIELDS = sorted([
    "dataset",
    "startTime",
    "dataProvider",
    "settlementDate",
    "settlementPeriod",
    "price",
    "volume",
])

dbutils.widgets.text(
    "audit_batch_id",
    "7a1f62862f2d4a75839fd2c84c83d1c8",
)

AUDIT_BATCH_ID = dbutils.widgets.get(
    "audit_batch_id"
).strip()

spark.table(BRONZE_TABLE).schema

print(f"Audit batch: {AUDIT_BATCH_ID}")
print(f"Expected batches: {EXPECTED_BATCHES}")
print(f"Expected records: {EXPECTED_ROWS:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load verified market price batches

# COMMAND ----------

batches_df = load_verified_json_batches(
    spark=spark,
    audit_batch_id=AUDIT_BATCH_ID,
    source="prices",
    expected_batches=EXPECTED_BATCHES,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define source schemas

# COMMAND ----------

METADATA_SCHEMA = """
    source STRING,
    provider STRING,
    dataset STRING,
    source_url STRING,
    request_parameters STRUCT<
        `from`: STRING,
        `to`: STRING
    >,
    settlement_start_date STRING,
    settlement_end_date STRING,
    settlement_timezone STRING,
    storage_timezone STRING,
    ingested_at_utc STRING,
    filename STRING,
    file_size_bytes LONG,
    row_count LONG,
    sha256 STRING,
    schema_validation STRING,
    timestamp_validation STRING,
    numeric_validation STRING,
    empty_response BOOLEAN
"""

PAYLOAD_SCHEMA = "ARRAY<MAP<STRING, STRING>>"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Parse source batches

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
        "records",
        F.from_json(
            "payload_text",
            PAYLOAD_SCHEMA,
            {"mode": "FAILFAST"},
        ),
    )
    .withColumn(
        "parsed_row_count",
        F.size("records"),
    )
    .withColumn(
        "source_settlement_start_date",
        F.to_date(
            "metadata.settlement_start_date"
        ),
    )
    .withColumn(
        "source_settlement_end_date",
        F.to_date(
            "metadata.settlement_end_date"
        ),
    )
    .withColumn(
        "source_batch_from_utc",
        F.to_timestamp(
            "metadata.request_parameters.from"
        ),
    )
    .withColumn(
        "source_batch_to_utc",
        F.to_timestamp(
            "metadata.request_parameters.to"
        ),
    )
    .withColumn(
        "source_ingested_at_utc",
        F.to_timestamp(
            "metadata.ingested_at_utc"
        ),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate metadata and record schemas

# COMMAND ----------

expected_field_array = F.array(
    *[
        F.lit(field)
        for field in EXPECTED_FIELDS
    ]
)

validated_df = (
    parsed_df
    .withColumn(
        "metadata_valid",
        F.coalesce(
            F.col("metadata").isNotNull()
            & F.col("records").isNotNull()
            & (
                F.col("metadata.dataset")
                == "MID"
            )
            & (
                F.col("metadata.provider")
                == "Elexon"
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
                F.col("metadata.row_count") >= 0
            )
            & (
                F.col("metadata.schema_validation")
                == "passed"
            )
            & (
                F.col("metadata.timestamp_validation")
                == "passed"
            )
            & (
                F.col("metadata.numeric_validation")
                == "passed"
            )
            & (
                F.col("metadata.settlement_timezone")
                == "Europe/London"
            )
            & (
                F.col("metadata.storage_timezone")
                == "UTC"
            )
            & (
                F.col("metadata.empty_response")
                == (
                    F.col("parsed_row_count") == 0
                )
            )
            & (
                F.col("source_settlement_start_date")
                <= F.col("source_settlement_end_date")
            )
            & (
                F.col("source_batch_from_utc")
                <= F.col("source_batch_to_utc")
            )
            & F.col(
                "source_ingested_at_utc"
            ).isNotNull(),
            F.lit(False),
        ),
    )
    .withColumn(
        "record_schema_valid",
        F.coalesce(
            F.forall(
                "records",
                lambda record: (
                    F.sort_array(
                        F.map_keys(record)
                    )
                    == expected_field_array
                )
                & (
                    record["dataset"] == "MID"
                ),
            ),
            F.lit(False),
        ),
    )
)

batch_inventory = (
    validated_df
    .select(
        "source_file",
        "source_sha256",
        F.col("metadata.row_count").alias(
            "expected_rows"
        ),
        "parsed_row_count",
        "metadata_valid",
        "record_schema_valid",
    )
    .collect()
)

batch_count = len(batch_inventory)

unique_batches = len({
    row["source_file"]
    for row in batch_inventory
})

if (
    batch_count != EXPECTED_BATCHES
    or unique_batches != EXPECTED_BATCHES
):

    raise RuntimeError(
        "Market price batch inventory mismatch."
    )

invalid_batches = [
    row.asDict()
    for row in batch_inventory
    if (
        not row["metadata_valid"]
        or not row["record_schema_valid"]
    )
]

if invalid_batches:

    for batch in invalid_batches:
        print(batch)

    raise RuntimeError(
        "Market price batch validation failed."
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
):

    raise RuntimeError(
        "Market price source row count mismatch."
    )

print(f"Verified batches: {batch_count}")
print(f"Expected records: {expected_rows:,}")
print(f"Parsed records: {parsed_rows:,}")
print("All batch metadata and record schemas passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Generate individual Bronze observations

# COMMAND ----------

staged_df = (
    validated_df
    .withColumn(
        "verified_records",
        F.when(
            F.col("metadata_valid")
            & F.col("record_schema_valid"),
            F.col("records"),
        ).otherwise(
            F.raise_error(
                F.concat(
                    F.lit(
                        "Invalid price batch: "
                    ),
                    F.col("source_file"),
                )
            ).cast(PAYLOAD_SCHEMA)
        ),
    )
    .select(
        "source_file",
        "source_sha256",
        "source_metadata_sha256",
        F.col("metadata.dataset").alias(
            "source_dataset"
        ),
        F.col("metadata.provider").alias(
            "source_provider"
        ),
        F.col("metadata.source_url").alias(
            "source_url"
        ),
        "source_settlement_start_date",
        "source_settlement_end_date",
        "source_batch_from_utc",
        "source_batch_to_utc",
        "source_ingested_at_utc",
        "audit_batch_id",
        "audit_run_id",
        F.posexplode(
            "verified_records"
        ).alias(
            "record_position",
            "raw_record",
        ),
    )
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
    .select(
        "source_file",
        "source_sha256",
        "source_metadata_sha256",
        "source_row_number",
        "source_dataset",
        "source_provider",
        "source_url",
        "source_settlement_start_date",
        "source_settlement_end_date",
        "source_batch_from_utc",
        "source_batch_to_utc",
        "source_ingested_at_utc",
        "bronze_ingested_at_utc",
        "audit_batch_id",
        "audit_run_id",
        "raw_record",
    )
)

display(staged_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Prepare the expected batch inventory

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
# MAGIC ## 8. Write using an idempotent Delta MERGE

# COMMAND ----------

staged_df.createOrReplaceTempView(
    "prices_bronze_staging"
)

spark.sql(f"""
    MERGE INTO {BRONZE_TABLE} AS target

    USING prices_bronze_staging AS source

    ON target.source_file = source.source_file

    AND target.source_sha256 = source.source_sha256

    AND target.source_row_number =
        source.source_row_number

    WHEN NOT MATCHED THEN
        INSERT *
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Reconcile persisted records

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
                (F.col("expected_rows") == 0)
                | (
                    (F.col("first_row") == 1)
                    & (
                        F.col("last_row")
                        == F.col("expected_rows")
                    )
                    & (
                        F.col("min_fields")
                        == len(EXPECTED_FIELDS)
                    )
                    & (
                        F.col("max_fields")
                        == len(EXPECTED_FIELDS)
                    )
                )
            ),
            F.lit(False),
        ),
    )
)

display(
    batch_reconciliation_df.orderBy(
        "source_file"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Generate ingestion validation metrics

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

checks = {
    "Expected source batches": (
        len(results) == EXPECTED_BATCHES
    ),
    "All batch reconciliations passed": (
        verified_batches == EXPECTED_BATCHES
    ),
    "Expected source record count": (
        parsed_rows == EXPECTED_ROWS
    ),
    "Expected persisted record count": (
        persisted_rows == EXPECTED_ROWS
    ),
    "No duplicate source record identifiers": (
        unique_rows == EXPECTED_ROWS
    ),
    "Valid insertion count": (
        0 <= inserted_rows <= EXPECTED_ROWS
    ),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Final Bronze ingestion report

# COMMAND ----------

print("=" * 65)
print("GREENGRID BRONZE MARKET PRICE INGESTION")
print("=" * 65)

print(f"Target table: {BRONZE_TABLE}")
print(f"Source batches: {batch_count}")
print(f"Verified batches: {verified_batches}")
print(f"Source records: {parsed_rows:,}")
print(f"Source fields: {len(EXPECTED_FIELDS)}")
print(f"Previously ingested records: {existing_count:,}")
print(f"Newly inserted records: {inserted_rows:,}")
print(f"Persisted source records: {persisted_rows:,}")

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
        "Bronze market price ingestion failed."
    )

print("BRONZE MARKET PRICE INGESTION PASSED")
print("=" * 65)