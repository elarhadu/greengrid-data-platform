# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Bronze - REPD Ingestion
# MAGIC
# MAGIC Convert verified REPD source records into
# MAGIC a managed Delta table while preserving raw
# MAGIC source values and ingestion lineage.

# COMMAND ----------

import csv
import io
import json
import hashlib

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure Bronze ingestion

# COMMAND ----------

VOLUME_PATH = (
    "/Volumes/greengrid/raw/source_files"
)

BRONZE_TABLE = "greengrid.bronze.repd_projects"

RUNS_TABLE = (
    "greengrid.monitoring.reconciliation_runs"
)

FILES_TABLE = (
    "greengrid.monitoring.reconciliation_files"
)

SOURCE_FILE = "repd/repd_october_2026.csv"

METADATA_FILE = (
    "repd/repd_october_2026.metadata.json"
)

EXPECTED_ROWS = 14968

EXPECTED_COLUMNS = 53

dbutils.widgets.text(
    "audit_batch_id",
    "7a1f62862f2d4a75839fd2c84c83d1c8",
)

AUDIT_BATCH_ID = dbutils.widgets.get(
    "audit_batch_id"
).strip()

print(f"Audit batch: {AUDIT_BATCH_ID}")
print(f"Source: {SOURCE_FILE}")
print(f"Bronze destination: {BRONZE_TABLE}")

# Confirm that the Bronze table exists.

spark.table(BRONZE_TABLE).schema

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Enforce the reconciliation quality gate

# COMMAND ----------

audit_runs = (
    spark.table(RUNS_TABLE)
    .filter(
        F.col("batch_id") == AUDIT_BATCH_ID
    )
    .collect()
)

expected_sources = {
    "repd",
    "elexon",
    "prices",
    "weather",
    "weather_reference",
}

if (
    len(audit_runs) != 5
    or {
        row["source"]
        for row in audit_runs
    } != expected_sources
    or any(
        row["status"] != "passed"
        for row in audit_runs
    )
    or sum(
        row["verified_files"] or 0
        for row in audit_runs
    ) != 2971
):
    raise RuntimeError(
        "Production reconciliation gate failed."
    )

repd_run = next(
    row
    for row in audit_runs
    if row["source"] == "repd"
)

AUDIT_RUN_ID = repd_run["run_id"]

audit_files = (
    spark.table(FILES_TABLE)
    .filter(
        (F.col("batch_id") == AUDIT_BATCH_ID)
        & (F.col("run_id") == AUDIT_RUN_ID)
    )
    .collect()
)

verified_inventory = {
    row["relative_path"]: row.asDict()
    for row in audit_files
}

if (
    len(audit_files) != 2
    or set(verified_inventory) != {
        SOURCE_FILE,
        METADATA_FILE,
    }
    or any(
        row["verification_status"] != "verified"
        for row in audit_files
    )
):
    raise RuntimeError(
        "REPD file reconciliation gate failed."
    )

print("Production reconciliation gate passed.")
print("REPD file verification gate passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read and revalidate the audited files

# COMMAND ----------

def read_verified_file(
    relative_path: str,
) -> bytes:

    expected = verified_inventory[
        relative_path
    ]

    rows = (
        spark.read
        .format("binaryFile")
        .load(
            f"{VOLUME_PATH}/{relative_path}"
        )
        .select("content")
        .collect()
    )

    if len(rows) != 1:

        raise ValueError(
            f"Unexpected file count: {relative_path}"
        )

    content = bytes(rows[0]["content"])

    actual_sha256 = hashlib.sha256(
        content
    ).hexdigest()

    if (
        len(content)
        != expected["expected_size_bytes"]
        or len(content)
        != expected["actual_size_bytes"]
        or actual_sha256
        != expected["expected_sha256"]
        or actual_sha256
        != expected["actual_sha256"]
    ):

        raise ValueError(
            f"File integrity changed: {relative_path}"
        )

    print(
        f"File independently revalidated: "
        f"{relative_path}"
    )

    return content


source_bytes = read_verified_file(
    SOURCE_FILE
)

metadata_bytes = read_verified_file(
    METADATA_FILE
)

SOURCE_SHA256 = hashlib.sha256(
    source_bytes
).hexdigest()

METADATA_SHA256 = hashlib.sha256(
    metadata_bytes
).hexdigest()

metadata = json.loads(
    metadata_bytes
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate source ingestion metadata

# COMMAND ----------

metadata_checks = {
    "Source filename": (
        metadata["filename"]
        == SOURCE_FILE.split("/")[-1]
    ),
    "Source checksum": (
        metadata["sha256"] == SOURCE_SHA256
    ),
    "Source file size": (
        metadata["file_size_bytes"]
        == len(source_bytes)
    ),
    "Expected source rows": (
        metadata["row_count"] == EXPECTED_ROWS
    ),
    "Expected source columns": (
        metadata["column_count"]
        == EXPECTED_COLUMNS
    ),
    "Expected encoding": (
        metadata["encoding"].lower()
        == "cp1252"
    ),
    "Original schema validation": (
        metadata["schema_validation"]
        == "passed"
    ),
}

for name, passed in metadata_checks.items():

    status = "PASS" if passed else "FAIL"

    print(f"[{status}] {name}")

if not all(metadata_checks.values()):

    raise RuntimeError(
        "REPD ingestion metadata validation failed."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Parse and preserve the original CSV records

# COMMAND ----------

decoded_csv = source_bytes.decode(
    metadata["encoding"],
    errors="strict",
)

reader = csv.reader(
    io.StringIO(
        decoded_csv,
        newline="",
    ),
    strict=True,
)

headers = next(reader, None)

if not headers:

    raise ValueError(
        "REPD CSV header is missing."
    )

if len(headers) != EXPECTED_COLUMNS:

    raise ValueError(
        "Unexpected REPD column count."
    )

if (
    len(headers) != len(set(headers))
    or any(not header.strip() for header in headers)
):

    raise ValueError(
        "REPD contains duplicate or empty column names."
    )

records: list[tuple[int, dict[str, str]]] = []

for values in reader:

    # Ignore completely empty CSV lines.

    if not values:
        continue

    if len(values) != len(headers):

        raise ValueError(
            f"Malformed CSV record near physical "
            f"line {reader.line_num}."
        )

    row_number = len(records) + 1

    raw_record = dict(
        zip(headers, values)
    )

    records.append(
        (row_number, raw_record)
    )

if len(records) != EXPECTED_ROWS:

    raise ValueError(
        f"REPD row count mismatch: "
        f"expected {EXPECTED_ROWS}, "
        f"received {len(records)}."
    )

print(f"Source records: {len(records):,}")
print(f"Source columns: {len(headers)}")

print("\nOriginal source headers:")

for header in headers:

    print(f" - {header}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Create the Bronze staging DataFrame

# COMMAND ----------

raw_df = spark.createDataFrame(
    records,
    schema="""
        source_row_number LONG,
        raw_record MAP<STRING, STRING>
    """,
)

staged_df = (
    raw_df
    .withColumn(
        "source_file",
        F.lit(SOURCE_FILE),
    )
    .withColumn(
        "source_sha256",
        F.lit(SOURCE_SHA256),
    )
    .withColumn(
        "source_metadata_sha256",
        F.lit(METADATA_SHA256),
    )
    .withColumn(
        "source_publication",
        F.lit(metadata["publication"]),
    )
    .withColumn(
        "source_provider",
        F.lit(metadata["provider"]),
    )
    .withColumn(
        "source_url",
        F.lit(metadata["source_url"]),
    )
    .withColumn(
        "source_ingested_at_utc",
        F.to_timestamp(
            F.lit(metadata["ingested_at_utc"])
        ),
    )
    .withColumn(
        "bronze_ingested_at_utc",
        F.current_timestamp(),
    )
    .withColumn(
        "audit_batch_id",
        F.lit(AUDIT_BATCH_ID),
    )
    .withColumn(
        "audit_run_id",
        F.lit(AUDIT_RUN_ID),
    )
    .select(
        "source_file",
        "source_sha256",
        "source_metadata_sha256",
        "source_row_number",
        "source_publication",
        "source_provider",
        "source_url",
        "source_ingested_at_utc",
        "bronze_ingested_at_utc",
        "audit_batch_id",
        "audit_run_id",
        "raw_record",
    )
)

display(
    staged_df.limit(3)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Write to Delta using an idempotent merge

# COMMAND ----------

snapshot_filter = (
    (F.col("source_file") == SOURCE_FILE)
    & (F.col("source_sha256") == SOURCE_SHA256)
)

existing_count = (
    spark.table(BRONZE_TABLE)
    .filter(snapshot_filter)
    .count()
)

staged_df.createOrReplaceTempView(
    "repd_bronze_staging"
)

spark.sql(f"""
    MERGE INTO {BRONZE_TABLE} AS target

    USING repd_bronze_staging AS source

    ON target.source_file = source.source_file

    AND target.source_sha256 = source.source_sha256

    AND target.source_row_number =
        source.source_row_number

    WHEN NOT MATCHED THEN
        INSERT *
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validate the persisted Bronze records

# COMMAND ----------

bronze_snapshot_df = (
    spark.table(BRONZE_TABLE)
    .filter(snapshot_filter)
)

metrics = (
    bronze_snapshot_df
    .agg(
        F.count("*").alias("record_count"),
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
        F.sum(
            F.when(
                F.col("source_ingested_at_utc").isNull(),
                1,
            ).otherwise(0)
        ).alias("invalid_source_timestamps"),
    )
    .collect()[0]
)

final_count = metrics["record_count"]

inserted_count = final_count - existing_count

checks = {
    "Expected source row count": (
        final_count == EXPECTED_ROWS
    ),
    "Unique source row numbers": (
        metrics["unique_rows"] == EXPECTED_ROWS
    ),
    "First source row number": (
        metrics["first_row"] == 1
    ),
    "Last source row number": (
        metrics["last_row"] == EXPECTED_ROWS
    ),
    "Original source fields preserved": (
        metrics["min_fields"] == EXPECTED_COLUMNS
        and metrics["max_fields"] == EXPECTED_COLUMNS
    ),
    "Valid source ingestion timestamps": (
        metrics["invalid_source_timestamps"] == 0
    ),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Final Bronze ingestion report

# COMMAND ----------

print("=" * 65)
print("GREENGRID BRONZE REPD INGESTION")
print("=" * 65)

print(f"Target table: {BRONZE_TABLE}")
print(f"Source records: {len(records):,}")
print(f"Source fields: {len(headers)}")
print(f"Previously ingested records: {existing_count:,}")
print(f"Newly inserted records: {inserted_count:,}")
print(f"Persisted snapshot records: {final_count:,}")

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
        "Bronze REPD ingestion validation failed."
    )

print("BRONZE REPD INGESTION PASSED")
print("=" * 65)