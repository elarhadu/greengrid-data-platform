# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Bronze - Weather Reference Data
# MAGIC
# MAGIC Ingest verified weather location, project mapping
# MAGIC and candidate CSV datasets into Delta Lake.

# COMMAND ----------

import csv
import io
import hashlib

from typing import Any
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure reference data ingestion

# COMMAND ----------

VOLUME_PATH = (
    "/Volumes/greengrid/raw/source_files"
)

RUNS_TABLE = (
    "greengrid.monitoring.reconciliation_runs"
)

FILES_TABLE = (
    "greengrid.monitoring.reconciliation_files"
)

REFERENCE_FILES: dict[str, dict[str, Any]] = {
    "weather_reference/weather_locations.csv": {
        "table": "greengrid.bronze.weather_locations",
        "expected_rows": 50,
        "expected_fields": 16,
    },
    "weather_reference/project_cluster_mapping.csv": {
        "table": (
            "greengrid.bronze.project_cluster_mapping"
        ),
        "expected_rows": 2065,
        "expected_fields": 14,
    },
    "weather_reference/weather_candidates.csv": {
        "table": "greengrid.bronze.weather_candidates",
        "expected_rows": None,
        "expected_fields": None,
    },
}

dbutils.widgets.text(
    "audit_batch_id",
    "7a1f62862f2d4a75839fd2c84c83d1c8",
)

AUDIT_BATCH_ID = dbutils.widgets.get(
    "audit_batch_id"
).strip()

# Confirm that the destination tables exist.

for config in REFERENCE_FILES.values():

    spark.table(config["table"]).schema

print(f"Audit batch: {AUDIT_BATCH_ID}")
print(f"Reference datasets: {len(REFERENCE_FILES)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validate the reconciliation audit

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
        or row["volume_path"] != VOLUME_PATH
        or row["failed_files"] != 0
        for row in audit_runs
    )
):

    raise RuntimeError(
        "Production reconciliation gate failed."
    )

reference_run = next(
    row
    for row in audit_runs
    if row["source"] == "weather_reference"
)

AUDIT_RUN_ID = reference_run["run_id"]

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
    len(audit_files) != 3
    or reference_run["verified_files"] != 3
    or set(verified_inventory)
    != set(REFERENCE_FILES)
    or any(
        row["verification_status"] != "verified"
        or row["source"] != "weather_reference"
        for row in audit_files
    )
):

    raise RuntimeError(
        "Weather reference reconciliation gate failed."
    )

print("All reference files approved for Bronze ingestion.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read and validate reference files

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

    content = bytes(
        rows[0]["content"]
    )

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
            f"Reference file integrity changed: "
            f"{relative_path}"
        )

    return content


def parse_reference_csv(
    content: bytes,
) -> tuple[
    list[str],
    list[tuple[int, dict[str, str]]]
]:

    decoded = content.decode(
        "utf-8-sig",
        errors="strict",
    )

    reader = csv.reader(
        io.StringIO(
            decoded,
            newline="",
        ),
        strict=True,
    )

    headers = next(reader, None)

    if (
        not headers
        or len(headers) != len(set(headers))
        or any(
            not header.strip()
            for header in headers
        )
    ):

        raise ValueError(
            "Invalid CSV header."
        )

    records: list[
        tuple[int, dict[str, str]]
    ] = []

    for values in reader:

        if not values:
            continue

        if len(values) != len(headers):

            raise ValueError(
                f"Malformed CSV record near "
                f"line {reader.line_num}"
            )

        records.append(
            (
                len(records) + 1,
                dict(zip(headers, values)),
            )
        )

    if not records:

        raise ValueError(
            "Reference CSV contains no records."
        )

    return headers, records

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Define the reference ingestion process

# COMMAND ----------

def ingest_reference_file(
    relative_path: str,
    config: dict[str, Any],
) -> dict[str, Any]:

    target_table = config["table"]

    content = read_verified_file(
        relative_path
    )

    source_sha256 = hashlib.sha256(
        content
    ).hexdigest()

    headers, records = parse_reference_csv(
        content
    )

    source_count = len(records)

    field_count = len(headers)

    if (
        config["expected_rows"] is not None
        and source_count
        != config["expected_rows"]
    ):

        raise ValueError(
            f"Unexpected source record count: "
            f"{relative_path}"
        )

    if (
        config["expected_fields"] is not None
        and field_count
        != config["expected_fields"]
    ):

        raise ValueError(
            f"Unexpected source field count: "
            f"{relative_path}"
        )

    print("\n" + "-" * 65)
    print(f"Ingesting: {relative_path}")
    print(f"Source records: {source_count:,}")
    print(f"Source fields: {field_count}")

    # Create Bronze staging records.

    staged_df = (
        spark.createDataFrame(
            records,
            schema="""
                source_row_number LONG,
                raw_record MAP<STRING, STRING>
            """,
        )
        .withColumn(
            "source_file",
            F.lit(relative_path),
        )
        .withColumn(
            "source_sha256",
            F.lit(source_sha256),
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
            "source_row_number",
            "bronze_ingested_at_utc",
            "audit_batch_id",
            "audit_run_id",
            "raw_record",
        )
    )

    snapshot_filter = (
        (F.col("source_file") == relative_path)
        & (
            F.col("source_sha256")
            == source_sha256
        )
    )

    existing_count = (
        spark.table(target_table)
        .filter(snapshot_filter)
        .count()
    )

    # Persist using an idempotent MERGE.

    staged_df.createOrReplaceTempView(
        "weather_reference_staging"
    )

    spark.sql(f"""
        MERGE INTO {target_table} AS target

        USING weather_reference_staging AS source

        ON target.source_file = source.source_file

        AND target.source_sha256 = source.source_sha256

        AND target.source_row_number =
            source.source_row_number

        WHEN NOT MATCHED THEN
            INSERT *
    """)

    # Validate the persisted snapshot.

    metrics = (
        spark.table(target_table)
        .filter(snapshot_filter)
        .agg(
            F.count("*").alias(
                "record_count"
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
        .collect()[0]
    )

    persisted_count = metrics["record_count"]

    inserted_count = (
        persisted_count - existing_count
    )

    checks = {
        "Expected record count": (
            persisted_count == source_count
        ),
        "Unique source row numbers": (
            metrics["unique_rows"] == source_count
        ),
        "Complete source row numbering": (
            metrics["first_row"] == 1
            and metrics["last_row"] == source_count
        ),
        "All original fields preserved": (
            metrics["min_fields"] == field_count
            and metrics["max_fields"] == field_count
        ),
        "Valid insertion count": (
            0 <= inserted_count <= source_count
        ),
    }

    for name, passed in checks.items():

        status = "PASS" if passed else "FAIL"

        print(f"[{status}] {name}")

    if not all(checks.values()):

        raise RuntimeError(
            f"Reference ingestion failed: "
            f"{target_table}"
        )

    print(
        f"Previously ingested: "
        f"{existing_count:,}"
    )

    print(
        f"Newly inserted: "
        f"{inserted_count:,}"
    )

    print(
        f"Persisted records: "
        f"{persisted_count:,}"
    )

    return {
        "table_name": target_table,
        "source_records": source_count,
        "source_fields": field_count,
        "existing_records": existing_count,
        "inserted_records": inserted_count,
        "persisted_records": persisted_count,
        "status": "passed",
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Ingest all three reference datasets

# COMMAND ----------

results = []

for relative_path, config in REFERENCE_FILES.items():

    result = ingest_reference_file(
        relative_path,
        config,
    )

    results.append(result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Display the ingestion summary

# COMMAND ----------

results_df = spark.createDataFrame(
    results
)

display(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Final reference ingestion quality gate

# COMMAND ----------

passed_datasets = sum(
    result["status"] == "passed"
    for result in results
)

total_source_records = sum(
    result["source_records"]
    for result in results
)

total_persisted_records = sum(
    result["persisted_records"]
    for result in results
)

total_inserted_records = sum(
    result["inserted_records"]
    for result in results
)

print("=" * 65)
print("GREENGRID BRONZE WEATHER REFERENCE INGESTION")
print("=" * 65)

print(f"Reference datasets: {len(results)}")
print(f"Successful datasets: {passed_datasets}")

print(
    f"Total source records: "
    f"{total_source_records:,}"
)

print(
    f"Total inserted records: "
    f"{total_inserted_records:,}"
)

print(
    f"Total persisted records: "
    f"{total_persisted_records:,}"
)

print("-" * 65)

if (
    passed_datasets != 3
    or total_source_records
    != total_persisted_records
):

    raise RuntimeError(
        "Weather reference ingestion failed."
    )

print("BRONZE WEATHER REFERENCE INGESTION PASSED")
print("=" * 65)