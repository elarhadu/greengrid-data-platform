# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Reconciliation Audit
# MAGIC
# MAGIC Execute production reconciliation and persist
# MAGIC run-level and file-level verification results
# MAGIC in Delta Lake monitoring tables.

# COMMAND ----------

import sys

from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import functions as F

for directory in [Path.cwd(), *Path.cwd().parents]:

    source_directory = directory / "src"

    if (
        source_directory
        / "greengrid"
        / "storage"
        / "reconciliation.py"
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

from greengrid.storage.reconciliation import (
    PRODUCTION_VOLUME,
    reconcile_volume,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure the production reconciliation batch

# COMMAND ----------

RUNS_TABLE = (
    "greengrid.monitoring.reconciliation_runs"
)

FILES_TABLE = (
    "greengrid.monitoring.reconciliation_files"
)

BATCH_ID = uuid4().hex

MANIFESTS = {
    "repd": "manifest_20261231T002121962554Z.json",
    "weather_reference": (
        "manifest_20261231T005150094407Z.json"
    ),
    "prices": "manifest_20261231T005208001285Z.json",
    "elexon": "manifest_20261231T005254927127Z.json",
    "weather": "manifest_20261231T005548663641Z.json",
}

EXPECTED_TOTAL_FILES = 2971

EXPECTED_TOTAL_BYTES = 106077953

print(f"Reconciliation batch: {BATCH_ID}")
print(f"Manifests: {len(MANIFESTS)}")
print(f"Production volume: {PRODUCTION_VOLUME}")

# Confirm that the required audit tables exist.

spark.table(RUNS_TABLE).schema
spark.table(FILES_TABLE).schema

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Define the run-level audit schema

# COMMAND ----------

RUN_SCHEMA = """
    batch_id STRING,
    run_id STRING,
    manifest_filename STRING,
    source STRING,
    volume_path STRING,
    started_at_utc STRING,
    completed_at_utc STRING,
    expected_files LONG,
    actual_files LONG,
    verified_files LONG,
    failed_files LONG,
    expected_bytes LONG,
    actual_bytes LONG,
    verification_pct DOUBLE,
    status STRING,
    error_message STRING
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Persist reconciliation audit records

# COMMAND ----------

def audit_manifest(
    source: str,
    manifest_filename: str,
) -> dict[str, Any]:

    run_id = uuid4().hex

    started_at = datetime.now(
        timezone.utc
    ).isoformat()

    summary: dict[str, Any] = {}

    status = "error"

    error_message: str | None = None

    print(
        f"\nReconciling {source}: "
        f"{manifest_filename}"
    )

    try:

        result = reconcile_volume(
            spark=spark,
            dbutils=dbutils,
            volume_path=PRODUCTION_VOLUME,
            manifest_filename=manifest_filename,
        )

        summary = result.summary

        # Confirm that this manifest belongs
        # to the configured source.

        observed_sources = {
            row["source"]
            for row in (
                result.reconciliation_df
                .select("source")
                .distinct()
                .collect()
            )
        }

        if observed_sources != {source}:

            raise ValueError(
                f"Unexpected sources: {observed_sources}"
            )

        # Write file-level audit results.

        file_audit_df = (
            result.reconciliation_df
            .withColumn(
                "batch_id",
                F.lit(BATCH_ID),
            )
            .withColumn(
                "run_id",
                F.lit(run_id),
            )
            .withColumn(
                "verified_at_utc",
                F.to_timestamp("verified_at_utc"),
            )
            .select(
                "batch_id",
                "run_id",
                "manifest_filename",
                "source",
                "relative_path",
                "expected_size_bytes",
                "actual_size_bytes",
                "expected_sha256",
                "actual_sha256",
                "transfer_status",
                "verification_status",
                "verified_at_utc",
            )
        )

        (
            file_audit_df.write
            .mode("append")
            .saveAsTable(FILES_TABLE)
        )

        status = (
            "passed"
            if result.passed
            else "failed"
        )

        if not result.passed:

            error_message = (
                "One or more file integrity checks failed."
            )

    except Exception as exc:

        status = "error"

        error_message = (
            f"{type(exc).__name__}: {exc}"
        )[:4000]

        print(
            f"Reconciliation error: {error_message}"
        )

    completed_at = datetime.now(
        timezone.utc
    ).isoformat()

    run_record = {
        "batch_id": BATCH_ID,
        "run_id": run_id,
        "manifest_filename": manifest_filename,
        "source": source,
        "volume_path": PRODUCTION_VOLUME,
        "started_at_utc": started_at,
        "completed_at_utc": completed_at,
        "expected_files": summary.get(
            "expected_files"
        ),
        "actual_files": summary.get(
            "actual_files"
        ),
        "verified_files": summary.get(
            "verified_files"
        ),
        "failed_files": summary.get(
            "failed_files"
        ),
        "expected_bytes": summary.get(
            "expected_bytes"
        ),
        "actual_bytes": summary.get(
            "actual_bytes"
        ),
        "verification_pct": summary.get(
            "verification_pct"
        ),
        "status": status,
        "error_message": error_message,
    }

    run_audit_df = (
        spark.createDataFrame(
            [run_record],
            schema=RUN_SCHEMA,
        )
        .withColumn(
            "started_at_utc",
            F.to_timestamp("started_at_utc"),
        )
        .withColumn(
            "completed_at_utc",
            F.to_timestamp("completed_at_utc"),
        )
    )

    (
        run_audit_df.write
        .mode("append")
        .saveAsTable(RUNS_TABLE)
    )

    print(
        f"{source}: {status.upper()} | "
        f"verified={summary.get('verified_files')} | "
        f"failed={summary.get('failed_files')}"
    )

    return run_record

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Execute all production manifest verifications

# COMMAND ----------

run_records = []

for source, manifest_filename in MANIFESTS.items():

    record = audit_manifest(
        source,
        manifest_filename,
    )

    run_records.append(record)

print(
    f"\nCompleted {len(run_records)} "
    "reconciliation attempts."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Read the persisted monitoring records

# COMMAND ----------

batch_runs_df = (
    spark.table(RUNS_TABLE)
    .filter(
        F.col("batch_id") == BATCH_ID
    )
)

batch_files_df = (
    spark.table(FILES_TABLE)
    .filter(
        F.col("batch_id") == BATCH_ID
    )
)

display(
    batch_runs_df.orderBy("source")
)

# COMMAND ----------

source_summary_df = (
    batch_files_df
    .groupBy("source")
    .agg(
        F.count("*").alias("file_count"),
        F.sum(
            F.when(
                F.col("verification_status")
                == "verified",
                1,
            ).otherwise(0)
        ).alias("verified_files"),
        F.sum(
            F.when(
                F.col("verification_status")
                != "verified",
                1,
            ).otherwise(0)
        ).alias("failed_files"),
        F.sum(
            "actual_size_bytes"
        ).alias("total_bytes"),
    )
    .orderBy("source")
)

display(source_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate the persisted audit records

# COMMAND ----------

persisted_runs = batch_runs_df.collect()

audit_run_count = len(persisted_runs)

passed_run_count = sum(
    row["status"] == "passed"
    for row in persisted_runs
)

file_metrics = (
    batch_files_df
    .agg(
        F.count("*").alias("file_count"),
        F.countDistinct(
            "relative_path"
        ).alias("unique_files"),
        F.sum(
            F.when(
                F.col("verification_status")
                == "verified",
                1,
            ).otherwise(0)
        ).alias("verified_files"),
        F.sum(
            "actual_size_bytes"
        ).alias("total_bytes"),
    )
    .collect()[0]
)

audit_file_count = file_metrics["file_count"]

audit_unique_files = file_metrics["unique_files"]

audit_verified_files = (
    file_metrics["verified_files"] or 0
)

audit_total_bytes = (
    file_metrics["total_bytes"] or 0
)

checks = {
    "Expected manifest audit records": (
        audit_run_count == len(MANIFESTS)
    ),
    "All manifest reconciliations passed": (
        passed_run_count == len(MANIFESTS)
    ),
    "Expected file audit count": (
        audit_file_count == EXPECTED_TOTAL_FILES
    ),
    "No duplicate file audit paths": (
        audit_unique_files == audit_file_count
    ),
    "All production files verified": (
        audit_verified_files == EXPECTED_TOTAL_FILES
    ),
    "Expected production byte total": (
        audit_total_bytes == EXPECTED_TOTAL_BYTES
    ),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Final production data quality gate

# COMMAND ----------

print("=" * 65)
print("GREENGRID PRODUCTION RECONCILIATION AUDIT")
print("=" * 65)

print(f"Batch ID: {BATCH_ID}")
print(f"Manifest audit records: {audit_run_count}")
print(f"Successful manifests: {passed_run_count}")
print(f"File audit records: {audit_file_count:,}")
print(f"Unique files: {audit_unique_files:,}")
print(f"Verified files: {audit_verified_files:,}")
print(f"Verified bytes: {audit_total_bytes:,}")

print("-" * 65)

for name, passed in checks.items():

    status_label = (
        "PASS" if passed else "FAIL"
    )

    print(f"[{status_label}] {name}")

passed_checks = sum(checks.values())

print("-" * 65)

print(
    f"Checks passed: "
    f"{passed_checks}/{len(checks)}"
)

if not all(checks.values()):

    raise RuntimeError(
        "Production reconciliation audit failed. "
        "Bronze ingestion must not proceed."
    )

print("PRODUCTION RECONCILIATION AUDIT PASSED")
print("Production data is eligible for Bronze ingestion.")

print("=" * 65)