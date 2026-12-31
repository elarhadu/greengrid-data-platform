# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Silver - REPD Projects
# MAGIC
# MAGIC Standardise renewable energy project attributes,
# MAGIC remove exact duplicates and preserve data quality
# MAGIC indicators and source lineage.

# COMMAND ----------

from pathlib import Path
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

BRONZE_TABLE = "greengrid.bronze.repd_projects"

SILVER_TABLE = "greengrid.silver.repd_projects"

SOURCE_FILE = "repd/repd_october_2026.csv"

SOURCE_SHA256 = (
    "48e76c49f33a1090e78108d1ea9bfe689"
    "b35963ea3be1bb4f6516d038a5ff862"
)

EXPECTED_BRONZE_ROWS = 14968

EXPECTED_SILVER_ROWS = 14967

for directory in [Path.cwd(), *Path.cwd().parents]:

    sql_path = (
        directory
        / "sql"
        / "transformations"
        / "01_repd_silver.sql"
    )

    if sql_path.is_file():
        break

else:
    raise RuntimeError(
        "REPD Silver SQL transformation not found."
    )

print(f"Source: {BRONZE_TABLE}")
print(f"Destination: {SILVER_TABLE}")
print(f"SQL transformation: {sql_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Select the verified REPD Bronze snapshot

# COMMAND ----------

bronze_df = (
    spark.table(BRONZE_TABLE)
    .filter(
        (F.col("source_file") == SOURCE_FILE)
        & (
            F.col("source_sha256")
            == SOURCE_SHA256
        )
    )
)

bronze_count = bronze_df.count()

if bronze_count != EXPECTED_BRONZE_ROWS:

    raise RuntimeError(
        f"Unexpected Bronze record count: "
        f"{bronze_count}"
    )

bronze_df.createOrReplaceTempView(
    "repd_bronze_snapshot"
)

print(f"Bronze snapshot: {bronze_count:,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Reject missing or conflicting project identifiers

# COMMAND ----------

conflicts_df = spark.sql(r"""
    WITH project_keys AS (

        SELECT
            NULLIF(
                REGEXP_REPLACE(
                    raw_record['Ref ID'],
                    r'^\s+|\s+$',
                    ''
                ),
                ''
            ) AS project_id,

            SHA2(
                TO_JSON(
                    ARRAY_SORT(
                        MAP_ENTRIES(raw_record)
                    )
                ),
                256
            ) AS record_hash

        FROM repd_bronze_snapshot

    )

    SELECT
        project_id,
        COUNT(*) AS record_count,
        COUNT(DISTINCT record_hash)
            AS distinct_records

    FROM project_keys

    GROUP BY project_id

    HAVING project_id IS NULL
        OR COUNT(DISTINCT record_hash) > 1
""")

conflict_count = conflicts_df.count()

if conflict_count > 0:

    display(conflicts_df)

    raise RuntimeError(
        "Missing or conflicting project identifiers "
        "detected. Manual resolution required."
    )

print("Project identifier conflict validation passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Execute the SQL transformation

# COMMAND ----------

transformation_sql = (
    sql_path.read_text(
        encoding="utf-8"
    )
    .strip()
    .rstrip(";")
)

silver_df = spark.sql(
    transformation_sql
)

silver_df.createOrReplaceTempView(
    "repd_silver_staging"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate the transformed records

# COMMAND ----------

metrics = spark.sql("""
    SELECT
        COUNT(*) AS record_count,

        COUNT(DISTINCT project_id)
            AS unique_projects,

        COUNT_IF(project_id IS NULL)
            AS missing_project_ids,

        COUNT_IF(technology IS NULL)
            AS missing_technologies,

        COUNT_IF(development_status IS NULL)
            AS missing_statuses,

        COUNT_IF(record_updated_date IS NULL)
            AS missing_updated_dates,

        COUNT_IF(capacity_mw < 0)
            AS negative_capacities,

        COUNT_IF(
            capacity_quality_status = 'missing'
        ) AS missing_capacities,

        COUNT_IF(
            capacity_quality_status = 'invalid'
        ) AS invalid_capacities,

        COUNT_IF(
            coordinate_quality_status = 'invalid'
        ) AS invalid_coordinates,

        COUNT_IF(
            operational_date_quality_status = 'invalid'
        ) AS invalid_operational_dates,

        COUNT_IF(
            SIZE(invalid_source_fields) > 0
        ) AS records_with_quality_issues

    FROM repd_silver_staging
""").collect()[0]

silver_count = metrics["record_count"]

duplicates_removed = (
    bronze_count - silver_count
)

checks = {
    "Expected Silver project count": (
        silver_count == EXPECTED_SILVER_ROWS
    ),
    "Unique project identifiers": (
        metrics["unique_projects"]
        == EXPECTED_SILVER_ROWS
    ),
    "Exact duplicate removed": (
        duplicates_removed == 1
    ),
    "No missing project identifiers": (
        metrics["missing_project_ids"] == 0
    ),
    "No missing technologies": (
        metrics["missing_technologies"] == 0
    ),
    "No missing development statuses": (
        metrics["missing_statuses"] == 0
    ),
    "Valid source update dates": (
        metrics["missing_updated_dates"] == 0
    ),
    "No negative capacities": (
        metrics["negative_capacities"] == 0
    ),
    "No invalid capacity conversions": (
        metrics["invalid_capacities"] == 0
    ),
}

for name, passed in checks.items():

    status = "PASS" if passed else "FAIL"

    print(f"[{status}] {name}")

if not all(checks.values()):

    raise RuntimeError(
        "REPD Silver validation failed. "
        "The Silver table has not been replaced."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Persist the validated Silver snapshot

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_TABLE}

    USING DELTA

    COMMENT 'Standardised and deduplicated REPD project snapshot'

    AS

    SELECT *
    FROM repd_silver_staging
""")

print(f"Silver snapshot written: {SILVER_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Validate persisted Silver data

# COMMAND ----------

persisted_metrics = spark.sql(f"""
    SELECT
        COUNT(*) AS record_count,

        COUNT(DISTINCT project_id)
            AS unique_projects

    FROM {SILVER_TABLE}
""").collect()[0]

persisted_count = persisted_metrics["record_count"]

checks["Persisted Silver project count"] = (
    persisted_count == EXPECTED_SILVER_ROWS
)

checks["Persisted project uniqueness"] = (
    persisted_metrics["unique_projects"]
    == EXPECTED_SILVER_ROWS
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Report non-blocking data quality issues

# COMMAND ----------

quality_issues_df = spark.sql(f"""
    SELECT
        field_name,
        COUNT(*) AS affected_records

    FROM {SILVER_TABLE}

    LATERAL VIEW EXPLODE(
        invalid_source_fields
    ) issues AS field_name

    GROUP BY field_name

    ORDER BY affected_records DESC
""")

display(quality_issues_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Final Silver report

# COMMAND ----------

print("=" * 65)
print("GREENGRID SILVER REPD TRANSFORMATION")
print("=" * 65)

print(f"Bronze records: {bronze_count:,}")

print(
    f"Exact duplicates removed: "
    f"{duplicates_removed:,}"
)

print(f"Silver records: {persisted_count:,}")

print(
    f"Unique projects: "
    f"{persisted_metrics['unique_projects']:,}"
)

print(
    f"Missing capacities: "
    f"{metrics['missing_capacities']:,}"
)

print(
    f"Invalid coordinate records: "
    f"{metrics['invalid_coordinates']:,}"
)

print(
    f"Invalid operational dates: "
    f"{metrics['invalid_operational_dates']:,}"
)

print(
    f"Records with quality issues: "
    f"{metrics['records_with_quality_issues']:,}"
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
        "Persisted REPD Silver validation failed."
    )

print("SILVER REPD TRANSFORMATION PASSED")
print("=" * 65)

# COMMAND ----------

display(
    spark.table(SILVER_TABLE)
    .select(
        "project_id",
        "site_name",
        "technology",
        "capacity_mw",
        "development_status_short",
        "country",
        "operational_date",
        "capacity_quality_status",
    )
    .limit(10)
)