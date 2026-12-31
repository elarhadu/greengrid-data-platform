# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportMissingImports=false

# COMMAND ----------

# MAGIC %md
# MAGIC # GreenGrid Raw Volume Reconciliation
# MAGIC
# MAGIC Independently verify files uploaded to Unity Catalog
# MAGIC against their expected file sizes and SHA-256 checksums.
# MAGIC
# MAGIC This notebook acts as a data quality gate before
# MAGIC Bronze ingestion.

# COMMAND ----------

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# Configuration

VOLUME_PATH = "/Volumes/greengrid/raw/source_files"

ALLOWED_SOURCES = {
    "repd",
    "elexon",
    "weather",
    "prices",
    "weather_reference",
}

dbutils.widgets.text(
    "manifest_filename",
    "manifest_20261231T002121962554Z.json",
)

MANIFEST_FILENAME = dbutils.widgets.get(
    "manifest_filename"
).strip()

if (
    not MANIFEST_FILENAME.startswith("manifest_")
    or not MANIFEST_FILENAME.endswith(".json")
    or "/" in MANIFEST_FILENAME
    or "\\" in MANIFEST_FILENAME
):
    raise ValueError("Invalid manifest filename")

MANIFEST_PATH = (
    f"{VOLUME_PATH}/_manifests/{MANIFEST_FILENAME}"
)

VERIFICATION_TIMESTAMP = datetime.now(
    timezone.utc
).isoformat()

print(f"Volume: {VOLUME_PATH}")
print(f"Manifest: {MANIFEST_PATH}")
print(f"Verification time: {VERIFICATION_TIMESTAMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Define the expected manifest schema

# COMMAND ----------

file_schema = T.StructType([
    T.StructField(
        "source",
        T.StringType(),
        True,
    ),
    T.StructField(
        "relative_path",
        T.StringType(),
        True,
    ),
    T.StructField(
        "size_bytes",
        T.LongType(),
        True,
    ),
    T.StructField(
        "sha256",
        T.StringType(),
        True,
    ),
    T.StructField(
        "status",
        T.StringType(),
        True,
    ),
])

manifest_schema = T.StructType([
    T.StructField(
        "created_at_utc",
        T.StringType(),
        True,
    ),
    T.StructField(
        "destination_volume",
        T.StringType(),
        True,
    ),
    T.StructField(
        "file_count",
        T.LongType(),
        True,
    ),
    T.StructField(
        "total_bytes",
        T.LongType(),
        True,
    ),
    T.StructField(
        "files",
        T.ArrayType(file_schema),
        True,
    ),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load and validate the manifest

# COMMAND ----------

manifest_df = (
    spark.read
    .schema(manifest_schema)
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .json(MANIFEST_PATH)
)

manifest_rows = manifest_df.collect()

if len(manifest_rows) != 1:
    raise ValueError(
        "Manifest must contain exactly one record"
    )

manifest = manifest_rows[0]

if manifest.destination_volume != VOLUME_PATH:
    raise ValueError(
        "Manifest destination volume mismatch"
    )

if not manifest.created_at_utc:
    raise ValueError(
        "Manifest creation timestamp is missing"
    )

manifest_timestamp = datetime.fromisoformat(
    manifest.created_at_utc.replace("Z", "+00:00")
)

utc_offset = manifest_timestamp.utcoffset()

if (
    utc_offset is None
    or utc_offset.total_seconds() != 0
):
    raise ValueError(
        "Manifest creation timestamp must be UTC"
    )

if (
    manifest.file_count is None
    or manifest.file_count <= 0
):
    raise ValueError(
        "Manifest file count must be positive"
    )

if (
    manifest.total_bytes is None
    or manifest.total_bytes < 0
):
    raise ValueError(
        "Invalid manifest total bytes"
    )

if not manifest.files:
    raise ValueError(
        "Manifest file inventory is empty"
    )

if len(manifest.files) != manifest.file_count:
    raise ValueError(
        "Manifest declared file count mismatch"
    )

print("Manifest header validation passed")

# COMMAND ----------

expected_df = (
    manifest_df
    .select(
        F.explode("files").alias("file")
    )
    .select("file.*")
    .withColumnRenamed(
        "size_bytes",
        "expected_size_bytes",
    )
    .withColumnRenamed(
        "sha256",
        "expected_sha256",
    )
    .withColumnRenamed(
        "status",
        "transfer_status",
    )
)

display(expected_df)

# COMMAND ----------

# Validate individual manifest records.

invalid_entries_df = expected_df.filter(
    F.col("source").isNull()
    | ~F.col("source").isin(
        *sorted(ALLOWED_SOURCES)
    )
    | F.col("relative_path").isNull()
    | ~F.col("relative_path").rlike(
        r"^[A-Za-z0-9_]+/[^/\\]+$"
    )
    | (
        F.split(
            F.col("relative_path"), "/"
        ).getItem(0)
        != F.col("source")
    )
    | F.split(
        F.col("relative_path"), "/"
    ).getItem(1).isin(".", "..")
    | F.col("expected_size_bytes").isNull()
    | (F.col("expected_size_bytes") < 0)
    | F.col("expected_sha256").isNull()
    | ~F.col("expected_sha256").rlike(
        r"^[a-f0-9]{64}$"
    )
    | F.col("transfer_status").isNull()
    | ~F.col("transfer_status").isin(
        "uploaded_unverified",
        "transfer_uncertain",
    )
)

if invalid_entries_df.count() > 0:
    display(invalid_entries_df)

    raise ValueError(
        "Manifest contains invalid file records"
    )

print("Manifest record validation passed")

# COMMAND ----------

# Check duplicate destination paths.

duplicate_manifest_df = (
    expected_df
    .groupBy("relative_path")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_manifest_df.count() > 0:
    display(duplicate_manifest_df)

    raise ValueError(
        "Duplicate manifest destination paths"
    )

expected_totals = (
    expected_df
    .agg(
        F.count("*").alias("file_count"),
        F.sum("expected_size_bytes").alias(
            "total_bytes"
        ),
    )
    .first()
)

if expected_totals.file_count != manifest.file_count:
    raise ValueError(
        "Expected inventory file count mismatch"
    )

if expected_totals.total_bytes != manifest.total_bytes:
    raise ValueError(
        "Expected inventory total bytes mismatch"
    )

print("Manifest inventory validation passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Discover actual remote files
# MAGIC
# MAGIC Only inspect source directories represented in
# MAGIC the selected manifest. Audit manifests themselves
# MAGIC are excluded from the source inventory.

# COMMAND ----------

sources = sorted(
    row.source
    for row in expected_df
    .select("source")
    .distinct()
    .collect()
)

print(f"Sources to reconcile: {sources}")

remote_file_paths = []

def discover_remote_files(directory):
    """Recursively discover files in a volume directory."""

    discovered = []

    for item in dbutils.fs.ls(directory):
        if item.isDir():
            discovered.extend(
                discover_remote_files(item.path)
            )
        else:
            discovered.append(item.path)

    return discovered


volume_entries = dbutils.fs.ls(VOLUME_PATH)

existing_directories = {
    entry.name.rstrip("/")
    for entry in volume_entries
    if entry.isDir()
}

for source in sources:
    if source not in existing_directories:
        print(
            f"Missing source directory: {source}"
        )
        continue

    source_path = f"{VOLUME_PATH}/{source}/"

    discovered = discover_remote_files(
        source_path
    )

    remote_file_paths.extend(discovered)

    print(
        f"{source}: {len(discovered)} remote files"
    )

if len(remote_file_paths) != len(set(remote_file_paths)):
    raise ValueError(
        "Duplicate remote file paths discovered"
    )

print(
    f"Total remote files: {len(remote_file_paths)}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Calculate actual file sizes and checksums

# COMMAND ----------

actual_schema = T.StructType([
    T.StructField(
        "relative_path",
        T.StringType(),
        True,
    ),
    T.StructField(
        "actual_size_bytes",
        T.LongType(),
        True,
    ),
    T.StructField(
        "actual_sha256",
        T.StringType(),
        True,
    ),
])

if remote_file_paths:

    binary_df = (
        spark.read
        .format("binaryFile")
        .load(remote_file_paths)
    )

    actual_df = (
        binary_df
        .select(
            F.regexp_replace(
                F.col("path"),
                r"^(dbfs:)?/Volumes/greengrid/raw/source_files/",
                "",
            ).alias("relative_path"),
            F.col("length").alias(
                "actual_size_bytes"
            ),
            F.sha2(
                F.col("content"),
                256,
            ).alias("actual_sha256"),
        )
    )

else:
    actual_df = spark.createDataFrame(
        [],
        actual_schema,
    )

# Materialise the small checksum inventory so that
# repeated validation queries do not reread binary files.

actual_records = actual_df.collect()

actual_df = spark.createDataFrame(
    actual_records,
    actual_schema,
)

actual_count = len(actual_records)

if actual_count != len(remote_file_paths):
    raise ValueError(
        "Binary reader inventory count mismatch"
    )

duplicate_actual_df = (
    actual_df
    .groupBy("relative_path")
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_actual_df.count() > 0:
    display(duplicate_actual_df)

    raise ValueError(
        "Duplicate actual file paths"
    )

display(actual_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Reconcile expected and actual inventories

# COMMAND ----------

reconciliation_df = (
    expected_df
    .join(
        actual_df,
        on="relative_path",
        how="full_outer",
    )
    .withColumn(
        "source",
        F.coalesce(
            F.col("source"),
            F.split(
                F.col("relative_path"),
                "/",
            ).getItem(0),
        ),
    )
    .withColumn(
        "verification_status",
        F.when(
            F.col("expected_sha256").isNull(),
            F.lit("unexpected_remote_file"),
        )
        .when(
            F.col("actual_size_bytes").isNull(),
            F.lit("missing_remote_file"),
        )
        .when(
            F.col("expected_size_bytes")
            != F.col("actual_size_bytes"),
            F.lit("size_mismatch"),
        )
        .when(
            F.col("actual_sha256").isNull()
            | (
                F.col("expected_sha256")
                != F.col("actual_sha256")
            ),
            F.lit("checksum_mismatch"),
        )
        .otherwise(
            F.lit("verified")
        ),
    )
    .withColumn(
        "verified_at_utc",
        F.lit(VERIFICATION_TIMESTAMP),
    )
    .withColumn(
        "manifest_filename",
        F.lit(MANIFEST_FILENAME),
    )
)

display(
    reconciliation_df.orderBy(
        "source",
        "relative_path",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Source-level reconciliation summary

# COMMAND ----------

source_summary_df = (
    reconciliation_df
    .groupBy("source")
    .agg(
        F.count("expected_sha256").alias(
            "expected_files"
        ),
        F.count("actual_sha256").alias(
            "actual_files"
        ),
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
            "expected_size_bytes"
        ).alias("expected_bytes"),
        F.sum(
            "actual_size_bytes"
        ).alias("actual_bytes"),
    )
    .withColumn(
        "verification_pct",
        F.when(
            F.col("expected_files") > 0,
            F.round(
                F.col("verified_files")
                / F.col("expected_files")
                * 100,
                4,
            ),
        ),
    )
    .orderBy("source")
)

display(source_summary_df)

# COMMAND ----------

status_summary_df = (
    reconciliation_df
    .groupBy("verification_status")
    .count()
    .orderBy("verification_status")
)

display(status_summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Final data quality gate

# COMMAND ----------

failed_df = reconciliation_df.filter(
    F.col("verification_status") != "verified"
)

failed_count = failed_df.count()

verified_count = (
    reconciliation_df
    .filter(
        F.col("verification_status") == "verified"
    )
    .count()
)

actual_total_bytes = sum(
    row.actual_size_bytes
    for row in actual_records
)

print("=" * 60)
print("GREENGRID RAW VOLUME RECONCILIATION")
print("=" * 60)

print(f"Manifest: {MANIFEST_FILENAME}")
print(f"Expected files: {manifest.file_count}")
print(f"Actual files: {actual_count}")
print(f"Verified files: {verified_count}")
print(f"Failed files: {failed_count}")
print(f"Expected bytes: {manifest.total_bytes}")
print(f"Actual bytes: {actual_total_bytes}")

verification_pct = (
    verified_count / manifest.file_count * 100
)

print(
    f"Verification coverage: "
    f"{verification_pct:.4f}%"
)

print("-" * 60)

if (
    failed_count > 0
    or verified_count != manifest.file_count
    or actual_count != manifest.file_count
    or actual_total_bytes != manifest.total_bytes
):
    print("RECONCILIATION FAILED")

    display(failed_df)

    raise RuntimeError(
        "Raw volume reconciliation failed. "
        "Bronze ingestion must not proceed."
    )

print("RECONCILIATION PASSED")
print("All expected files independently verified.")
print("=" * 60)
